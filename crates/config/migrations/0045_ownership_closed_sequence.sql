-- The sequence an item's last move closed at, on its row in the record (M2
-- 2.2; 4.2 steps 4 and 5; 4.6; DL 2026-12-22, "what a writer knows its
-- database by").
--
-- What it adds:
-- - `ownership_assignment.closed_sequence` (candidate): the sequence the
--   source of the item's last switched move closed at, written by the
--   switch in its own transaction. The target opens at the next sequence,
--   and only where it holds exactly this one: a store database's failover
--   can lose a copy's end, and a head kept beside the copy with it. Null
--   where no switch has moved the item; a switch always names it.
-- - `ownership_move_switch`, as 0043's, with `closed_sequence` its last
--   argument, required: a call without it, or with null, is refused and
--   writes nothing, since a target would then open at whatever its
--   database holds. The switch's change row says it too (`closed at`).
-- - `ownership_item_now` (0041) and `ownership_list_items` (0042), each
--   answering it as their last column, so an older binary's read by name
--   is unchanged.
--
-- An answer's columns can't be added in place, so the three are dropped and
-- made again, in this one transaction, and each login that could call one
-- still can: a serving member of the version before is never refused
-- between this and the serving migrate's grants.

ALTER TABLE ownership_assignment
    ADD COLUMN closed_sequence bigint CHECK (closed_sequence >= 0);

DO $do$
DECLARE
    granted record;
    kept    text[] := '{}';
    grants  text;
BEGIN
    FOR granted IN
        SELECT p.proname, acl.grantee::regrole::text AS login
          FROM pg_proc p, aclexplode(p.proacl) AS acl
         WHERE p.pronamespace = current_schema()::regnamespace
           AND p.proname IN ('ownership_move_switch', 'ownership_item_now',
                             'ownership_list_items')
           AND acl.privilege_type = 'EXECUTE'
           AND acl.grantee NOT IN (0, p.proowner)
    LOOP
        kept := kept || format('GRANT EXECUTE ON FUNCTION %I TO %s', granted.proname,
                               granted.login);
    END LOOP;
    DROP FUNCTION ownership_move_switch(text, text, integer, integer, bigint, integer, integer, text, text,
                               integer, bigint);
    DROP FUNCTION ownership_item_now(text, text);
    DROP FUNCTION ownership_list_items(text, integer);
    EXECUTE
        'CREATE FUNCTION ownership_move_switch(store text, item text, from_group integer,
                                               from_database integer, from_epoch bigint,
                                               to_group integer, to_database integer, kind text,
                                               mover text, mover_generation integer,
                                               mover_epoch bigint, closed_sequence bigint,
                                               OUT generation integer, OUT epoch bigint)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held_group integer;
    held_in    integer;
    held_at    bigint;
    held_state text;
    held_to    integer;
    held_to_in integer;
    seat_by    text;
    seat_at    bigint;
    group_at   bigint;
    sequence   bigint;
BEGIN
    IF store IS NULL OR store = '' OR item IS NULL OR item = '' THEN
        RAISE EXCEPTION 'item move refused: a move names its store and its item';
    END IF;
    IF kind IS NULL OR kind <> 'PartitionMoved' THEN
        RAISE EXCEPTION 'item move refused: a switch of %''s item % records PartitionMoved, not % (an account''s move is ownership_move_account''s)',
            store, item, coalesce(kind, 'none');
    END IF;
    IF closed_sequence IS NULL THEN
        RAISE EXCEPTION 'item move refused: a switch of %''s item % names no close: it says the sequence its source closed at, or its target could open short of it. Nothing is written',
            store, item;
    END IF;
    IF closed_sequence < 0 THEN
        RAISE EXCEPTION 'item move refused: %''s item % closed at no sequence below 0, not %',
            store, item, closed_sequence;
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'item move refused: % moves % items only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;

    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group, a.database, a.epoch, a.state, a.target_group, a.target_database
      INTO held_group, held_in, held_at, held_state, held_to, held_to_in
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'item move refused: the record holds no %''s item %: an item is assigned before it moves. Nothing is written',
            store, item;
    END IF;
    SELECT s.holder, s.epoch INTO seat_by, seat_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = 0 FOR SHARE;
    SELECT s.epoch INTO group_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = held_group FOR SHARE;
    group_at := greatest(held_at, coalesce(group_at, 0));

    -- The feed's head held before the mint, so the feed is in mint order
    -- (0039); a refusal below rolls it back.
    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    -- The compare-and-set: the row as the mover read it, and the mover's
    -- seat as it holds it, in one statement; the epoch minted only where
    -- it is won.
    UPDATE ownership_assignment a
       SET state = 'open', writer_group = to_group, database = to_database,
           target_group = NULL, target_database = NULL, epoch = nextval('ownership_epoch'),
           closed_sequence = closed_sequence
      FROM ownership_seat s
     WHERE a.store = store AND a.item = item
       AND a.state = 'moving' AND a.writer_group = from_group AND a.database = from_database
       AND a.target_group = to_group AND a.target_database = to_database
       AND group_at = from_epoch
       AND s.store = store AND s.writer_group = 0
       AND s.holder = mover AND s.epoch = mover_epoch AND generation = mover_generation
    RETURNING a.epoch INTO epoch;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM mover OR seat_at IS DISTINCT FROM mover_epoch
           OR generation IS DISTINCT FROM mover_generation THEN
            RAISE EXCEPTION 'item move refused: the mover''s seat %/0 is %@% under generation % now, not %@% under generation % as this move holds it: only its holder moves %''s items. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it moves nothing',
                store, coalesce(seat_by, 'none'), coalesce(seat_at::text, 'none'), generation,
                coalesce(mover, 'none'), coalesce(mover_epoch::text, 'none'),
                coalesce(mover_generation::text, 'none'), store;
        END IF;
        IF held_state = 'open' THEN
            RAISE EXCEPTION 'item move refused: %''s item % is open in group % database %, not moving: a switch finishes only a move the record holds. Nothing is written',
                store, item, held_group, coalesce(held_in::text, 'none');
        END IF;
        RAISE EXCEPTION 'item move refused: %''s item % is in group % database % at epoch %, moving to group % database % now, not as this move read it (group % database % at epoch %, moving to group % database %): another changed it. Nothing is written. Next: read the item again (ownership_item_now) and decide again',
            store, item, held_group, held_in, group_at, held_to, held_to_in,
            coalesce(from_group::text, 'none'), coalesce(from_database::text, 'none'),
            coalesce(from_epoch::text, 'none'), coalesce(to_group::text, 'none'),
            coalesce(to_database::text, 'none');
    END IF;

    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
            held_group || '/' || held_in || '@' || held_at
                || ' moving to ' || to_group || '/' || to_database,
            to_group || '/' || to_database || '@' || epoch || ' closed at ' || closed_sequence,
            session_user, kind);
END
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_item_now(store text, item text,
                                            OUT writer_group integer, OUT database integer,
                                            OUT state text, OUT target_group integer,
                                            OUT target_database integer,
                                            OUT generation integer, OUT epoch bigint,
                                            OUT closed_sequence bigint)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    item_at bigint;
    seat_at bigint;
BEGIN
    -- The generation, the item and its group's seat, each FOR SHARE in a
    -- raise's and a take's order: a raise, a take or a move in flight is
    -- waited for, and what it committed is what the token is made of.
    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group, a.database, a.state, a.target_group, a.target_database, a.epoch,
           a.closed_sequence
      INTO writer_group, database, state, target_group, target_database, item_at,
           closed_sequence
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR SHARE;
    IF NOT FOUND THEN
        epoch := 0;
        RETURN;
    END IF;
    SELECT s.epoch INTO seat_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR SHARE;
    epoch := greatest(item_at, coalesce(seat_at, 0));
END
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_list_items(store text, writer_group integer)
         RETURNS TABLE (watermark bigint, seat_epoch bigint, item text, writer_group integer,
                        database integer, state text, target_group integer,
                        target_database integer, generation integer, epoch bigint,
                        closed_sequence bigint)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT h.last_sequence,
           (SELECT s.epoch FROM ownership_seat s
             WHERE s.store = $1 AND s.writer_group = $2),
           a.item, a.writer_group, a.database, a.state, a.target_group, a.target_database,
           g.generation,
           greatest(a.epoch, coalesce(a.seat_epoch, 0)),
           a.closed_sequence
      FROM ownership_change_head h
     CROSS JOIN ownership_generation g
      LEFT JOIN (SELECT i.*, s.epoch AS seat_epoch
                   FROM ownership_assignment i
                   LEFT JOIN ownership_seat s
                     ON s.store = i.store AND s.writer_group = i.writer_group) a
        ON a.store = $1 AND ($2 IS NULL OR a.writer_group = $2)
     ORDER BY a.item
$body$);
    FOREACH grants IN ARRAY kept LOOP
        EXECUTE grants;
    END LOOP;
END
$do$;

REVOKE ALL ON FUNCTION ownership_move_switch(text, text, integer, integer, bigint, integer, integer, text, text,
                               integer, bigint, bigint)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_item_now(text, text)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_list_items(text, integer)
    FROM PUBLIC;
