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
--   A close below the row's is refused by name: its source lost what its
--   last move compared, and the row is what says so.
-- - `ownership_item_now` (0041) and `ownership_list_items` (0042), each
--   answering it as their last column, so an older binary's read by name
--   is unchanged.
-- - `ownership_seed_seat`, as 0042's, raising a seat's epoch only where no
--   take has ever set it (M2 2.5; DL 2026-12-23): 0042's raised one a raise
--   of the generation had cleared, and its last holder, which re-takes it
--   by the epoch it took it at (4.6), was refused from then on. With it no
--   seat a take set is ever raised but by a take, so the record's members
--   no longer ask `ownership_seat_cause` (0044): it stays, for a member of
--   the version before.
-- - `ownership_seed_assignment`, as 0041's, but while the store's seed's
--   pass stands (`ownership_shape.seed_passed`) no head clears a row's
--   database: the row is kept and the difference answered (M2 2.5; DL
--   2026-12-23). 0041's cleared the row of an item a move had switched and
--   its writer not yet opened, and the check refused every upgrade after.
--   Nor does a written head in another database outrank a row whose own
--   head no one had written: a move may have placed it since.
--   Its refusal of an open head in another database than the row's names
--   both epochs and says nothing of the row's own head, which it does not
--   read.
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
    held_closed bigint;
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
    SELECT a.writer_group, a.database, a.epoch, a.state, a.target_group, a.target_database,
           a.closed_sequence
      INTO held_group, held_in, held_at, held_state, held_to, held_to_in, held_closed
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'item move refused: the record holds no %''s item %: an item is assigned before it moves. Nothing is written',
            store, item;
    END IF;
    IF closed_sequence < held_closed THEN
        RAISE EXCEPTION 'item move refused: %''s item % last closed at sequence %, and this move''s source closed at %: it lost what the last move compared. Nothing is written',
            store, item, held_closed, closed_sequence;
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

DO $do$
BEGIN
    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_seed_seat(store text, writer_groups integer, writer_group integer,
                                        epoch bigint)
         RETURNS bigint
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    counted  integer;
    numbered bigint;
    held_by  text;
    held_at  bigint;
    raised      bigint;
    minted_last bigint;
    called      boolean;
    sequence    bigint;
BEGIN
    IF store IS NULL OR store = '' THEN
        RAISE EXCEPTION 'seat seed refused: a seed names its store';
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'seat seed refused: % seeds % seats only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    IF writer_groups IS NULL OR writer_groups < 1 THEN
        RAISE EXCEPTION 'seat seed refused: % runs at % writer groups; a store has one at least',
            store, coalesce(writer_groups::text, 'no count of');
    END IF;
    IF writer_group IS NULL OR writer_group < 0 OR writer_group >= writer_groups THEN
        RAISE EXCEPTION 'seat seed refused: % has no writer group % at % writer groups',
            store, coalesce(writer_group::text, 'none'), writer_groups;
    END IF;
    IF epoch IS NULL OR epoch < -1 THEN
        RAISE EXCEPTION 'seat seed refused: %''s writer group % has no epoch to seed from (read %)',
            store, writer_group, coalesce(epoch::text, 'none');
    END IF;
    -- M2 3.1: never at the ceiling, so the sequence is never left with no
    -- next value (a take at the ceiling would fail in every store).
    IF epoch >= 9223372036854775807 THEN
        RAISE EXCEPTION 'seat seed refused: %''s writer group % would put the record''s epoch at %, at the ceiling 9223372036854775807; an epoch never wraps',
            store, writer_group, epoch;
    END IF;

    -- The generation's row held first, as a raise holds it and before the
    -- shape and the seat as a take does: no take, of any store, mints
    -- between the sequence's read and its setval below, and no other seed
    -- sets it between them, so neither moves it back.
    PERFORM 1 FROM ownership_generation g FOR UPDATE;

    -- The count, numbered again where it changed.
    SELECT s.writer_groups, s.shape_number INTO counted, numbered
      FROM ownership_shape s WHERE s.store = store FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO ownership_shape (store, writer_groups, shape_number)
        VALUES (store, writer_groups, 1);
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, NULL,
                writer_groups || '@1', session_user, 'seed', true);
    ELSIF counted <> writer_groups THEN
        UPDATE ownership_shape s SET writer_groups = writer_groups, shape_number = numbered + 1
         WHERE s.store = store;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, counted || '@' || numbered,
                writer_groups || '@' || (numbered + 1), session_user, 'seed', true);
    END IF;

    -- The seat: its holder kept; its epoch the greater where no take has
    -- set it, and kept where one has.
    INSERT INTO ownership_seat (store, writer_group) VALUES (store, writer_group)
        ON CONFLICT DO NOTHING;
    SELECT s.holder, s.epoch INTO STRICT held_by, held_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR UPDATE;
    -- -1: a pointer head in this database and no open head here. Not
    -- refused here -- its open head can be in another of the store's
    -- databases, seeded by a later container -- and nothing raised: the
    -- seat is kept, at 0 where nothing seeded or took it, for
    -- ownership_check_seed to decide across databases (M2 2.5).
    IF epoch = -1 THEN
        RETURN held_at;
    END IF;
    -- Raised only where no take has ever set the seat's epoch: it names no
    -- holder, and it is at 0 or its change rows are the seed's alone. An
    -- epoch a take minted names the seat's last holder, whether it holds the
    -- seat still or a raise of the generation cleared it (0044; M2 4.7 step
    -- 3): that holder re-takes the seat by that epoch alone (4.6), and
    -- raised under it, held or cleared, its compare-and-sets are refused.
    -- A migrate runs beside the members on every upgrade, and the epoch
    -- given can be above such a seat's: an item moved into the group stands
    -- at its switch's token (0043). Nothing is minted at or below the epoch
    -- given either way: the sequence below is moved past it on every run.
    raised := held_at;
    IF held_by IS NULL
       AND (held_at = 0
            OR NOT EXISTS (SELECT 1 FROM ownership_change c
                            WHERE c.what = 'seat:' || store || '/' || writer_group
                              AND c.cause <> 'seed')) THEN
        raised := greatest(held_at, epoch);
    END IF;
    IF raised > held_at THEN
        UPDATE ownership_seat s SET epoch = raised
         WHERE s.store = store AND s.writer_group = writer_group;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'seat:' || store || '/' || writer_group,
                'none@' || held_at, 'none@' || raised, session_user, 'seed', true);
    END IF;

    -- The sequence past the epoch given: the next minted is above it.
    -- Never moved back. Where it was called, its value is set again even
    -- where the epoch given is below it, so the value is in the WAL: the
    -- value read here can be ahead of the one a standby holds (a server
    -- that replayed the sequence reads what was logged, up to 32 past the
    -- last minted; a former primary following again keeps its own, lower),
    -- and that standby, promoted, would mint at or below this head (PR CI
    -- 49152927795). Numbers passed over stay unminted: gaps are allowed
    -- (M2 2.3).
    SELECT e.last_value, e.is_called INTO STRICT minted_last, called FROM ownership_epoch e;
    IF called THEN
        PERFORM setval('ownership_epoch', greatest(epoch, minted_last), true);
    ELSIF epoch >= minted_last THEN
        PERFORM setval('ownership_epoch', epoch, true);
    END IF;

    RETURN raised;
END
$body$);

    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_seed_assignment(store text, item text, writer_group integer,
                                                   database integer, epoch bigint,
                                                   valid_from_ns bigint, written boolean,
                                                   named boolean,
                                                   OUT seeded bigint, OUT differs text)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    counted     integer;
    pass_stands boolean;
    held_group  integer;
    held_in     integer;
    held_at     bigint;
    held_written boolean;
    held_state  text;
    raised      bigint;
    minted_last bigint;
    called      boolean;
    sequence    bigint;
BEGIN
    IF store IS NULL OR store = '' THEN
        RAISE EXCEPTION 'item seed refused: a seed names its store';
    END IF;
    IF item IS NULL OR item = '' THEN
        RAISE EXCEPTION 'item seed refused: a seed of % names its item', store;
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'item seed refused: % seeds % items only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    IF database IS NULL OR database < 0 THEN
        RAISE EXCEPTION 'item seed refused: %''s item % names no database (read %)',
            store, item, coalesce(database::text, 'none');
    END IF;
    IF epoch IS NULL OR epoch < -1 THEN
        RAISE EXCEPTION 'item seed refused: %''s item % has no epoch to seed from (read %)',
            store, item, coalesce(epoch::text, 'none');
    END IF;
    -- M2 3.1: never at the ceiling (0039's reason).
    IF epoch >= 9223372036854775807 THEN
        RAISE EXCEPTION 'item seed refused: %''s item % would put the record''s epoch at %, at the ceiling 9223372036854775807; an epoch never wraps. Nothing for this item is written. Next: read the item''s head row in each of %''s databases (the book''s `book_partition_head`, the lake''s `lake_partition`) and report this message with them: no writer raises an epoch that far. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
            store, item, epoch, store;
    END IF;

    -- The generation's row first, as 0039's seed holds it: no mint falls
    -- between the sequence's read and its setval below.
    PERFORM 1 FROM ownership_generation g FOR UPDATE;

    -- The store's count, which its seats' seed recorded first; and whether
    -- its seed's pass stands (`ownership_pass_seed`): from then on the
    -- record places its items (M2 2.5 rule 2). Read here alone.
    SELECT s.writer_groups, s.seed_passed IS NOT NULL INTO counted, pass_stands
      FROM ownership_shape s WHERE s.store = store FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'item seed refused: %''s item %: the record has no shape for %; its seats are seeded first. Nothing for this item is written. Next: report this message with this migrate container''s log: the container seeds its store''s seats before its items, so the order is the migrate''s own error',
            store, item, store;
    END IF;

    IF written IS NULL THEN
        RAISE EXCEPTION 'item seed refused: %''s item %: a seed says whether its head was written',
            store, item;
    END IF;

    SELECT a.writer_group, a.database, a.epoch, a.written, a.state
      INTO held_group, held_in, held_at, held_written, held_state
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR UPDATE;
    IF FOUND AND held_in IS NOT NULL AND epoch <> -1 AND held_in <> database
       AND written AND NOT held_written AND NOT pass_stands THEN
        -- A written head outranks the one no one wrote the record named
        -- the item's database from (v31's furthest head): it names the
        -- item's group and database, in either container's order. Not
        -- while the store's pass stands: the row is the record's then, and
        -- the head one a move left behind, refused by name below.
        IF writer_group IS NULL OR writer_group < 0 OR writer_group >= counted THEN
            RAISE EXCEPTION 'item seed refused: %''s item % names writer group %, and % has % writer groups. Nothing for this item is written. Next: check that every migrate container of % runs at the count of writer groups the chart gives it (`%.writerGroups`), then upgrade again (`meridian upgrade-deployment`)',
                store, item, coalesce(writer_group::text, 'none'), store, counted, store, store;
        END IF;
        UPDATE ownership_assignment a
           SET writer_group = writer_group, database = database, written = true,
               epoch = greatest(a.epoch, epoch)
         WHERE a.store = store AND a.item = item;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                      backfilled, valid_from_ns)
        VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
                held_group || '/' || held_in || '@' || held_at,
                writer_group || '/' || database || '@' || greatest(held_at, epoch),
                session_user, 'seed', true, valid_from_ns);
        held_group := writer_group;
        held_in := database;
        held_at := greatest(held_at, epoch);
    ELSIF FOUND AND held_in IS NOT NULL THEN
        -- The record names the item's group and database already: they are
        -- kept, whatever group the head names now (a count changes nothing
        -- by itself, M2 4.3 step 4). A head no one wrote elsewhere is not
        -- where the item is; a written one is refused.
        IF epoch <> -1 AND held_in = database AND written AND NOT held_written THEN
            UPDATE ownership_assignment a SET written = true
             WHERE a.store = store AND a.item = item;
        END IF;
        -- A pointer head where the record names the item's database. While
        -- the store's pass stands, the row is the record's: a head let go
        -- or not yet open there is an open the record owes, step 5's or an
        -- abort's reopen (M2 4.2), so the row is kept and the difference
        -- reported. Where no pass stands, the row is a seed's: its open
        -- head is in another database or nowhere, so the row's database is
        -- cleared, its group and epoch kept: a later container's open head
        -- names it again, or ownership_check_seed refuses it (M2 2.5). A
        -- move in flight is the move's.
        IF epoch = -1 AND held_in = database AND held_state = 'open' AND pass_stands THEN
            differs := format('%s''s item %s: its head in database %s is not open, and the record holds it there at group %s, epoch %s: the record''s row is kept, and its writer opens it (M2 4.2)',
                              store, item, database, held_group, held_at);
        ELSIF epoch = -1 AND held_in = database AND held_state = 'open' THEN
            UPDATE ownership_assignment a SET database = NULL
             WHERE a.store = store AND a.item = item;
            UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
             RETURNING h.last_sequence INTO STRICT sequence;
            INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                          backfilled, valid_from_ns)
            VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
                    held_group || '/' || held_in || '@' || held_at,
                    held_group || '/none@' || held_at, session_user, 'seed', true, NULL);
        END IF;
        -- A head that names its own group (not the rendezvous at a count)
        -- and another than the record's: the record's is kept (M2 4.5),
        -- and the difference reported.
        IF epoch <> -1 AND held_in = database AND named AND writer_group <> held_group THEN
            differs := format('%s''s item %s: its head in database %s names writer group %s, and the record holds it at group %s: the record''s group is kept (M2 4.5)',
                              store, item, database, writer_group, held_group);
        END IF;
        IF epoch <> -1 AND held_in <> database AND written THEN
            RAISE EXCEPTION 'item seed refused: %''s item %: the record holds it in database % at epoch %, and database %''s head of it is open at epoch %: a seed never guesses which owns it. Nothing for this item is written, and the upgrade stops at this container. Next: read the item''s head row in both databases (the book''s `book_partition_head`, the lake''s `lake_partition`) and report this message with them: one is a copy a move left behind. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
                store, item, held_in, held_at, database, epoch;
        END IF;
    ELSE
        -- The group the head names, else its rendezvous owner at the count
        -- (the caller's): within the count the record holds.
        IF writer_group IS NULL OR writer_group < 0 OR writer_group >= counted THEN
            RAISE EXCEPTION 'item seed refused: %''s item % names writer group %, and % has % writer groups. Nothing for this item is written. Next: check that every migrate container of % runs at the count of writer groups the chart gives it (`%.writerGroups`), then upgrade again (`meridian upgrade-deployment`)',
                store, item, coalesce(writer_group::text, 'none'), store, counted, store, store;
        END IF;
        IF NOT FOUND THEN
            -- -1: a pointer head here and no open head here. Its open head
            -- can be in a database a later container seeds; the row is made
            -- with no database, for ownership_check_seed to decide (M2 2.5).
            INSERT INTO ownership_assignment (store, item, writer_group, database, epoch, written)
            VALUES (store, item, writer_group, CASE WHEN epoch = -1 THEN NULL ELSE database END,
                    greatest(epoch, 0), epoch = -1 OR written);
            held_at := 0;
        ELSIF epoch <> -1 THEN
            UPDATE ownership_assignment a
               SET writer_group = writer_group, database = database, written = written,
                   epoch = greatest(a.epoch, epoch)
             WHERE a.store = store AND a.item = item;
        END IF;
        IF epoch <> -1 THEN
            -- The open head names the item's group and database.
            UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
             RETURNING h.last_sequence INTO STRICT sequence;
            INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                          backfilled, valid_from_ns)
            VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
                    CASE WHEN held_group IS NULL THEN NULL ELSE held_group || '/none@' || held_at END,
                    writer_group || '/' || database || '@' || greatest(held_at, epoch),
                    session_user, 'seed', true, valid_from_ns);
            held_group := writer_group;
            held_in := database;
            held_at := greatest(held_at, epoch);
        END IF;
    END IF;

    IF epoch = -1 THEN
        seeded := held_at;
        RETURN;
    END IF;

    -- The epoch the greater; the group and database the record's.
    raised := greatest(held_at, epoch);
    IF raised > held_at THEN
        UPDATE ownership_assignment a SET epoch = raised
         WHERE a.store = store AND a.item = item;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                      backfilled, valid_from_ns)
        VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
                held_group || '/' || held_in || '@' || held_at,
                held_group || '/' || held_in || '@' || raised, session_user, 'seed', true,
                valid_from_ns);
    END IF;

    -- The sequence past the epoch, its value set again where it was
    -- called, so it is in the WAL (0039's reasons, PR CI 49152927795).
    SELECT e.last_value, e.is_called INTO STRICT minted_last, called FROM ownership_epoch e;
    IF called THEN
        PERFORM setval('ownership_epoch', greatest(epoch, minted_last), true);
    ELSIF epoch >= minted_last THEN
        PERFORM setval('ownership_epoch', epoch, true);
    END IF;

    seeded := raised;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_move_switch(text, text, integer, integer, bigint, integer, integer, text, text,
                               integer, bigint, bigint)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_item_now(text, text)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_list_items(text, integer)
    FROM PUBLIC;
