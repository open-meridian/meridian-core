-- A split range in the ownership record (M2 2.2, `parent`; section 6.1 of
-- the resilience spec; DL 2026-12-22, "CONSENSUS: a split range in the
-- ownership record"), and a seat's cause between two epochs (M2 I5; rows
-- PR 1b).
--
-- What it adds:
-- - `ownership_split_item(store, item, from_group, from_database,
--   from_epoch, children, holder, holder_generation, holder_epoch)`
--   (candidate): the item's row, `open` as its caller read it
--   (`ownership_item_now`), deleted, and one row for each of its two
--   `children` in its group and database, at its epoch, `open`, naming it
--   `parent`, in one transaction. Made after the store's own split, which
--   cannot abort. No epoch is minted: a split changes no owner, so each
--   child's token is the parent's. Deleted, not closed: as a seed after the
--   split leaves it, and a row left would name an item nothing writes. A
--   child's row a seed made since the store's split is taken as it is where
--   it is open in the parent's group and database, its epoch the greater;
--   any other is refused by name. Won only by the record's holder of the
--   seat of the parent's group, compared in the delete's own statement
--   under a lock on that seat's row, as 0043's are. Its change rows, one
--   for each of the three, carry the cause `PartitionSplit`. Answers the
--   token. Refused, it writes nothing.
-- - `ownership_seat_cause(store, writer_group, since, epoch)`, in place of
--   0044's `(store, writer_group, holder, epoch)`, which is dropped: the
--   cause that brought the seat from epoch `since` to `epoch`: the newest
--   take's why, or `seed` where the seed alone raised it (review rows PR 1
--   R4 F6, R5 F7).
--
-- Same rules as 0043's: SECURITY DEFINER, search path pinned to this schema
-- with pg_temp last, REVOKE FROM PUBLIC; each serving migrate's narrowing
-- grants EXECUTE on every `ownership_*` function to the seat holders'
-- logins.

DROP FUNCTION ownership_seat_cause(text, integer, text, bigint);

-- The cause that brought a seat from epoch `since` to `epoch`: the `why` of
-- the newest take between them, or `seed` where the seed alone raised its
-- epoch and kept its holder (0039, 0042). What a taker reads where its
-- compare-and-set was refused, or its read-back finds the seat moved on:
-- another took it only where a take set it (M2 I5 as ruled 2026-12-20;
-- review rows PR 1 R4 F6), whatever the seed raised after that take: the
-- newest row alone would say the seed's of a seat taken and then raised (R5
-- F7). None where no change row is between them. Read only there, never per
-- look.
DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_seat_cause(store text, writer_group integer, since bigint,
                                              epoch bigint)
         RETURNS text
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT c.cause
      FROM ownership_change c
     WHERE c.what = 'seat:' || $1 || '/' || $2
       AND substring(c.became from '@([0-9]+)$')::bigint > $3
       AND substring(c.became from '@([0-9]+)$')::bigint <= $4
     ORDER BY c.cause = 'seed', c.sequence DESC
     LIMIT 1
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_seat_cause(text, integer, bigint, bigint) FROM PUBLIC;

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_split_item(store text, item text, from_group integer,
                                              from_database integer, from_epoch bigint,
                                              children text[], holder text,
                                              holder_generation integer, holder_epoch bigint,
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
    seat_by    text;
    seat_at    bigint;
    token_at   bigint;
    child      text;
    theirs     ownership_assignment%ROWTYPE;
    was        text;
    sequence   bigint;
BEGIN
    IF store IS NULL OR store = '' OR item IS NULL OR item = '' THEN
        RAISE EXCEPTION 'item split refused: a split names its store and its item';
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'item split refused: % splits % items only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    IF children IS NULL OR cardinality(children) <> 2 OR array_position(children, NULL) IS NOT NULL
       OR children[1] = children[2] OR '' = ANY(children) OR item = ANY(children) THEN
        RAISE EXCEPTION 'item split refused: %''s item % splits into two items of other names, not %. Nothing is written',
            store, item, coalesce(children::text, 'none');
    END IF;

    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group, a.database, a.epoch, a.state
      INTO held_group, held_in, held_at, held_state
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'item split refused: the record holds no %''s item %: only an item it holds is split in it. Nothing is written',
            store, item;
    END IF;
    -- The seat of the group that writes it, held shared: a take of it in
    -- flight is waited for, and what it committed is compared.
    SELECT s.holder, s.epoch INTO seat_by, seat_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = held_group FOR SHARE;
    token_at := greatest(held_at, coalesce(seat_at, 0));

    -- The compare-and-set: the row as its caller read it, and the seat as
    -- its caller holds it, in one statement.
    DELETE FROM ownership_assignment a
     USING ownership_seat s
     WHERE a.store = store AND a.item = item
       AND a.state = 'open' AND a.writer_group = from_group AND a.database = from_database
       AND token_at = from_epoch
       AND s.store = store AND s.writer_group = a.writer_group
       AND s.holder = holder AND s.epoch = holder_epoch AND generation = holder_generation;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM holder OR seat_at IS DISTINCT FROM holder_epoch
           OR generation IS DISTINCT FROM holder_generation THEN
            RAISE EXCEPTION 'item split refused: the seat %/% is %@% under generation % now, not %@% under generation % as this split holds it: only its holder splits %''s item %. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it splits nothing',
                store, held_group, coalesce(seat_by, 'none'), coalesce(seat_at::text, 'none'),
                generation, coalesce(holder, 'none'), coalesce(holder_epoch::text, 'none'),
                coalesce(holder_generation::text, 'none'), store, item;
        END IF;
        RAISE EXCEPTION 'item split refused: %''s item % is % in group % database % at epoch % now, not open as this split read it (group % database % at epoch %): another changed it. Nothing is written. Next: read the item again (ownership_item_now) and decide again',
            store, item, held_state, held_group, coalesce(held_in::text, 'none'), token_at,
            coalesce(from_group::text, 'none'), coalesce(from_database::text, 'none'),
            coalesce(from_epoch::text, 'none');
    END IF;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 3
     RETURNING h.last_sequence - 2 INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
            held_group || '/' || held_in || '@' || held_at,
            'split into ' || children[1] || ' and ' || children[2], session_user,
            'PartitionSplit');
    FOREACH child IN ARRAY children LOOP
        sequence := sequence + 1;
        was := NULL;
        -- No seed runs beside this one: it holds the generation's row FOR
        -- UPDATE, which this holds shared.
        SELECT a.* INTO theirs
          FROM ownership_assignment a WHERE a.store = store AND a.item = child FOR UPDATE;
        IF FOUND THEN
            IF theirs.state <> 'open' OR theirs.writer_group <> held_group
               OR theirs.database IS DISTINCT FROM held_in THEN
                RAISE EXCEPTION 'item split refused: %''s item %, split from %, is % in group % database % in the record already, not open in group % database % as % is. Nothing is written',
                    store, child, item, theirs.state, theirs.writer_group,
                    coalesce(theirs.database::text, 'none'), held_group, held_in, item;
            END IF;
            was := theirs.writer_group || '/' || theirs.database || '@' || theirs.epoch;
        END IF;
        INSERT INTO ownership_assignment AS a (store, item, writer_group, database, epoch, parent)
        VALUES (store, child, held_group, held_in, held_at, item)
            ON CONFLICT ON CONSTRAINT ownership_assignment_pkey DO UPDATE
               SET epoch = greatest(a.epoch, excluded.epoch), parent = excluded.parent,
                   written = true
        RETURNING a.epoch INTO STRICT epoch;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
        VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || child, was,
                held_group || '/' || held_in || '@' || epoch, session_user, 'PartitionSplit');
    END LOOP;
    epoch := token_at;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_split_item(text, text, integer, integer, bigint, text[], text,
                                            integer, bigint) FROM PUBLIC;
