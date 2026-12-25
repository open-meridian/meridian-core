-- A split range in the ownership record (M2 2.2, `parent`; section 6.1 of
-- the resilience spec; DL 2026-12-22, "CONSENSUS: a split range in the
-- ownership record"; rows PR 1b).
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
-- - `ownership_assign_item`, 0043's in its place with its rights kept:
--   refuses an item where the record holds a row of its store named as a
--   range of it, `<item>/<lo>-<hi>`, four lowercase hex digits each (section
--   6.1 of the resilience spec). A split deletes the item's row, and a seed
--   makes none while the store still has the split, nor after it is lost
--   (below): without this, a member that had read none of its ranges could
--   begin it whole again beside them, in another database (DL 2026-12-22,
--   "three follow-ups to the split ruling", 1).
-- - `ownership_seed_assignment`, 0045's in its place with its rights kept:
--   gives no row to an item the record holds no row of and a range of -- a
--   dataset's, or a range's part. Its store lost the split, as a restore to
--   before it leaves it, and lists the item open. `differs` names the item
--   and one range, the sequence is moved past the head's epoch, nothing
--   else is written, and the migrate goes on (DL 2026-12-25 00:19, 1).
--   Before, the item's writer raised and wrote it beside its ranges.
--   Nor is a row left that names no database, once a range of its item is
--   seeded in one: the item was let go where a container listed it first,
--   and split where it was moved to (DL 2026-12-25 03:56, 4). Before, that
--   order of the containers stopped the upgrade at ownership_check_seed.
--
-- Same rules as 0043's: SECURITY DEFINER, search path pinned to this schema
-- with pg_temp last, REVOKE FROM PUBLIC; each serving migrate's narrowing
-- grants EXECUTE on every `ownership_*` function to the seat holders'
-- logins.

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

-- 0043's, with one refusal more: an item whose ranges the record holds is
-- not assigned.
DO $do$
BEGIN
    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_assign_item(store text, item text, writer_group integer,
                                               database integer, mover text,
                                               mover_generation integer, mover_epoch bigint,
                                               OUT generation integer, OUT epoch bigint)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    counted    integer;
    held_group integer;
    held_in    integer;
    seat_by    text;
    seat_at    bigint;
    assigned   integer;
    child      text;
    sequence   bigint;
BEGIN
    IF store IS NULL OR store = '' OR item IS NULL OR item = '' THEN
        RAISE EXCEPTION 'item assignment refused: an assignment names its store and its item';
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'item assignment refused: % assigns % items only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;

    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT s.writer_groups INTO counted FROM ownership_shape s WHERE s.store = store FOR SHARE;
    IF writer_group IS NULL OR writer_group < 0 OR writer_group >= coalesce(counted, 0)
       OR database IS NULL OR database < 0 THEN
        RAISE EXCEPTION 'item assignment refused: %''s item % cannot be assigned to group % database %: % has % writer groups. Nothing is written',
            store, item, coalesce(writer_group::text, 'none'), coalesce(database::text, 'none'),
            store, coalesce(counted, 0);
    END IF;
    -- The seat of the group the new row names, held shared: a take of it
    -- in flight is waited for, and what it committed is compared.
    SELECT s.holder, s.epoch INTO seat_by, seat_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR SHARE;

    -- The compare-and-set insert: absent, and the seat of the group it
    -- names as its caller holds it, in one statement.
    INSERT INTO ownership_assignment AS a (store, item, writer_group, database, epoch)
    SELECT store, item, writer_group, database, 0
      FROM ownership_seat s
     WHERE s.store = store AND s.writer_group = writer_group
       AND s.holder = mover AND s.epoch = mover_epoch AND generation = mover_generation
        ON CONFLICT ON CONSTRAINT ownership_assignment_pkey DO NOTHING
    RETURNING a.writer_group INTO assigned;
    IF assigned IS NULL THEN
        IF seat_by IS DISTINCT FROM mover OR seat_at IS DISTINCT FROM mover_epoch
           OR generation IS DISTINCT FROM mover_generation THEN
            RAISE EXCEPTION 'item assignment refused: the seat %/% is %@% under generation % now, not %@% under generation % as this assignment holds it: only its holder assigns %''s item % to writer group %. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it assigns nothing',
                store, writer_group, coalesce(seat_by, 'none'), coalesce(seat_at::text, 'none'),
                generation, coalesce(mover, 'none'), coalesce(mover_epoch::text, 'none'),
                coalesce(mover_generation::text, 'none'), store, item, writer_group;
        END IF;
        SELECT a.writer_group, a.database INTO held_group, held_in
          FROM ownership_assignment a WHERE a.store = store AND a.item = item;
        RAISE EXCEPTION 'item assignment refused: %''s item % is assigned already, to group % database %: an item is assigned once, and a move changes it. Nothing is written',
            store, item, held_group, coalesce(held_in::text, 'none');
    END IF;
    -- Split since, or before a seed: its ranges are the record's items, and
    -- it is none again. Read by a statement of its own after the insert,
    -- which waits for a split that is deleting the item's row: only a
    -- statement begun after that split commits sees its children.
    SELECT a.item INTO child
      FROM ownership_assignment a
     WHERE a.store = store AND starts_with(a.item, item)
       AND substr(a.item, length(item) + 1) ~ '^/[0-9a-f]{4}-[0-9a-f]{4}$'
     ORDER BY a.item LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'item assignment refused: %''s item % was split: the record holds its range %, and an item split is assigned no more. Nothing is written. Next: read the store''s items again (ownership_list_items); its rows go to its ranges',
            store, item, child;
    END IF;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item, NULL,
            writer_group || '/' || database || '@0', session_user, 'ItemAssigned');
    -- Its token: its epoch is 0, so its group's seat's, as compared.
    epoch := seat_at;
END
$body$);
END
$do$;

-- 0045's, with two cases more: an item whose ranges the record holds gets no
-- row, and a range naming no group is given its nearest ancestor's.
DO $do$
BEGIN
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
    range_held  text;
    sequence    bigint;
    ancestor    record;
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
            -- Split in the record, its split lost in the store since: its
            -- ranges are the record's items, and it is none again. A split
            -- holds the generation's row shared, so none runs beside this.
            SELECT a.item INTO range_held
              FROM ownership_assignment a
             WHERE a.store = store AND a.item <> item
               AND a.item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$'
               AND CASE WHEN item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$'
                        THEN left(a.item, -9) = left(item, -9)
                         AND left(right(a.item, 9), 4) COLLATE "C" >= left(right(item, 9), 4)
                         AND right(a.item, 4) COLLATE "C" <= right(item, 4)
                        ELSE left(a.item, -10) = item END
             ORDER BY a.item LIMIT 1;
        ELSE
            range_held := NULL;
        END IF;
        IF range_held IS NOT NULL THEN
            differs := CASE WHEN epoch = -1 THEN
                format('%s''s item %s: database %s let its head go, and the record holds its range %s: it was split where a move took it, or the split is lost in that database. The record''s ranges are kept and the item gets no row',
                              store, item, database, range_held)
                ELSE
                format('%s''s item %s: database %s holds a head of it as if it was never split, and the record holds its range %s: the split is lost in that database. The record''s ranges are kept and the item gets no row, so nothing is written in it. Next: reconcile that database with the record after its restore',
                              store, item, database, range_held) END;
            held_at := 0;
        ELSIF held_group IS NULL THEN
            -- -1: a pointer head here and no open head here. Its open head
            -- can be in a database a later container seeds; the row is made
            -- with no database, for ownership_check_seed to decide (M2 2.5).
            -- A range naming no group itself came of a split: it is where
            -- the nearest range it was split from is, whatever its
            -- dataset's owner at the count, so a split still owed is made.
            IF NOT named AND item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$' THEN
                writer_group := coalesce(
                    (SELECT a.writer_group
                       FROM ownership_assignment a
                      WHERE a.store = store
                        AND (a.item = left(item, -10)
                             OR a.item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$'
                                AND left(a.item, -9) = left(item, -9)
                                AND left(right(a.item, 9), 4) COLLATE "C" <= left(right(item, 9), 4)
                                AND right(a.item, 4) COLLATE "C" >= right(item, 4))
                      ORDER BY length(a.item) DESC,
                               left(right(a.item, 9), 4) COLLATE "C" DESC,
                               right(a.item, 4) COLLATE "C"
                      LIMIT 1), writer_group);
            END IF;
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
        IF epoch <> -1 AND range_held IS NULL THEN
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
            -- A range it was split from, made with no database by a
            -- container that ran before: let go there, and moved to where it
            -- was split since, so it is none now, in either order. Never one
            -- that names a database, nor any while the store's pass stands:
            -- the row is the record's then.
            IF NOT pass_stands AND item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$' THEN
                FOR ancestor IN
                    DELETE FROM ownership_assignment a
                     WHERE a.store = store AND a.item <> item
                       AND a.database IS NULL AND a.state = 'open'
                       AND (a.item = left(item, -10)
                            OR a.item ~ '/[0-9a-f]{4}-[0-9a-f]{4}$'
                               AND left(a.item, -9) = left(item, -9)
                               AND left(right(a.item, 9), 4) COLLATE "C" <= left(right(item, 9), 4)
                               AND right(a.item, 4) COLLATE "C" >= right(item, 4))
                 RETURNING a.item, a.writer_group, a.epoch
                LOOP
                    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
                     RETURNING h.last_sequence INTO STRICT sequence;
                    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                                  backfilled, valid_from_ns)
                    VALUES (sequence, clock_timestamp(),
                            'assignment:' || store || '/' || ancestor.item,
                            ancestor.writer_group || '/none@' || ancestor.epoch, 'split',
                            session_user, 'seed', true, NULL);
                END LOOP;
            END IF;
        END IF;
    END IF;

    IF epoch = -1 THEN
        seeded := held_at;
        RETURN;
    END IF;

    -- The epoch the greater; the group and database the record's.
    raised := greatest(held_at, epoch);
    IF raised > held_at AND range_held IS NULL THEN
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
