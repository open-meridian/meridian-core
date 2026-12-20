-- A move's compare-and-sets and a new item's assignment (M2 2.3, 4.2
-- steps 1 and 4, Abort, 10.7; v32 item 1, rows part 4; DL 2026-12-19,
-- "CONSENSUS: M2 batch 1219b", items 1 and 4). Functions on the record's
-- `ownership_assignment` rows (0041); nothing calls them yet. A read-only
-- review precedes the stage's first CI (moves).
--
-- What it adds (each name but `ownership_assign_item` a candidate):
-- - `ownership_move_intent(store, item, from_group, from_database,
--   from_epoch, to_group, to_database, mover, mover_generation,
--   mover_epoch, why)`: 4.2 step 1, `open` under the group read -> `moving`,
--   naming the target writer group and database. No epoch is minted. Its
--   change row's cause is the caller's `why`. Answers the item's token,
--   unchanged.
-- - `ownership_move_switch(store, item, from_group, from_database,
--   from_epoch, to_group, to_database, kind, mover, mover_generation,
--   mover_epoch)`: 4.2 step 4, `moving` -> `open` under the target group and
--   its database, with a new epoch: the one moment the owner changes. Its
--   change row's cause is the caller's kind, `PartitionMoved` (an
--   account's move is `ownership_move_account`'s). Answers the new token.
-- - `ownership_move_abort(store, item, from_group, from_database,
--   from_epoch, to_group, to_database, mover, mover_generation,
--   mover_epoch)`: 4.2, Abort, `moving` -> `open` under the group it moved
--   from, its token unchanged (10.6); cause `PartitionMoveAborted`.
-- - `ownership_assign_item(store, item, writer_group, database, mover,
--   mover_generation, mover_epoch)`: 10.7, the item's row inserted, refused
--   where it exists; cause `ItemAssigned`. Its epoch starts at 0, so its
--   token is its group's seat's. The name is the 1219b consensus's (item
--   4); the caller's three arguments are item 1's (whether they keep the
--   `mover_` names is for the names batch).
-- - `ownership_move_account(account_id, from_partition, to_partition,
--   holder, holder_generation, holder_epoch)`: an account's move in the
--   record (4.2's last paragraph, 4.5; DL 2026-12-20, "CONSENSUS: rows 4d
--   L9 ... and 4e", option B): one compare-and-set on the account's row,
--   partition from -> to, made after the account's close and before its
--   open; cause `AccountMoved`. No state or target column: the close entry
--   in the source partition is the move's state, so an abort before the
--   close writes nothing here. Answers the account's partition.
--
-- Each is one compare-and-set (2.3) against the row as its caller read it
-- (`ownership_item_now`: its group, database, the move's target, and the
-- token's epoch), and each is won only by the record's current holder of
-- the seat the act is made from, at the token it holds it under, compared
-- in the same statement as the row, under a lock on the seat's row (1219b
-- item 1): a take of the seat in flight is waited for, and a member it
-- deposed, or the same member at its seat's earlier epoch or under an
-- older generation, wins nothing. For a move's three, that seat is the
-- mover's, the store's group-0 seat (4.2: the mover is the store's group-0
-- writer). For an account's move, it is the seat of the writer group the
-- record holds the source partition in, under the book's login only (A12:
-- only the book's login writes account rows): the group that wrote the
-- close. For the insert, it is the seat of the writer group the new row
-- names (10.7, amended: DL 2026-12-20, "CONSENSUS: rows 4d L9"): the
-- writing group's writer places its own new item, and no caller names a
-- group other than its own seat's. Each refuses by name and writes
-- nothing; its caller reads again and decides again, and on an answer not
-- known reads the row back first (`meridian_changes::assignment::set`).
--
-- The insert meets two of 10.7's conditions through the seat it compares:
-- a seat has no holder before the store's seed has seeded it, so nothing
-- is assigned before then (2.5 rule 2; a take refused until the seed has
-- passed is the take's own check); and a group past the record's count is
-- refused by name. A group an accepted lowering target drops (4.3 step 8)
-- is not refused here yet: the record holds no target counts until 4.3's
-- target half (rows part 6), which adds that refusal.
--
-- Locks, in the order every function of the record takes them
-- (generation, shape, assignment, seat, the feed's head): the generation's
-- row FOR SHARE first (0036's rule for the switch's mint; a raise waits
-- for each and each for a raise), the item's row FOR UPDATE, the mover's
-- seat and the item's group's seat FOR SHARE (`ownership_item_now`'s
-- order), the feed's head before the switch's mint, so the feed is in mint
-- order (0039).
--
-- A seat holder's login moves and assigns its own store's items only.
-- Same rules as 0039's and 0041's: SECURITY DEFINER, search path pinned to
-- this schema with pg_temp last, REVOKE FROM PUBLIC; each serving
-- migrate's narrowing grants EXECUTE on every `ownership_*` function to
-- the seat holders' logins.

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_move_intent(store text, item text, from_group integer,
                                               from_database integer, from_epoch bigint,
                                               to_group integer, to_database integer,
                                               mover text, mover_generation integer,
                                               mover_epoch bigint, why text,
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
    IF why IS NULL OR why = '' THEN
        RAISE EXCEPTION 'item move refused: a move of %''s item % says why', store, item;
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'item move refused: % moves % items only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;

    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT s.writer_groups INTO counted FROM ownership_shape s WHERE s.store = store FOR SHARE;
    IF to_group IS NULL OR to_group < 0 OR to_group >= coalesce(counted, 0)
       OR to_database IS NULL OR to_database < 0 THEN
        RAISE EXCEPTION 'item move refused: %''s item % cannot move to group % database %: % has % writer groups. Nothing is written',
            store, item, coalesce(to_group::text, 'none'), coalesce(to_database::text, 'none'),
            store, coalesce(counted, 0);
    END IF;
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

    -- The compare-and-set: the row as the mover read it, and the mover's
    -- seat as it holds it, in one statement.
    UPDATE ownership_assignment a
       SET state = 'moving', target_group = to_group, target_database = to_database
      FROM ownership_seat s
     WHERE a.store = store AND a.item = item
       AND a.state = 'open' AND a.writer_group = from_group AND a.database = from_database
       AND group_at = from_epoch
       AND NOT (to_group = a.writer_group AND to_database = a.database)
       AND s.store = store AND s.writer_group = 0
       AND s.holder = mover AND s.epoch = mover_epoch AND generation = mover_generation;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM mover OR seat_at IS DISTINCT FROM mover_epoch
           OR generation IS DISTINCT FROM mover_generation THEN
            RAISE EXCEPTION 'item move refused: the mover''s seat %/0 is %@% under generation % now, not %@% under generation % as this move holds it: only its holder moves %''s items. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it moves nothing',
                store, coalesce(seat_by, 'none'), coalesce(seat_at::text, 'none'), generation,
                coalesce(mover, 'none'), coalesce(mover_epoch::text, 'none'),
                coalesce(mover_generation::text, 'none'), store;
        END IF;
        IF held_state = 'moving' THEN
            RAISE EXCEPTION 'item move refused: %''s item % is moving to group % database % already: an intent starts a move of an open item only. Nothing is written',
                store, item, held_to, held_to_in;
        END IF;
        IF held_group = to_group AND held_in = to_database THEN
            RAISE EXCEPTION 'item move refused: %''s item % is in group % database % already: a move names another. Nothing is written',
                store, item, held_group, held_in;
        END IF;
        RAISE EXCEPTION 'item move refused: %''s item % is in group % database % at epoch % now, not open in group % database % at epoch % as this move read it: another changed it. Nothing is written. Next: read the item again (ownership_item_now) and decide again',
            store, item, held_group, coalesce(held_in::text, 'none'), group_at,
            coalesce(from_group::text, 'none'), coalesce(from_database::text, 'none'),
            coalesce(from_epoch::text, 'none');
    END IF;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
            held_group || '/' || held_in || '@' || held_at,
            held_group || '/' || held_in || '@' || held_at
                || ' moving to ' || to_group || '/' || to_database,
            session_user, why);
    epoch := group_at;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_move_switch(store text, item text, from_group integer,
                                               from_database integer, from_epoch bigint,
                                               to_group integer, to_database integer, kind text,
                                               mover text, mover_generation integer,
                                               mover_epoch bigint,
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
           target_group = NULL, target_database = NULL, epoch = nextval('ownership_epoch')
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
            to_group || '/' || to_database || '@' || epoch, session_user, kind);
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_move_abort(store text, item text, from_group integer,
                                              from_database integer, from_epoch bigint,
                                              to_group integer, to_database integer,
                                              mover text, mover_generation integer,
                                              mover_epoch bigint,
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

    -- The compare-and-set: the row as the mover read it, and the mover's
    -- seat as it holds it, in one statement. Its group, database and epoch
    -- are kept: the token is unchanged (M2 10.6).
    UPDATE ownership_assignment a
       SET state = 'open', target_group = NULL, target_database = NULL
      FROM ownership_seat s
     WHERE a.store = store AND a.item = item
       AND a.state = 'moving' AND a.writer_group = from_group AND a.database = from_database
       AND a.target_group = to_group AND a.target_database = to_database
       AND group_at = from_epoch
       AND s.store = store AND s.writer_group = 0
       AND s.holder = mover AND s.epoch = mover_epoch AND generation = mover_generation;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM mover OR seat_at IS DISTINCT FROM mover_epoch
           OR generation IS DISTINCT FROM mover_generation THEN
            RAISE EXCEPTION 'item move refused: the mover''s seat %/0 is %@% under generation % now, not %@% under generation % as this move holds it: only its holder moves %''s items. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it moves nothing',
                store, coalesce(seat_by, 'none'), coalesce(seat_at::text, 'none'), generation,
                coalesce(mover, 'none'), coalesce(mover_epoch::text, 'none'),
                coalesce(mover_generation::text, 'none'), store;
        END IF;
        IF held_state = 'open' THEN
            RAISE EXCEPTION 'item move refused: %''s item % is open in group % database %, not moving: an abort undoes only a move the record holds. Nothing is written',
                store, item, held_group, coalesce(held_in::text, 'none');
        END IF;
        RAISE EXCEPTION 'item move refused: %''s item % is in group % database % at epoch %, moving to group % database % now, not as this move read it (group % database % at epoch %, moving to group % database %): another changed it. Nothing is written. Next: read the item again (ownership_item_now) and decide again',
            store, item, held_group, held_in, group_at, held_to, held_to_in,
            coalesce(from_group::text, 'none'), coalesce(from_database::text, 'none'),
            coalesce(from_epoch::text, 'none'), coalesce(to_group::text, 'none'),
            coalesce(to_database::text, 'none');
    END IF;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item,
            held_group || '/' || held_in || '@' || held_at
                || ' moving to ' || held_to || '/' || held_to_in,
            held_group || '/' || held_in || '@' || held_at, session_user,
            'PartitionMoveAborted');
    epoch := group_at;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_assign_item(store text, item text, writer_group integer,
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

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'assignment:' || store || '/' || item, NULL,
            writer_group || '/' || database || '@0', session_user, 'ItemAssigned');
    -- Its token: its epoch is 0, so its group's seat's, as compared.
    epoch := seat_at;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_move_account(account_id text, from_partition text,
                                                to_partition text, holder text,
                                                holder_generation integer, holder_epoch bigint)
         RETURNS text
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held_generation integer;
    held_group      integer;
    held_in         text;
    seat_by         text;
    seat_at         bigint;
    sequence        bigint;
    moved           text;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_instrument', 'meridian_street',
                              'meridian_conductor') THEN
        RAISE EXCEPTION 'account move refused: only the book''s login moves account rows, not %',
            session_user;
    END IF;
    IF account_id IS NULL OR account_id = '' THEN
        RAISE EXCEPTION 'account move refused: a move names its account';
    END IF;
    IF from_partition IS NULL OR from_partition = '' OR to_partition IS NULL
       OR to_partition = '' OR from_partition = to_partition THEN
        RAISE EXCEPTION 'account move refused: account %''s move names the partition it leaves and another it goes to, not % and %',
            account_id, coalesce(from_partition, 'none'), coalesce(to_partition, 'none');
    END IF;

    SELECT g.generation INTO STRICT held_generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group INTO held_group
      FROM ownership_assignment a WHERE a.store = 'bor' AND a.item = from_partition FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no book partition % to move account % from. Nothing is written',
            from_partition, account_id;
    END IF;
    PERFORM 1 FROM ownership_assignment a WHERE a.store = 'bor' AND a.item = to_partition FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no book partition % to move account % to. Nothing is written',
            to_partition, account_id;
    END IF;
    SELECT o.partition INTO held_in FROM ownership_account o WHERE o.account_id = account_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no row of account %: an account is placed before it moves. Nothing is written',
            account_id;
    END IF;
    SELECT s.holder, s.epoch INTO seat_by, seat_at
      FROM ownership_seat s WHERE s.store = 'bor' AND s.writer_group = held_group FOR SHARE;

    -- The feed's head held before the row, so the feed is in commit order
    -- (0039); a refusal below rolls it back.
    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    -- The compare-and-set: the row as the source's writer read it, and
    -- that writer's seat as it holds it, in one statement.
    UPDATE ownership_account o SET partition = to_partition
      FROM ownership_seat s
     WHERE o.account_id = account_id AND o.partition = from_partition
       AND s.store = 'bor' AND s.writer_group = held_group
       AND s.holder = holder AND s.epoch = holder_epoch AND held_generation = holder_generation
    RETURNING o.partition INTO moved;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM holder OR seat_at IS DISTINCT FROM holder_epoch
           OR held_generation IS DISTINCT FROM holder_generation THEN
            RAISE EXCEPTION 'account move refused: partition %''s writer group % seat is %@% under generation % now, not %@% under generation % as this move holds it: only its holder moves an account out of %. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it moves nothing',
                from_partition, held_group, coalesce(seat_by, 'none'),
                coalesce(seat_at::text, 'none'), held_generation, coalesce(holder, 'none'),
                coalesce(holder_epoch::text, 'none'), coalesce(holder_generation::text, 'none'),
                from_partition;
        END IF;
        RAISE EXCEPTION 'account move refused: account % is in partition % now, not % as this move read it: another changed it. Nothing is written. Next: read the account again (ownership_account_now) and decide again',
            account_id, held_in, from_partition;
    END IF;

    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'account:' || account_id, from_partition, moved,
            session_user, 'AccountMoved');
    RETURN moved;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_move_intent(text, text, integer, integer, bigint, integer,
                                             integer, text, integer, bigint, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_move_switch(text, text, integer, integer, bigint, integer,
                                             integer, text, text, integer, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_move_abort(text, text, integer, integer, bigint, integer,
                                            integer, text, integer, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_assign_item(text, text, integer, integer, text, integer, bigint)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_move_account(text, text, text, text, integer, bigint)
    FROM PUBLIC;
