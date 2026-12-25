-- The record's items and accounts (M2 2.2, 2.3, 2.5, 4.5; v32 item 1, the
-- 2026-12-14 consensus on B2's question 1). A data migration's functions:
-- a read-only review precedes the stage's first CI (M2 2.5).
--
-- What it adds:
-- - `ownership_assignment` (M2 2.2, the spec's word): per item (a book
--   partition, a lake dataset or range, a store's `control`), its store,
--   writer group, database, epoch and state (`open`, or `moving` with the
--   move's target group and database), and `parent` for a split range's
--   lineage. No table of group -> database: the item's row names its
--   database (A11).
-- - `ownership_seed_assignment(store, item, writer_group, database, epoch,
--   valid_from_ns, written)`: run by a store's `migrate`, once per item and
--   database, after its seats' seed (M2 2.5). An open head in `database` at `epoch` names the
--   item's group and database where the record names none yet; where it
--   does, the record's are kept (a count changes nothing by itself, 4.3
--   step 4), and a head that names another group there (`named`: its own
--   `writer_group`, not the rendezvous) is answered as a difference to
--   report (4.5: the record's row wins). A head no one wrote (`written` false: a database added later
--   holds one of every item) is not where the item is found: a written
--   head outranks it, in any container's order, as v31's furthest head
--   does, and it never displaces or contradicts a row that names a
--   database. Two written open heads in two databases are refused by name:
--   one open head, where the record names it, is never guessed between. The
--   epoch is raised to the greater, and the record's sequence moved past
--   it, as a seat's seed does. Re-runnable: it only ever raises. -1 says
--   a pointer head in that database and no open head there: the row made
--   with no database, nothing raised, for the check to decide; where the
--   record names that database, on any run, its database is cleared (its
--   group and epoch kept) for a later container's open head or the check.
-- - `ownership_check_seed(store)` (0039's, made again): also refuses by
--   name an item no database seeded an open head for, and an account
--   placed in a partition no database of the book seeded.
-- - `ownership_item_now(store, item)`: the item's group, database, state,
--   the move's target, and its token `(generation, greatest(the item's
--   epoch, its group's seat epoch))`, computed here in one call under the
--   rows' shared locks (M2 2.3: the record's answer is the only source of
--   a token; a member never combines parts it cached at different times).
-- - `ownership_account` (M2 2.2, 4.5): per account, its partition. An
--   index: the journals' close and open entries are the source.
-- - `ownership_seed_accounts(account_ids, partitions, valid_from_ns)`: the
--   accounts' rows from the book's journals (M2 2.5), set-based, one change row per row it
--   makes. Re-runnable: an account the record places already keeps its
--   row, and one the journals place elsewhere is answered as a difference
--   to report, never refused (4.5: the record's row wins). One open in two
--   partitions is refused by name, and the batch writes nothing. One in a partition
--   the record holds no book item for is refused by the check, once every
--   database has seeded its items.
-- - `ownership_place_account(account_id, partition)`: a first placement
--   (M2 4.5): the row is unique, so a second first placement answers the
--   first's partition and writes nothing; its change row, cause
--   `first-placement`, is the record of the placement (`AccountPlaced`, a
--   name only in contract 31). Only in a partition the record holds for the book.
-- - `ownership_account_now(account_id)`: the account's partition, or none,
--   with the cause of its newest change row and the database the record's
--   item row names for that partition, in one statement: the read on a
--   member's cache miss, never per act (4.5). Where the partition's database holds
--   no row of the account, the cause alone decides (DL 2026-12-20, rows
--   part 5 item 4, Q1): a first placement is placed again there; any other
--   cause, or none, is held and then refused, and only the book's own open
--   passes -- no other database's journal is read.
--
-- - `ownership_shape` gains `seed_passed` (M2 2.5 rule 2: "The pass is one
--   state, read from the record"): the sequence of the change row that
--   recorded the store's seed passing, none before. Written once, by
--   `ownership_pass_seed(store)`, in its caller's transaction: the store's
--   last migrate container's check (`ownership_check_seed`) where the store
--   has several databases or groups to check, and a single-container
--   store's seed. Never cleared: a roll within the record's releases is not
--   a stop. Its change row is `seed:<store>`, `passed`, cause `seed-passed`
--   (not backfilled: it happens now, not in a store's past). Before it, a seat
--   take is refused, and so is an account's first placement.
--
-- - `ownership_change` gains `backfilled` and `valid_from_ns` (M2 2.4's
--   backfill, T14): every row a seed writes is marked backfilled, its record
--   time its own (`at`) and its valid time the store's where one is kept --
--   an item's from the takeover that raised its epoch
--   (`*_writer_took_over`), an account's from its open entry in the journal
--   -- and none (a gap) where none is. A reader of the history reads `WHERE
--   NOT backfilled` by its own index, so 100k seeded accounts' rows are
--   never paged through.
--
-- A seat holder's login seeds only its own store's items, and only the
-- book's login writes account rows (M2 2.1, A12). The owner and the
-- migrate's login are not refused by login, as 0039's functions are not.
--
-- Same rules as 0038's and 0039's: SECURITY DEFINER, search path pinned to
-- this schema with pg_temp last, REVOKE FROM PUBLIC; each serving
-- migrate's narrowing grants EXECUTE to the seat holders' logins and takes
-- back any right on the new tables (0038's known gap holds for them until
-- then). The seed holds the generation's row FOR UPDATE across its read of
-- the sequence and its setval (0036's rule).

ALTER TABLE ownership_change
    ADD COLUMN backfilled    boolean NOT NULL DEFAULT false,
    ADD COLUMN valid_from_ns bigint;
ALTER TABLE ownership_shape ADD COLUMN seed_passed bigint;
CREATE INDEX ownership_change_not_backfilled ON ownership_change (sequence)
    WHERE NOT backfilled;
-- An account's newest change row, read with its row on a miss
-- (`ownership_account_now`), by its own index: never a scan of the feed.
CREATE INDEX ownership_change_by_what ON ownership_change (what, sequence);

-- The pass, recorded once (M2 2.5 rule 2).
DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_pass_seed(store text)
         RETURNS bigint
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    passed   bigint;
    sequence bigint;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'seat seed refused: % passes % seeds only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    SELECT s.seed_passed INTO passed FROM ownership_shape s WHERE s.store = store FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'seat seed refused: the record has no shape for %: its seats are seeded before its seed passes',
            store;
    END IF;
    IF passed IS NOT NULL THEN
        RETURN passed;
    END IF;
    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'seed:' || store, NULL, 'passed', session_user,
            'seed-passed');
    UPDATE ownership_shape s SET seed_passed = sequence WHERE s.store = store;
    RETURN sequence;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_pass_seed(text) FROM PUBLIC;

CREATE TABLE ownership_assignment (
    store           text    NOT NULL CHECK (store <> ''),
    item            text    NOT NULL CHECK (item <> ''),
    writer_group    integer NOT NULL CHECK (writer_group >= 0),
    -- None only between a seed that found a pointer head alone and one
    -- that found the open head; the check refuses it (M2 2.5).
    database        integer CHECK (database >= 0),
    epoch           bigint  NOT NULL DEFAULT 0 CHECK (epoch >= 0),
    state           text    NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'moving')),
    target_group    integer CHECK (target_group >= 0),
    target_database integer CHECK (target_database >= 0),
    parent          text,
    -- Whether the head the row's database was seeded from was written: the
    -- seed's alone (M2 2.5), false only for a head no one wrote, which a
    -- written head found later outranks.
    written         boolean NOT NULL DEFAULT true,
    PRIMARY KEY (store, item),
    CHECK ((state = 'moving') = (target_group IS NOT NULL)),
    CHECK ((target_group IS NULL) = (target_database IS NULL)),
    CHECK (state = 'open' OR database IS NOT NULL)
);

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_seed_assignment(store text, item text, writer_group integer,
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

    -- The store's count, which its seats' seed recorded first.
    SELECT s.writer_groups INTO counted FROM ownership_shape s WHERE s.store = store FOR SHARE;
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
       AND written AND NOT held_written THEN
        -- A written head outranks the one no one wrote the record named
        -- the item's database from (v31's furthest head): it names the
        -- item's group and database, in either container's order.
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
        -- where the item is; a second written open head is refused.
        IF epoch <> -1 AND held_in = database AND written AND NOT held_written THEN
            UPDATE ownership_assignment a SET written = true
             WHERE a.store = store AND a.item = item;
        END IF;
        -- A pointer head where the record names the item's database, on
        -- any run: its open head is in another database or nowhere. The
        -- row's database is cleared, its group and epoch kept: a later
        -- container's open head names it again, or ownership_check_seed
        -- refuses it (M2 2.5). A move in flight is the move's.
        IF epoch = -1 AND held_in = database AND held_state = 'open' THEN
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
            RAISE EXCEPTION 'item seed refused: %''s item % has a written open head in database %, and the record holds it in database %, where it is written too: a seed never guesses which owns it. Nothing for this item is written, and the upgrade stops at this container. Next: read the item''s head row in both databases (the book''s `book_partition_head`, the lake''s `lake_partition`) and report this message with them: one is a copy a move left behind. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
                store, item, database, held_in;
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

    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_check_seed(store text)
         RETURNS void
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    unseeded integer;
    no_open  text;
    placed   text;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'seat seed refused: % closes % seeds only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    SELECT min(s.writer_group) INTO unseeded
      FROM ownership_seat s WHERE s.store = store AND s.epoch = 0;
    IF unseeded IS NOT NULL THEN
        RAISE EXCEPTION 'seat seed refused: %''s writer group % holds a pointer head and no open head anywhere: no database seeded it; a pointer head with no open head anywhere stops the migration. The check writes nothing. Next: read the heads that group owns in each of %''s databases (the book''s `book_partition_head`, the lake''s `lake_partition`, by `writer_group`) and report this message with them: a move left each a pointer, and no database this upgrade brings holds its open head. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
            store, unseeded, store;
    END IF;
    SELECT min(a.item) INTO no_open
      FROM ownership_assignment a WHERE a.store = store AND a.database IS NULL;
    IF no_open IS NOT NULL THEN
        RAISE EXCEPTION 'item seed refused: %''s item % has a pointer head and no open head anywhere: no database seeded it; a pointer head with no open head anywhere stops the migration. The check writes nothing. Next: read the item''s head row in each of %''s databases (the book''s `book_partition_head`, the lake''s `lake_partition`) and report this message with them: a move left the pointer, and no database this upgrade brings holds its open head. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
            store, no_open, store;
    END IF;
    -- Every account placed in a partition the record holds for the book.
    IF store = 'bor' THEN
        SELECT o.account_id, o.partition INTO placed, no_open
          FROM ownership_account o
         WHERE NOT EXISTS (SELECT 1 FROM ownership_assignment a
                            WHERE a.store = 'bor' AND a.item = o.partition)
         ORDER BY o.account_id LIMIT 1;
        IF FOUND THEN
            RAISE EXCEPTION 'account seed refused: account % is placed in partition %, and the record holds no book partition %: no database of the book seeded it. The check writes nothing. Next: read the account''s entries in each of the book''s databases (`book_entry`, its `meridian.v1.AccountMoved` close naming %) and partition %''s head row in each (`book_partition_head`), and report this message with them. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
                placed, no_open, no_open, no_open, no_open;
        END IF;
    END IF;
    -- Checked: the store's seed has passed (M2 2.5 rule 2), in the
    -- check's own transaction.
    PERFORM ownership_pass_seed(store);
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_item_now(store text, item text,
                                            OUT writer_group integer, OUT database integer,
                                            OUT state text, OUT target_group integer,
                                            OUT target_database integer,
                                            OUT generation integer, OUT epoch bigint)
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
    SELECT a.writer_group, a.database, a.state, a.target_group, a.target_database, a.epoch
      INTO writer_group, database, state, target_group, target_database, item_at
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
END
$do$;

REVOKE ALL ON FUNCTION ownership_seed_assignment(text, text, integer, integer, bigint, bigint,
                                                  boolean, boolean)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_check_seed(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_item_now(text, text) FROM PUBLIC;

-- Each account's partition (M2 2.2, 4.5): the index.
CREATE TABLE ownership_account (
    account_id text PRIMARY KEY CHECK (account_id <> ''),
    partition  text NOT NULL CHECK (partition <> '')
);

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_seed_accounts(account_ids text[], partitions text[],
                                                 valid_from_ns bigint[],
                                                 OUT made bigint, OUT differs text[])
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    named    text;
    sequence bigint;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_instrument', 'meridian_street',
                              'meridian_conductor') THEN
        RAISE EXCEPTION 'account seed refused: only the book''s login writes account rows, not %',
            session_user;
    END IF;
    IF account_ids IS NULL OR partitions IS NULL
       OR cardinality(account_ids) <> cardinality(partitions)
       OR cardinality(account_ids) <> coalesce(cardinality(valid_from_ns), -1) THEN
        RAISE EXCEPTION 'account seed refused: % accounts, % partitions and % valid times; each account names its partition and its valid time (none for a gap)',
            coalesce(cardinality(account_ids)::text, 'no'),
            coalesce(cardinality(partitions)::text, 'no'),
            coalesce(cardinality(valid_from_ns)::text, 'no');
    END IF;
    SELECT x.account_id INTO named FROM unnest(account_ids, partitions) AS x(account_id, partition)
     WHERE x.account_id IS NULL OR x.account_id = '' OR x.partition IS NULL OR x.partition = ''
     LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'account seed refused: an account % names no partition, or a partition no account',
            coalesce(quote_literal(named), 'with no ID');
    END IF;
    -- One open placement per account: the journals name one partition.
    SELECT x.account_id INTO named FROM unnest(account_ids, partitions) AS x(account_id, partition)
     GROUP BY x.account_id HAVING count(DISTINCT x.partition) > 1 LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'account seed refused: account % is open in more than one partition of this database''s journals: a seed never guesses which holds it. Nothing of this batch is written. Next: read the account''s last entry in each partition of this database (`book_entry`) and report this message with them. To go back to the release before, restore a backup taken before this upgrade (`meridian restore`)',
            named;
    END IF;
    -- Placed in a partition the record holds for the book: checked by
    -- ownership_check_seed once every database has seeded its items, since
    -- a move closed toward another database's partition names an item that
    -- database seeds later.
    -- The feed's head held for the rows' numbers: one change row each.
    SELECT h.last_sequence INTO STRICT sequence FROM ownership_change_head h FOR UPDATE;
    WITH made_rows AS (
        INSERT INTO ownership_account (account_id, partition)
        SELECT DISTINCT x.account_id, x.partition
          FROM unnest(account_ids, partitions) AS x(account_id, partition)
        ON CONFLICT ON CONSTRAINT ownership_account_pkey DO NOTHING
        RETURNING account_id, partition
    ), given AS (
        -- Each account's valid time: its open entry's, none where the
        -- journals keep none (a gap, M2 2.4).
        SELECT x.account_id, max(x.valid_from_ns) AS valid_from_ns
          FROM unnest(account_ids, valid_from_ns) AS x(account_id, valid_from_ns)
         GROUP BY x.account_id
    ), numbered AS (
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                      backfilled, valid_from_ns)
        SELECT sequence + row_number() OVER (ORDER BY m.account_id), clock_timestamp(),
               'account:' || m.account_id, NULL, m.partition, session_user, 'seed', true,
               g.valid_from_ns
          FROM made_rows m JOIN given g ON g.account_id = m.account_id
        RETURNING 1
    )
    SELECT count(*) INTO made FROM numbered;
    -- An account the record places already keeps its row (M2 4.5: the
    -- record's row wins); one the journals place elsewhere is reported,
    -- never refused. Looked at after the insert, so a first placement made
    -- meanwhile is seen too.
    SELECT coalesce(array_agg(format('account %s: this database''s journals place it in partition %s, and the record places it in %s: the record''s row is kept (M2 4.5)',
                                     x.account_id, x.partition, a.partition)
                              ORDER BY x.account_id), '{}')
      INTO differs
      FROM (SELECT DISTINCT u.account_id, u.partition
              FROM unnest(account_ids, partitions) AS u(account_id, partition)) x
      JOIN ownership_account a ON a.account_id = x.account_id
     WHERE a.partition <> x.partition;
    UPDATE ownership_change_head h SET last_sequence = sequence + made;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_place_account(account_id text, partition text)
         RETURNS text
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    placed   text;
    sequence bigint;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_instrument', 'meridian_street',
                              'meridian_conductor') THEN
        RAISE EXCEPTION 'account placement refused: only the book''s login writes account rows, not %',
            session_user;
    END IF;
    IF account_id IS NULL OR account_id = '' THEN
        RAISE EXCEPTION 'account placement refused: a placement names its account';
    END IF;
    IF partition IS NULL OR partition = '' THEN
        RAISE EXCEPTION 'account placement refused: account % is placed in no partition', account_id;
    END IF;
    -- No first placement before the book's seed has passed (M2 2.5 rule
    -- 2; the fold's "first placements are refused until the fold has
    -- passed"): the journals' accounts are not all in the record yet.
    PERFORM 1 FROM ownership_shape s
     WHERE s.store = 'bor' AND s.seed_passed IS NOT NULL FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account placement refused: the book''s seed has not passed: account % is placed once its last migrate container has checked the seed (M2 2.5)',
            account_id;
    END IF;
    PERFORM 1 FROM ownership_assignment a WHERE a.store = 'bor' AND a.item = partition;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account placement refused: the record holds no book partition % to place account % in',
            partition, account_id;
    END IF;
    -- Placed already: fixed at its first placement (M2 4.5), which
    -- answers, and nothing is written.
    SELECT o.partition INTO placed FROM ownership_account o WHERE o.account_id = account_id;
    IF FOUND THEN
        RETURN placed;
    END IF;
    -- The feed's head before the row, in the order the seed takes them.
    SELECT h.last_sequence + 1 INTO STRICT sequence FROM ownership_change_head h FOR UPDATE;
    INSERT INTO ownership_account AS o (account_id, partition) VALUES (account_id, partition)
        ON CONFLICT ON CONSTRAINT ownership_account_pkey DO NOTHING
        RETURNING o.partition INTO placed;
    IF placed IS NULL THEN
        SELECT o.partition INTO STRICT placed FROM ownership_account o
         WHERE o.account_id = account_id;
        RETURN placed;
    END IF;
    UPDATE ownership_change_head h SET last_sequence = sequence;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'account:' || account_id, NULL, placed, session_user,
            'first-placement');
    RETURN placed;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_account_now(account_id text, OUT partition text,
                                               OUT cause text, OUT database integer)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT o.partition,
           (SELECT c.cause FROM ownership_change c
             WHERE c.what = 'account:' || o.account_id
             ORDER BY c.sequence DESC LIMIT 1),
           (SELECT a.database FROM ownership_assignment a
             WHERE a.store = 'bor' AND a.item = o.partition)
      FROM ownership_account o WHERE o.account_id = $1
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_seed_accounts(text[], text[], bigint[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_place_account(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_account_now(text) FROM PUBLIC;
