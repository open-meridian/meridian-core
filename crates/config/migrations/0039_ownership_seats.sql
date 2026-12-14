-- Seats through the record (M2 2.2, 2.3, 2.5, 3.2, 4.1 step 1). A data
-- migration: a read-only review precedes its first CI (M2 2.5).
--
-- What it adds:
-- - `ownership_shape` (candidate; M2 2.2, the current-count half only,
--   ruled 2026-12-13): per store, its writer-group count now and the
--   count's number, one more each time a seed records another count. No
--   target counts (4.3, item 6).
-- - `ownership_seed_seat(store, writer_groups, writer_group, epoch)`: run by a
--   store's `migrate` after its own migrations, once per writer group, with
--   the greatest head epoch of that group it finds in any of its databases.
--   It records the count (numbered again only where it changed), raises the
--   seat's epoch to the greater of its own and the one given, keeps its
--   holder, and moves the record's sequence past the one given, leaving
--   its value in the WAL each run. Re-runnable: it only ever raises, so a
--   rollback to v31 and a second upgrade never mint below a head, and
--   neither does a standby promoted after it. One change row, cause `seed`, for each row it
--   changed. Answers the seat's epoch after. An epoch at the ceiling
--   (2^63 - 1, M2 3.1) is refused by name, nothing written.
--   An epoch of -1 says a pointer head in that database and no open head
--   there: not refused there, and nothing raised (M2 2.5).
-- - `ownership_check_seed(store)`: run by the store's last migrate
--   container, once every database has seeded: refuses by name a seat
--   still at 0, a pointer head with no open head anywhere (M2 2.5).
-- - `ownership_take_seat(store, writer_group, writer_groups,
--   expected_holder, expected_epoch, holder, why)`: the seat's
--   compare-and-set (M2 2.3): against the seat as the taker read it
--   (holder, epoch), by a taker at the record's count, under the record's
--   generation; `epoch = nextval`, minted with the feed's head held, so
--   the feed is in mint order; one change row. Answers the token
--   (generation, epoch), or raises a named refusal and writes nothing.
-- - `ownership_seat_now(store, writer_group)`: the seat's holder and
--   epoch, the generation and the store's count, in one statement: what a
--   taker reads first, and reads back after a take whose outcome is not
--   known (it reads the seat FOR SHARE, so it waits for a take in flight).
--
-- The rule 0036 states at the sequence, kept here by both: every
-- nextval('ownership_epoch') locks ownership_generation first. The take
-- holds its row FOR SHARE before it mints; the seed holds it FOR UPDATE
-- across its read of the sequence and its setval, so no mint falls
-- between them. A later function that mints holds it too (a test reads
-- every function for it).
--
-- What it reads and writes on a database that already has holders: nothing
-- is cleared or lowered. The migration itself writes no row; the seed rows
-- come from each store's migrate, which runs after the conductor's.
--
-- A store is named as its component is (`conductor`, `bor`, `lake`,
-- `instrument`, `street`), and a seat holder's login is `meridian_<store>`
-- (`meridian_changes::serving::login_of`): a seat holder's login seeds and
-- takes its own store's seats only (M2 2.1, "functions that check the
-- login"). Any other login that may call them -- the owner, the migrate's --
-- is not refused by login.
--
-- Same rules as 0038's: SECURITY DEFINER, search path pinned to this
-- schema with pg_temp last, REVOKE FROM PUBLIC. Each serving migrate's
-- narrowing grants EXECUTE on every `ownership_*` function to the seat
-- holders' logins and takes back any right on `ownership_*` tables
-- (`meridian_changes::serving::narrow_the_record`), the new table's too.

CREATE TABLE ownership_shape (
    store         text    PRIMARY KEY,
    writer_groups integer NOT NULL CHECK (writer_groups >= 1),
    shape_number  bigint  NOT NULL CHECK (shape_number >= 1)
);

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_seed_seat(store text, writer_groups integer, writer_group integer,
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
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, NULL,
                writer_groups || '@1', session_user, 'seed');
    ELSIF counted <> writer_groups THEN
        UPDATE ownership_shape s SET writer_groups = writer_groups, shape_number = numbered + 1
         WHERE s.store = store;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, counted || '@' || numbered,
                writer_groups || '@' || (numbered + 1), session_user, 'seed');
    END IF;

    -- The seat: its holder kept, its epoch the greater.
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
    raised := greatest(held_at, epoch);
    IF raised > held_at THEN
        UPDATE ownership_seat s SET epoch = raised
         WHERE s.store = store AND s.writer_group = writer_group;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
        VALUES (sequence, clock_timestamp(), 'seat:' || store || '/' || writer_group,
                coalesce(held_by, 'none') || '@' || held_at,
                coalesce(held_by, 'none') || '@' || raised, session_user, 'seed');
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
        'CREATE FUNCTION ownership_take_seat(store text, writer_group integer, writer_groups integer,
                                             expected_holder text, expected_epoch bigint,
                                             holder text, why text,
                                             OUT generation integer, OUT epoch bigint)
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
    sequence bigint;
BEGIN
    IF store IS NULL OR store = '' THEN
        RAISE EXCEPTION 'seat take refused: a take names its store';
    END IF;
    IF holder IS NULL OR holder = '' THEN
        RAISE EXCEPTION 'seat take refused: a take names its holder';
    END IF;
    IF why IS NULL OR why = '' THEN
        RAISE EXCEPTION 'seat take refused: a take says why';
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'seat take refused: % takes % seats only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;

    -- The generation held for the take: a raise, which clears every holder,
    -- waits for it, and it for a raise.
    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;

    SELECT s.writer_groups, s.shape_number INTO counted, numbered
      FROM ownership_shape s WHERE s.store = store FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'seat take refused: the record has no shape for %; its migrate seeds it',
            store;
    END IF;
    IF writer_groups IS DISTINCT FROM counted THEN
        RAISE EXCEPTION 'seat take refused: not the owner: this member of % runs at % writer groups, the record''s count is % (shape %)',
            store, coalesce(writer_groups::text, 'no count of'), counted, numbered;
    END IF;
    IF writer_group IS NULL OR writer_group < 0 OR writer_group >= counted THEN
        RAISE EXCEPTION 'seat take refused: % has no writer group % at % writer groups',
            store, coalesce(writer_group::text, 'none'), counted;
    END IF;

    INSERT INTO ownership_seat (store, writer_group) VALUES (store, writer_group)
        ON CONFLICT DO NOTHING;
    SELECT s.holder, s.epoch INTO STRICT held_by, held_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR UPDATE;
    IF held_by IS DISTINCT FROM expected_holder OR held_at IS DISTINCT FROM expected_epoch THEN
        RAISE EXCEPTION 'seat take refused: the seat %/% is %@% now, not the %@% this take read; another took it',
            store, writer_group, coalesce(held_by, 'none'), held_at,
            coalesce(expected_holder, 'none'), coalesce(expected_epoch::text, 'none');
    END IF;

    -- The feed's head held before the mint: two takes of different seats
    -- hold nothing of each other's until here, so the feed's order is the
    -- order the epochs were minted in (review-245-r4 finding 1).
    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    epoch := nextval('ownership_epoch');
    UPDATE ownership_seat s SET holder = holder, epoch = epoch, taken_at = clock_timestamp(),
                                why = why
     WHERE s.store = store AND s.writer_group = writer_group;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'seat:' || store || '/' || writer_group,
            coalesce(held_by, 'none') || '@' || held_at, holder || '@' || epoch, session_user, why);
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_seat_now(store text, writer_group integer,
                                            OUT holder text, OUT epoch bigint,
                                            OUT generation integer, OUT writer_groups integer)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
BEGIN
    -- The seat FOR SHARE first: a take in flight on another session is
    -- waited for, and what it committed is read.
    SELECT s.holder, s.epoch INTO holder, epoch
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR SHARE;
    IF NOT FOUND THEN
        holder := NULL;
        epoch := 0;
    END IF;
    SELECT g.generation INTO STRICT generation FROM ownership_generation g;
    SELECT s.writer_groups INTO writer_groups FROM ownership_shape s WHERE s.store = store;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_check_seed(store text)
         RETURNS void
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    unseeded integer;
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
        RAISE EXCEPTION 'seat seed refused: %''s writer group % holds a pointer head and no open head anywhere: no database seeded it; a pointer head with no open head anywhere stops the migration',
            store, unseeded;
    END IF;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_seed_seat(text, integer, integer, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_check_seed(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_take_seat(text, integer, integer, text, bigint, text, text)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_seat_now(text, integer) FROM PUBLIC;
