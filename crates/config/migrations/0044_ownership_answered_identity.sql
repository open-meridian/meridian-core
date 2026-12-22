-- The control database's identity a 6.4 raise answered, kept in the record
-- (M2 6.4, 10.3; DL 2026-12-21, "CONSENSUS: P1's floor read is the
-- record's own compare"). A writer with no Lease takes its seat through
-- the record (P1, DL 2026-12-20) and reads no generation floor: what says
-- a control timeline was answered is the record's own row, written by the
-- server in the raise's own transaction, never by a caller.
--
-- What it adds:
-- - `ownership_generation.last_answered_identity` (candidate): the control
--   database's identity, `<system identifier>/<timeline>` as
--   `meridian_changes::timeline::database_identity` reads it, that the
--   newest 6.4 raise (`control-timeline`, `control-first-identity`)
--   answered. Empty before the first such raise. Same row, same
--   transaction as the raise: not a second authority (M2 2.2). The
--   generation floor still witnesses the number: every raise writes it
--   there first (4.7, 10.3).
-- - `ownership_database_identity()` (candidate): that identity, read by
--   the server where it runs; empty on a server in recovery, which has no
--   write position. One expression for every function that reads it.
-- - `ownership_take_seat`, as 0039's, comparing the server's identity with
--   the one the record names, in the take's own transaction, and refused
--   by name where they differ or the server is in recovery (condition 1),
--   and before the store's seed has passed (0041's `seed_passed`; M2 2.5
--   rule 2, F2).
--   Its refusals that time settles -- the server in recovery, the identity
--   not answered, no shape, the seed not passed -- carry SQLSTATE 55000
--   (object_not_in_prerequisite_state); every other refusal is P0001: a
--   leased taker stands by again on the first and ends on the second (M2
--   2.5, review rows PR 1 R4 F4).
--   The same compare for shard takes and first placements is a recorded
--   follow-on, not made here.
-- - `ownership_identity_answered()` (candidate): whether the record names
--   the server's identity as answered, read as the record's owner: what a
--   raiser reads beside the floor (it raises unless the floor lists the
--   identity and the record names it, condition 2), and what a member told
--   no floor waits on.
-- - `ownership_raise_generation`, as 0038's, writing the identity from the
--   server for the two 6.4 causes, and refused by name on a server in
--   recovery for them. A restore's raise leaves it as it is: a restore to
--   the same identity would otherwise wait for a raise nobody makes (the
--   floor lists that identity), and one to a new identity is answered by
--   the 6.4 raise that follows (the restore orchestrator 5.1).
-- - `ownership_seat_cause(store, writer_group, since, epoch)`: the cause
--   that brought the seat from epoch `since` to `epoch`: the newest take's
--   why, or `seed` where the seed alone raised it (review rows PR 1 R4 F6,
--   R5 F7).
--
-- A record whose raise predates this migration names no identity: its
-- raiser raises once more, and every seat is taken again at the first
-- start after it (DL 2026-12-21, condition 2).
ALTER TABLE ownership_generation ADD COLUMN last_answered_identity text;

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_database_identity()
         RETURNS text
         LANGUAGE sql
         STABLE
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT CASE WHEN pg_is_in_recovery() THEN ''
                ELSE (SELECT system_identifier FROM pg_control_system())::text || '/'
                     || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) END
$body$);

    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_raise_generation(cause text, restore_id text, expected bigint,
                                                    floor bigint)
         RETURNS integer
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held     integer;
    numbered bigint;
    answered text;
BEGIN
    IF cause = 'restore' THEN
        IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                                  'meridian_street', 'meridian_conductor') THEN
            RAISE EXCEPTION 'generation raise refused: %, a seat holder''s login, raises for a new control timeline only, never for a restore',
                session_user;
        END IF;
        IF restore_id IS NULL OR restore_id = '' THEN
            RAISE EXCEPTION 'generation raise refused: a restore''s raise names its restore';
        END IF;
    ELSIF cause IN ('control-timeline', 'control-first-identity') THEN
        IF restore_id IS NOT NULL THEN
            RAISE EXCEPTION 'generation raise refused: a raise for a new control timeline names no restore (given %)',
                restore_id;
        END IF;
        -- The identity it answers, the server's own (DL 2026-12-21,
        -- condition 1): never an argument.
        answered := ownership_database_identity();
        IF answered IS NULL OR answered = '' THEN
            RAISE EXCEPTION 'generation raise refused: the control database is in recovery and has no identity yet; nothing is raised on it until it answers one';
        END IF;
    ELSE
        RAISE EXCEPTION 'generation raise refused: % is not a cause of a raise (restore, control-timeline, control-first-identity)',
            coalesce(cause, 'no cause');
    END IF;
    IF floor IS NULL OR floor < 1 THEN
        RAISE EXCEPTION 'generation raise refused: generation %: 0 means absent and is never minted',
            coalesce(floor::text, 'none');
    END IF;
    IF floor > 2147483647 THEN
        RAISE EXCEPTION 'generation raise refused: generation % is past the ceiling 2147483647; a generation never wraps',
            floor;
    END IF;

    SELECT g.generation INTO STRICT held FROM ownership_generation g FOR UPDATE;
    IF expected IS NULL OR expected <> held THEN
        RAISE EXCEPTION 'generation raise refused: the record''s generation is % now, not the % this raise read; another raise moved it',
            held, coalesce(expected::text, 'none');
    END IF;
    IF floor <= held THEN
        RAISE EXCEPTION 'generation raise refused: generation % is not above the record''s generation %',
            floor, held;
    END IF;

    UPDATE ownership_generation g
       SET generation = floor,
           last_restore_generation = CASE WHEN cause = 'restore' THEN floor::integer
                                          ELSE g.last_restore_generation END,
           last_restore_id = CASE WHEN cause = 'restore' THEN restore_id
                                  ELSE g.last_restore_id END,
           last_answered_identity = CASE WHEN cause = 'restore' THEN g.last_answered_identity
                                         ELSE answered END
     WHERE g.generation = held;

    UPDATE ownership_seat s SET holder = NULL, taken_at = NULL WHERE s.holder IS NOT NULL;
    UPDATE ownership_shard s SET holder = NULL, taken_at = NULL WHERE s.holder IS NOT NULL;

    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT numbered;
    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, restore_id)
    VALUES (numbered, clock_timestamp(), 'generation', held::text, floor::text, session_user,
            cause, restore_id);

    RETURN floor::integer;
END
$body$);

    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_take_seat(store text, writer_group integer, writer_groups integer,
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
    passed   bigint;
    held_by  text;
    held_at  bigint;
    sequence bigint;
    here     text;
    answered text;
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

    -- The control database's identity, the server's own, compared with
    -- the one the record names as answered, in the take's transaction
    -- (DL 2026-12-21, condition 1; M2 6.4: on a control timeline the
    -- record answers no token until the raise for it is written). Read
    -- first: a server in recovery has none, and takes nothing.
    here := ownership_database_identity();
    IF here IS NULL OR here = '' THEN
        RAISE EXCEPTION 'seat take refused: the control database is in recovery and has no identity yet: no seat is taken on it until it answers one'
            USING ERRCODE = '55000';
    END IF;

    -- The generation held for the take: a raise, which clears every holder,
    -- waits for it, and it for a raise.
    SELECT g.generation, g.last_answered_identity INTO STRICT generation, answered
      FROM ownership_generation g FOR SHARE;
    IF answered IS DISTINCT FROM here THEN
        RAISE EXCEPTION 'seat take refused: the control database is %, and the record names % as the identity its generation raise answered: no seat is taken on it until the raise for it is written (M2 6.4)',
            here, coalesce(answered, 'none') USING ERRCODE = '55000';
    END IF;

    SELECT s.writer_groups, s.shape_number, s.seed_passed INTO counted, numbered, passed
      FROM ownership_shape s WHERE s.store = store FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'seat take refused: the record has no shape for %; its migrate seeds it',
            store USING ERRCODE = '55000';
    END IF;
    -- No seat before the store's seed has passed (M2 2.5 rule 2, F2): the
    -- one state, read under the shape's lock the pass takes to write it.
    IF passed IS NULL THEN
        RAISE EXCEPTION 'seat take refused: the store''s seed has not passed: % takes no seat until its last migrate container has checked its seed (M2 2.5)',
            store USING ERRCODE = '55000';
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
END
$do$;

-- Whether the record names the identity of the server it runs on as the
-- one its newest 6.4 raise answered (condition 2): what a raiser reads
-- beside the floor, and what a member that does not raise waits on. False
-- on a server in recovery, which has none.
DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_identity_answered()
         RETURNS boolean
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT coalesce(g.last_answered_identity <> '' AND g.last_answered_identity = ownership_database_identity(),
                    false)
      FROM ownership_generation g
$body$);
END
$do$;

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

REVOKE ALL ON FUNCTION ownership_database_identity() FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_identity_answered() FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_seat_cause(text, integer, bigint, bigint) FROM PUBLIC;
