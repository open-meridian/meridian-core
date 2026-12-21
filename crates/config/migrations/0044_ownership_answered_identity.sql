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
-- - `ownership_raise_generation`, as 0038's, writing the identity from the
--   server for the two 6.4 causes, and refused by name on a server in
--   recovery for them. A restore's raise leaves it as it is: a restore to
--   the same identity would otherwise wait for a raise nobody makes (the
--   floor lists that identity), and one to a new identity is answered by
--   the 6.4 raise that follows (the restore orchestrator 5.1).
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
END
$do$;

REVOKE ALL ON FUNCTION ownership_database_identity() FROM PUBLIC;
