-- The ownership record's two reads (review-b1-pr1 F1, N1; the restore
-- orchestrator 5.1 and 9.5): no component's login holds a right on an
-- `ownership_*` table or sequence, so what a caller of the raise reads, it
-- reads through these, beside the raise, each run as the record's owner:
--
-- - `ownership_generation_read()`: the record's generation now, the value a
--   raise passes as `expected`.
-- - `ownership_raise_landed(raised)`: whether the caller's raise to
--   `raised` landed, for a call whose outcome is not known (M2 2.3). It
--   reads the row FOR SHARE, which waits for a raise still in flight on
--   another session (and needs UPDATE on the table, which only the owner
--   has now), then the change row in a statement of its own, so it sees
--   what that raise committed. Only a change row the caller's own login
--   made answers it (review-b1-pr2-4a F10): another raiser's to the same
--   generation is not this caller's raise.
--
-- Nobody but the owner may call them here. Each serving migrate grants the
-- serving role the schema's tables, sequences and functions by name, the
-- record's left out (review-b1-pr2-4a F1), takes back any right on them an
-- earlier migrate gave, and grants EXECUTE on the record's functions to the
-- seat holders' logins (`meridian_changes::serving::narrow_the_record`).
--
-- Known gap: the serving role's default privileges still grant a table made
-- later its rights, so an `ownership_*` table a later migration adds is
-- open to every login from that migration until the narrowing, in the same
-- migrate Job, takes them back.
DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_generation_read()
         RETURNS integer
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT g.generation FROM ownership_generation g
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_raise_landed(raised bigint)
         RETURNS boolean
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held integer;
BEGIN
    SELECT g.generation INTO STRICT held FROM ownership_generation g FOR SHARE;
    IF raised IS NULL OR held < raised THEN
        RETURN false;
    END IF;
    RETURN EXISTS (SELECT 1 FROM ownership_change c
                    WHERE c.what = 'generation' AND c.became = raised::text
                      AND c.who = session_user::text);
END
$body$);
END
$do$;

-- The raise checks the caller's login against the cause (M2 2.1, "functions
-- that check the login"; review-b1-pr2-4a F5): a seat holder's login
-- (`meridian_changes::serving::SEAT_HOLDERS`, named here as the logins
-- are) raises for a new control timeline (M2 6.4) and never for a restore,
-- which sets the newest restore's generation and ID the stores read to tell
-- a restore from a 6.4 raise. The restore's own login comes with the
-- restore (the restore orchestrator 5.1). A 6.4 raise is
-- `control-first-identity` where the floor lists no earlier one -- the
-- first identity a deployment's members look at, no timeline change -- so
-- the record says what happened (the coordinator and the CTO, 2026-12-13).
-- Otherwise the function is 0036's.
DO $do$
BEGIN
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
    held    integer;
    numbered bigint;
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
                                  ELSE g.last_restore_id END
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

REVOKE ALL ON FUNCTION ownership_generation_read() FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_raise_landed(bigint) FROM PUBLIC;
