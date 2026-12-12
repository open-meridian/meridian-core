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
-- Nobody but the owner may call them here; each serving migrate grants
-- EXECUTE on the record's functions to the seat holders' logins and takes
-- every right on the record's tables, its sequence and its functions from
-- the serving role (`meridian_changes::serving::narrow_the_record`).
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

REVOKE ALL ON FUNCTION ownership_generation_read() FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_raise_landed(bigint) FROM PUBLIC;
