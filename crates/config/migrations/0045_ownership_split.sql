-- A seat's cause between two epochs (M2 I5; rows PR 1b).
--
-- What it adds:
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
