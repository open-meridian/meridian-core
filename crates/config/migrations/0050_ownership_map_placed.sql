-- The owner map past a lowered count of writer groups (M5 5.1; M2 2.3; v32
-- item 3, B2 part 3b; CTO batch 1226d). Functions only; no table, no column
-- and no index.
--
-- A store's count lowered, a row that names a group at or past it keeps
-- that name (rows part 6 ends that), and is written by the group the count
-- places it in, which is the one an asker must be sent to. Where a row is
-- placed is the members' rule, in Rust (rendezvous hashing, a lake range by
-- its dataset), and is not copied here: the map's one maker places the row
-- and takes its token from what these answer.
--
-- - `ownership_map_items`, as 0048's, and after its columns the store's
--   `writer_groups`, none where the record holds no shape for it. For a row
--   whose group is at or past that count:
--   - its epoch is the item's own, not joined with a seat's: the seat of
--     the group it names is the going group's, and the group it is placed
--     in is not known here;
--   - its `changed_at` is also the newest change of any seat of its store,
--     since which seat's take moves its token is not known here either.
--     That tells such a row more often than needed, and never less.
--   For every row, `changed_at` is also the store's newest change of shape
--   whose count, before it or after it, was at or under the row's group:
--   the lowering that put the row past the count, and the raise that brought
--   it back inside. A row of group 0 has no such change, so a store at one
--   group is answered what 0048 answered.
-- - `ownership_map_seats(stores)`: each seat of the stores named and its
--   epoch, read in the map's own snapshot, for the token of a row placed
--   past the count: `(generation, greatest(item epoch, the placed group's
--   seat epoch))`, M2 2.3's formula for the group that writes it.
--
-- An answer's columns can't be added in place, so `ownership_map_items` is
-- dropped and made again in this one transaction, and each login that could
-- call it still can, and can call `ownership_map_seats`: who reads the map
-- reads both, and nobody else either. An older binary reads the map's
-- columns by name, so its read is unchanged.
--
-- Same rules as 0048's: SECURITY DEFINER, search path pinned to this schema
-- with pg_temp last, REVOKE FROM PUBLIC. A configuration migration, inside
-- the rollback interim Q70 rules: additive, and nothing an older release
-- reads.

DO $do$
DECLARE
    granted record;
    kept    text[] := '{}';
    grants  text;
BEGIN
    FOR granted IN
        SELECT acl.grantee::regrole::text AS login
          FROM pg_proc p, aclexplode(p.proacl) AS acl
         WHERE p.pronamespace = current_schema()::regnamespace
           AND p.proname = 'ownership_map_items'
           AND acl.privilege_type = 'EXECUTE'
           AND acl.grantee NOT IN (0, p.proowner)
    LOOP
        kept := kept || format('GRANT EXECUTE ON FUNCTION ownership_map_items, ownership_map_seats TO %s',
                               granted.login);
    END LOOP;
    DROP FUNCTION ownership_map_items(bigint, integer, text[], text[], text, text, integer,
                                      integer);
    EXECUTE
        'CREATE FUNCTION ownership_map_items(after bigint, after_generation integer,
                                             stores text[], datasets text[],
                                             item text, account text,
                                             most integer, read_most integer)
         RETURNS TABLE (store text, item text, writer_group integer, state text,
                        target_group integer, generation integer, epoch bigint,
                        changed_at bigint, items bigint, together bigint,
                        writer_groups integer)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    WITH asked AS (
        SELECT CASE WHEN $2 IS DISTINCT FROM p.generation OR $1 > p.sequence THEN 0
                    ELSE $1 END AS after,
               p.sequence AS newest
          FROM ownership_map_position() p
    ), raised AS (
        SELECT max(c.sequence) AS at FROM ownership_change c WHERE c.what = 'generation'
    ), seats AS MATERIALIZED (
        SELECT s.store, s.writer_group, s.epoch,
               (SELECT max(c.sequence) FROM ownership_change c
                 WHERE c.what = 'seat:' || s.store || '/' || s.writer_group) AS at
          FROM ownership_seat s
         WHERE s.store = ANY ($3)
    ), shapes AS MATERIALIZED (
        -- Each change of a store's count: the count before it, none at its
        -- first, and after it (`<count>@<shape number>`, 0039).
        SELECT asked.store, c.sequence AS at,
               split_part(c.was, '@', 1)::integer AS was,
               split_part(c.became, '@', 1)::integer AS became
          FROM unnest($3) AS asked(store)
          JOIN ownership_change c ON c.what = 'shape:' || asked.store
    ), entries AS MATERIALIZED (
        SELECT i.store, i.item, i.writer_group, i.state, i.target_group, g.generation,
               greatest(i.epoch, coalesce(s.epoch, 0)) AS epoch,
               greatest(1, r.at, s.at,
                        (SELECT max(c.sequence) FROM ownership_change c
                          WHERE c.what = 'assignment:' || i.store || '/' || i.item),
                        (SELECT max(d.at) FROM shapes d
                          WHERE d.store = i.store
                            AND (d.was <= i.writer_group OR d.became <= i.writer_group)),
                        CASE WHEN i.writer_group >= h.writer_groups
                             THEN (SELECT max(x.at) FROM seats x WHERE x.store = i.store) END
                       ) AS changed_at,
               h.writer_groups
          FROM ownership_assignment i
         CROSS JOIN ownership_generation g
         CROSS JOIN raised r
          LEFT JOIN ownership_shape h ON h.store = i.store
          -- Past the count, no seat: the one the row names is not its
          -- writer's.
          LEFT JOIN seats s ON s.store = i.store AND s.writer_group = i.writer_group
                           AND i.writer_group < coalesce(h.writer_groups, 2147483647)
         WHERE (SELECT q.after < q.newest FROM asked q)
           AND i.store = ANY ($3)
           AND ($4 IS NULL OR i.store <> 'lake'
                OR regexp_replace(i.item, '/[0-9a-f]{4}-[0-9a-f]{4}$', '') = ANY ($4))
           AND ($5 IS NULL OR i.item = $5)
           AND ($6 IS NULL OR (i.store = 'bor'
                AND i.item = (SELECT a.partition FROM ownership_account a
                               WHERE a.account_id = $6)))
    ), ranked AS (
        SELECT e.*, count(*) OVER () AS items,
               count(*) OVER (PARTITION BY e.changed_at) AS together,
               count(*) OVER (ORDER BY e.changed_at) AS through,
               min(e.changed_at) OVER () AS first_at
          FROM entries e
         WHERE e.changed_at > (SELECT q.after FROM asked q)
    )
    SELECT k.store, k.item, k.writer_group, k.state, k.target_group, k.generation, k.epoch,
           k.changed_at, k.items, k.together, k.writer_groups
      FROM ranked k
     WHERE k.through <= $7 OR k.changed_at = k.first_at
     ORDER BY k.changed_at, k.store, k.item
     LIMIT greatest($7::bigint, $8::bigint)
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_map_seats(stores text[])
         RETURNS TABLE (store text, writer_group integer, epoch bigint)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT s.store, s.writer_group, s.epoch
      FROM ownership_seat s
     WHERE s.store = ANY ($1)
     ORDER BY s.store, s.writer_group
$body$);
    REVOKE ALL ON FUNCTION ownership_map_items(bigint, integer, text[], text[], text, text,
                                               integer, integer) FROM PUBLIC;
    REVOKE ALL ON FUNCTION ownership_map_seats(text[]) FROM PUBLIC;
    FOREACH grants IN ARRAY kept LOOP
        EXECUTE grants;
    END LOOP;
END
$do$;
