-- An item's own epoch, beside its token (M2 2.2, 2.3, 4.2 step 5; DL
-- 2026-12-23, "PR 1a-moves, the hold on an `open` row", condition 4).
--
-- What it adds:
-- - `item_epoch` (candidate), the last column of `ownership_item_now` and
--   `ownership_list_items`, each as 0045's otherwise: the epoch of the
--   item's own row, which its last switch minted. The `epoch` beside it is
--   the token's, the greater of this one and its group's seat's, and rises
--   with every take of that seat, so a head opened by a switch the record
--   lost can stand below it and still above the item's own. Null where the
--   record holds no row for the item. An older binary's read by name is
--   unchanged.
--
-- An answer's columns can't be added in place, so the two are dropped and
-- made again, in this one transaction, and each login that could call one
-- still can, as in 0045.

DO $do$
DECLARE
    granted record;
    kept    text[] := '{}';
    grants  text;
BEGIN
    FOR granted IN
        SELECT p.proname, acl.grantee::regrole::text AS login
          FROM pg_proc p, aclexplode(p.proacl) AS acl
         WHERE p.pronamespace = current_schema()::regnamespace
           AND p.proname IN ('ownership_item_now', 'ownership_list_items')
           AND acl.privilege_type = 'EXECUTE'
           AND acl.grantee NOT IN (0, p.proowner)
    LOOP
        kept := kept || format('GRANT EXECUTE ON FUNCTION %I TO %s', granted.proname,
                               granted.login);
    END LOOP;
    DROP FUNCTION ownership_item_now(text, text);
    DROP FUNCTION ownership_list_items(text, integer);
    EXECUTE
        'CREATE FUNCTION ownership_item_now(store text, item text,
                                            OUT writer_group integer, OUT database integer,
                                            OUT state text, OUT target_group integer,
                                            OUT target_database integer,
                                            OUT generation integer, OUT epoch bigint,
                                            OUT closed_sequence bigint,
                                            OUT item_epoch bigint)
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    seat_at bigint;
BEGIN
    -- The generation, the item and its group's seat, each FOR SHARE in a
    -- raise's and a take's order: a raise, a take or a move in flight is
    -- waited for, and what it committed is what the token is made of.
    SELECT g.generation INTO STRICT generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group, a.database, a.state, a.target_group, a.target_database, a.epoch,
           a.closed_sequence
      INTO writer_group, database, state, target_group, target_database, item_epoch,
           closed_sequence
      FROM ownership_assignment a WHERE a.store = store AND a.item = item FOR SHARE;
    IF NOT FOUND THEN
        epoch := 0;
        RETURN;
    END IF;
    SELECT s.epoch INTO seat_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR SHARE;
    epoch := greatest(item_epoch, coalesce(seat_at, 0));
END
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_list_items(store text, writer_group integer)
         RETURNS TABLE (watermark bigint, seat_epoch bigint, item text, writer_group integer,
                        database integer, state text, target_group integer,
                        target_database integer, generation integer, epoch bigint,
                        closed_sequence bigint, item_epoch bigint)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT h.last_sequence,
           (SELECT s.epoch FROM ownership_seat s
             WHERE s.store = $1 AND s.writer_group = $2),
           a.item, a.writer_group, a.database, a.state, a.target_group, a.target_database,
           g.generation,
           greatest(a.epoch, coalesce(a.seat_epoch, 0)),
           a.closed_sequence, a.epoch
      FROM ownership_change_head h
     CROSS JOIN ownership_generation g
      LEFT JOIN (SELECT i.*, s.epoch AS seat_epoch
                   FROM ownership_assignment i
                   LEFT JOIN ownership_seat s
                     ON s.store = i.store AND s.writer_group = i.writer_group) a
        ON a.store = $1 AND ($2 IS NULL OR a.writer_group = $2)
     ORDER BY a.item
$body$);
    FOREACH grants IN ARRAY kept LOOP
        EXECUTE grants;
    END LOOP;
END
$do$;

REVOKE ALL ON FUNCTION ownership_item_now(text, text)
    FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_list_items(text, integer)
    FROM PUBLIC;
