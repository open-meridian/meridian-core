-- The owner map's read (M5 5.1, 4.3; M2 2.3; v32 item 3, B2 part 3): what the
-- conductor answers an asker with no login to this database, from the record
-- as it stands. Two functions and a notification; no table and no column.
--
-- - `ownership_map_shapes(stores)`: each store named, its shape number, none
--   where the record holds no shape for it or its seed has not passed (M2
--   2.5): a store whose items are not all here yet has no map to answer.
--   With the feed's watermark and the record's generation, the position an
--   answer is complete to.
-- - `ownership_map_items(after, after_generation, stores, datasets, item,
--   account, most, read_most)`: the items of the stores named that changed
--   after the sequence `after`, each with its owner, its state, the move's
--   target, its token `(generation, greatest(item epoch, its group's seat
--   epoch))` (M2 2.3: computed here, never in a store), and `changed_at`,
--   the sequence of the last change that touched it: its own row's, its
--   group's seat's, or the generation's. In that order, `most` of them, with
--   how many there are and how many its change touched together.
--
--   A page is cut only between two sequences, since an asker reads on after
--   the last one it was answered: items one change touched together (a take
--   moves a whole group's tokens, a raise every item's) are answered
--   together, whatever `most` says. `read_most` bounds what is read of them:
--   the caller, which answers in bytes, gives more than its bytes can hold.
--
--   Asked after the feed's newest change, it reads that one row alone: an
--   asker that reads on a timer costs the record next to nothing while
--   nothing changes. Asked after a sequence the feed has not reached, or
--   one answered in another generation, it answers from the first: the
--   asker was answered by a record that has since gone back (a restore, a
--   failover that lost its last changes), and its position says nothing of
--   this one. The sequence alone does not show it once the record has
--   caught up: the raise takes the number of the first change lost. The
--   generation always does, since no record is read again before its raise.
--   `after_generation` null is an asker that cannot say it.
--
--   `datasets` narrows the lake's items to those of the datasets named; none
--   given is every one. `item` and `account` each look one entry up alone.
--   An account's is the entry of its partition, the book's; nothing here
--   lists an account or answers its row (M5 5.1).
--   Its two lists are materialised, so each item's and each seat's newest
--   change is looked up once, not once for each place that names it.
-- - A notification on `ownership_changes` when a change commits that a map
--   entry can show, as each store's own change log has: not an account's
--   placement, which happens per account, nor a shard's.
--
-- A read calls both in one repeatable-read transaction, so the entries, the
-- shapes and the watermark are of one snapshot, and asks 0044's
-- `ownership_identity_answered()` in it: a control database whose timeline
-- the generation was not raised for may lack its last mints (M2 6.4), so its
-- tokens are answered to nobody.
--
-- Same rules as 0039's and 0041's: SECURITY DEFINER, search path pinned to
-- this schema with pg_temp last, REVOKE FROM PUBLIC. A configuration
-- migration, inside the rollback interim Q70 rules: additive, and nothing an
-- older release reads.

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_map_shapes(stores text[])
         RETURNS TABLE (store text, shape_number bigint, watermark bigint,
                        generation integer)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT asked.store,
           CASE WHEN s.seed_passed IS NOT NULL THEN s.shape_number END,
           h.last_sequence, g.generation
      FROM ownership_change_head h
     CROSS JOIN ownership_generation g
     CROSS JOIN unnest($1) AS asked(store)
      LEFT JOIN ownership_shape s ON s.store = asked.store
     ORDER BY asked.store
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_map_items(after bigint, after_generation integer,
                                             stores text[], datasets text[],
                                             item text, account text,
                                             most integer, read_most integer)
         RETURNS TABLE (store text, item text, writer_group integer, state text,
                        target_group integer, generation integer, epoch bigint,
                        changed_at bigint, items bigint, together bigint)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    WITH asked AS (
        SELECT CASE WHEN $1 > h.last_sequence OR $2 <> g.generation THEN 0
                    ELSE $1 END AS after,
               h.last_sequence AS newest
          FROM ownership_change_head h
         CROSS JOIN ownership_generation g
    ), raised AS (
        SELECT max(c.sequence) AS at FROM ownership_change c WHERE c.what = 'generation'
    ), seats AS MATERIALIZED (
        SELECT s.store, s.writer_group, s.epoch,
               (SELECT max(c.sequence) FROM ownership_change c
                 WHERE c.what = 'seat:' || s.store || '/' || s.writer_group) AS at
          FROM ownership_seat s
         WHERE s.store = ANY ($3)
    ), entries AS MATERIALIZED (
        SELECT i.store, i.item, i.writer_group, i.state, i.target_group, g.generation,
               greatest(i.epoch, coalesce(s.epoch, 0)) AS epoch,
               greatest(1, r.at, s.at,
                        (SELECT max(c.sequence) FROM ownership_change c
                          WHERE c.what = 'assignment:' || i.store || '/' || i.item)
                       ) AS changed_at
          FROM ownership_assignment i
         CROSS JOIN ownership_generation g
         CROSS JOIN raised r
          LEFT JOIN seats s ON s.store = i.store AND s.writer_group = i.writer_group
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
           k.changed_at, k.items, k.together
      FROM ranked k
     WHERE k.through <= $7 OR k.changed_at = k.first_at
     ORDER BY k.changed_at, k.store, k.item
     LIMIT greatest($7::bigint, $8::bigint)
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_change_told()
         RETURNS trigger
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
BEGIN
    PERFORM pg_notify('ownership_changes', '');
    RETURN NULL;
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_map_shapes(text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_map_items(bigint, integer, text[], text[], text, text, integer,
                                           integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_change_told() FROM PUBLIC;

CREATE TRIGGER ownership_change_told AFTER INSERT ON ownership_change
    FOR EACH ROW
    WHEN (NEW.what NOT LIKE 'account:%' AND NEW.what NOT LIKE 'shard:%')
    EXECUTE FUNCTION ownership_change_told();
