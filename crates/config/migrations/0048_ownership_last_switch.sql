-- An item's last switch, read by the item (M2 4.2 step 5, 6.2; DL
-- 2026-12-25, "CTO batch 1225c", A4).
--
-- What it adds:
-- - `ownership_item_last_switch(store, item)` (candidate): what the change
--   row of the item's last switch says, `was` and `became`. Before a move's
--   copy is opened, its store asks the database the record names and the one
--   that move came from, which only this row says. No row where the feed
--   holds no switch of the item: one seeded, placed first, or a split's
--   child. One row at most, by 0041's `ownership_change_by_what`: what it
--   passes over is the item's own changes since that switch, never the
--   feed's.
--
-- Any seat holder's login can read any store's item's last switch by it,
-- which is placement only.
--
-- Same rules as 0046's and 0047's: SECURITY DEFINER, search path pinned to
-- this schema with pg_temp last, REVOKE FROM PUBLIC; each serving migrate's
-- narrowing grants EXECUTE to the seat holders' logins, which hold no right
-- on the feed's table.

DO $do$
BEGIN
    EXECUTE
        'CREATE FUNCTION ownership_item_last_switch(store text, item text)
         RETURNS TABLE (was text, became text)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT c.was, c.became
      FROM ownership_change c
     WHERE c.what = 'assignment:' || $1 || '/' || $2 AND c.cause = 'PartitionMoved'
     ORDER BY c.sequence DESC
     LIMIT 1
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_item_last_switch(text, text) FROM PUBLIC;
