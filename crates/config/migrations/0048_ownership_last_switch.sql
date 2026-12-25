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
-- - `ownership_account_last_change(account_id)` (candidate): the sequence
--   and the cause of an account's newest change row; no row where the feed
--   holds none. An account's row holds no token, so this is what tells the
--   row as it was read from the same row moved away and back: every write of
--   it writes one change row, under the row's lock (M2 4.5; DL 2026-12-25,
--   "CTO batch 1225v", 1).
-- - `ownership_move_account` with `newest_change`: 0043's move, and refused
--   where the account's newest change is not the one its caller read before
--   it read the account's journal, compared under the row's lock.
-- - 0043's form, which names no change, refuses by name: no release calls
--   it, and it would move an account's row for a close opened already.
--
-- Any seat holder's login can read any store's item's last switch, and any
-- account's last change, by them, which is placement only.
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

    EXECUTE
        'CREATE FUNCTION ownership_account_last_change(account_id text)
         RETURNS TABLE (sequence bigint, cause text)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT c.sequence, c.cause
      FROM ownership_change c
     WHERE c.what = 'account:' || $1
     ORDER BY c.sequence DESC
     LIMIT 1
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_move_account(account_id text, from_partition text,
                                                to_partition text, holder text,
                                                holder_generation integer, holder_epoch bigint,
                                                newest_change bigint)
         RETURNS text
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held_generation integer;
    held_group      integer;
    held_in         text;
    seat_by         text;
    seat_at         bigint;
    sequence        bigint;
    moved           text;
    newest          bigint;
BEGIN
    IF session_user::text IN ('meridian_lake', 'meridian_instrument', 'meridian_street',
                              'meridian_conductor') THEN
        RAISE EXCEPTION 'account move refused: only the book''s login moves account rows, not %',
            session_user;
    END IF;
    IF account_id IS NULL OR account_id = '' THEN
        RAISE EXCEPTION 'account move refused: a move names its account';
    END IF;
    IF from_partition IS NULL OR from_partition = '' OR to_partition IS NULL
       OR to_partition = '' OR from_partition = to_partition THEN
        RAISE EXCEPTION 'account move refused: account %''s move names the partition it leaves and another it goes to, not % and %',
            account_id, coalesce(from_partition, 'none'), coalesce(to_partition, 'none');
    END IF;

    SELECT g.generation INTO STRICT held_generation FROM ownership_generation g FOR SHARE;
    SELECT a.writer_group INTO held_group
      FROM ownership_assignment a WHERE a.store = 'bor' AND a.item = from_partition FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no book partition % to move account % from. Nothing is written',
            from_partition, account_id;
    END IF;
    PERFORM 1 FROM ownership_assignment a WHERE a.store = 'bor' AND a.item = to_partition FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no book partition % to move account % to. Nothing is written',
            to_partition, account_id;
    END IF;
    SELECT o.partition INTO held_in FROM ownership_account o WHERE o.account_id = account_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'account move refused: the record holds no row of account %: an account is placed before it moves. Nothing is written',
            account_id;
    END IF;
    SELECT s.holder, s.epoch INTO seat_by, seat_at
      FROM ownership_seat s WHERE s.store = 'bor' AND s.writer_group = held_group FOR SHARE;

    -- Every write of the account's row writes its change row under the row's
    -- lock, held here: the newest is as this move read it, or the account was
    -- moved since, there and back even, and the move is of a close made before.
    -- One never changed is none, and equal to none.
    SELECT max(c.sequence) INTO newest
      FROM ownership_change c WHERE c.what = 'account:' || account_id;
    IF newest IS DISTINCT FROM newest_change THEN
        RAISE EXCEPTION 'account move refused: account %''s newest change is % now, not % as this move read it: another changed it since, and it is in partition % now. Nothing is written. Next: read its newest change (ownership_account_last_change), then its journal, and decide again',
            account_id, coalesce(newest::text, 'none'), coalesce(newest_change::text, 'none'), held_in;
    END IF;

    -- The feed's head held before the row, so the feed is in commit order
    -- (0039); a refusal below rolls it back.
    UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
     RETURNING h.last_sequence INTO STRICT sequence;
    -- The compare-and-set: the row as the source's writer read it, and
    -- that writer's seat as it holds it, in one statement.
    UPDATE ownership_account o SET partition = to_partition
      FROM ownership_seat s
     WHERE o.account_id = account_id AND o.partition = from_partition
       AND s.store = 'bor' AND s.writer_group = held_group
       AND s.holder = holder AND s.epoch = holder_epoch AND held_generation = holder_generation
    RETURNING o.partition INTO moved;
    IF NOT FOUND THEN
        IF seat_by IS DISTINCT FROM holder OR seat_at IS DISTINCT FROM holder_epoch
           OR held_generation IS DISTINCT FROM holder_generation THEN
            RAISE EXCEPTION 'account move refused: partition %''s writer group % seat is %@% under generation % now, not %@% under generation % as this move holds it: only its holder moves an account out of %. Nothing is written. Next: read the seat again (ownership_seat_now); a member that does not hold it moves nothing',
                from_partition, held_group, coalesce(seat_by, 'none'),
                coalesce(seat_at::text, 'none'), held_generation, coalesce(holder, 'none'),
                coalesce(holder_epoch::text, 'none'), coalesce(holder_generation::text, 'none'),
                from_partition;
        END IF;
        RAISE EXCEPTION 'account move refused: account % is in partition % now, not % as this move read it: another changed it. Nothing is written. Next: read the account again (ownership_account_now) and decide again',
            account_id, held_in, from_partition;
    END IF;

    INSERT INTO ownership_change (sequence, at, what, was, became, who, cause)
    VALUES (sequence, clock_timestamp(), 'account:' || account_id, from_partition, moved,
            session_user, 'AccountMoved');
    RETURN moved;
END
$body$);

    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_move_account(account_id text, from_partition text,
                                                           to_partition text, holder text,
                                                           holder_generation integer,
                                                           holder_epoch bigint)
         RETURNS text
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
BEGIN
    RAISE EXCEPTION 'account move refused: this form names no change of account %, so a move asked for late is not told from this one. Nothing is written. Next: read the account''s newest change (ownership_account_last_change) before its journal, and name it last (newest_change)',
        coalesce($1, 'none');
END
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_item_last_switch(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_account_last_change(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_move_account(text, text, text, text, integer, bigint, bigint)
    FROM PUBLIC;
