-- v32 item 1's stage, part 3a (M2 2.3, 2.4, 2.5, 4.1 steps 1-2): the
-- seed's fixes ruled from part 2 (DL 2026-12-14, "RULING (A) on
-- v32-b1-rows-part2's questions", items 3, 4 and 6), and a take that
-- answers its group's items. A data migration's functions: a read-only
-- review precedes the stage's first CI (M2 2.5). A new numbered migration
-- of the configuration store, which Q70 (PO 2026-12-12) put in the
-- per-store rollback interim until v33 item 2.
--
-- What it adds:
-- - `ownership_seed_seat` made again: every row it writes -- the store's
--   shape and the seat's epoch -- marked backfilled (M2 2.4), as 0041's
--   seeds mark theirs. Its valid time is a gap: a seat's seed is told no
--   takeover's time. Rows written before this stay as written (the feed is
--   append-only). And it raises the epoch only of a seat that names no
--   holder: a seat that names one keeps the epoch its holder's take minted
--   (M2 3.2; DL 2026-12-22, "the seat seed and a held seat"), where 0039's
--   raised it under the holder. The sequence is still moved past the epoch
--   given on every run, which is what keeps a take from minting at or
--   below a head (M2 2.5).
-- - `ownership_seed_shard(instance, shard, epoch, valid_from_ns)`: a shard
--   fence a store's database keeps (`book_shard_fence`, `lake_shard_fence`)
--   seeded in the record's `shard` row (M2 2.4, 2.5 "the per-group epoch
--   tables and shard fences included"): the row's epoch raised to the
--   greater, its holder kept, one backfilled change row where it raised,
--   and the record's sequence moved past it, so a take through the record
--   never mints at or below a fence a store keeps. Re-runnable. Called by
--   the book's and the lake's migrate; a shard is fenced in both stores,
--   and the record keeps the greater. An epoch at the ceiling (M2 3.1) is
--   refused by name.
-- - `ownership_list_items(store, writer_group)`: the store's items, of the
--   writer group named, every group's where none is, each with its group,
--   database, state, the move's target, and its token `(generation,
--   greatest(item epoch, its group's seat epoch))`; with the feed's
--   watermark and the named group's seat epoch, all in one statement, so
--   one snapshot (M2 2.3: the record's answer is the only source of a
--   token; "the feed": list at a watermark, then follow the changes after
--   it). A taker calls it in its take's own transaction, after the take,
--   so its group's items come back with its own seat's epoch (4.1 step 1);
--   a taker whose take's answer was lost reads it back and holds the items
--   only where the seat's epoch read with them is its own. One row with no
--   item where the store has none, carrying the watermark.
-- - `ownership_changes_after(after, most)`: the feed's changes after
--   sequence `after`, in order, at most `most` (and 1000): what a reader
--   follows after it lists at a watermark (M2 2.3). Sequences are taken
--   under the feed's one head row, held to the commit, so they become
--   visible in order and a follower misses none.
-- - An index of the feed's generation rows by their value, partial on
--   `what = 'generation'`: a raise's row is found by the generation it
--   made, never by paging 100k seeded accounts' rows.
--
-- Same rules as 0039's and 0041's: SECURITY DEFINER, search path pinned to
-- this schema with pg_temp last, REVOKE FROM PUBLIC; a function that sets
-- or mints the sequence holds the generation's row first (0036's rule).

CREATE INDEX ownership_change_generation ON ownership_change (became)
    WHERE what = 'generation';

DO $do$
BEGIN
    EXECUTE
        'CREATE OR REPLACE FUNCTION ownership_seed_seat(store text, writer_groups integer, writer_group integer,
                                        epoch bigint)
         RETURNS bigint
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    counted  integer;
    numbered bigint;
    held_by  text;
    held_at  bigint;
    raised      bigint;
    minted_last bigint;
    called      boolean;
    sequence    bigint;
BEGIN
    IF store IS NULL OR store = '' THEN
        RAISE EXCEPTION 'seat seed refused: a seed names its store';
    END IF;
    IF session_user::text IN ('meridian_lake', 'meridian_bor', 'meridian_instrument',
                              'meridian_street', 'meridian_conductor')
       AND session_user::text <> 'meridian_' || store THEN
        RAISE EXCEPTION 'seat seed refused: % seeds % seats only, not %''s',
            session_user, substr(session_user::text, 10), store;
    END IF;
    IF writer_groups IS NULL OR writer_groups < 1 THEN
        RAISE EXCEPTION 'seat seed refused: % runs at % writer groups; a store has one at least',
            store, coalesce(writer_groups::text, 'no count of');
    END IF;
    IF writer_group IS NULL OR writer_group < 0 OR writer_group >= writer_groups THEN
        RAISE EXCEPTION 'seat seed refused: % has no writer group % at % writer groups',
            store, coalesce(writer_group::text, 'none'), writer_groups;
    END IF;
    IF epoch IS NULL OR epoch < -1 THEN
        RAISE EXCEPTION 'seat seed refused: %''s writer group % has no epoch to seed from (read %)',
            store, writer_group, coalesce(epoch::text, 'none');
    END IF;
    -- M2 3.1: never at the ceiling, so the sequence is never left with no
    -- next value (a take at the ceiling would fail in every store).
    IF epoch >= 9223372036854775807 THEN
        RAISE EXCEPTION 'seat seed refused: %''s writer group % would put the record''s epoch at %, at the ceiling 9223372036854775807; an epoch never wraps',
            store, writer_group, epoch;
    END IF;

    -- The generation's row held first, as a raise holds it and before the
    -- shape and the seat as a take does: no take, of any store, mints
    -- between the sequence's read and its setval below, and no other seed
    -- sets it between them, so neither moves it back.
    PERFORM 1 FROM ownership_generation g FOR UPDATE;

    -- The count, numbered again where it changed.
    SELECT s.writer_groups, s.shape_number INTO counted, numbered
      FROM ownership_shape s WHERE s.store = store FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO ownership_shape (store, writer_groups, shape_number)
        VALUES (store, writer_groups, 1);
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, NULL,
                writer_groups || '@1', session_user, 'seed', true);
    ELSIF counted <> writer_groups THEN
        UPDATE ownership_shape s SET writer_groups = writer_groups, shape_number = numbered + 1
         WHERE s.store = store;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'shape:' || store, counted || '@' || numbered,
                writer_groups || '@' || (numbered + 1), session_user, 'seed', true);
    END IF;

    -- The seat: its holder kept; its epoch the greater where it names no
    -- holder, and kept where it names one.
    INSERT INTO ownership_seat (store, writer_group) VALUES (store, writer_group)
        ON CONFLICT DO NOTHING;
    SELECT s.holder, s.epoch INTO STRICT held_by, held_at
      FROM ownership_seat s WHERE s.store = store AND s.writer_group = writer_group FOR UPDATE;
    -- -1: a pointer head in this database and no open head here. Not
    -- refused here -- its open head can be in another of the store's
    -- databases, seeded by a later container -- and nothing raised: the
    -- seat is kept, at 0 where nothing seeded or took it, for
    -- ownership_check_seed to decide across databases (M2 2.5).
    IF epoch = -1 THEN
        RETURN held_at;
    END IF;
    -- Raised only where the seat names no holder. A held seat keeps its
    -- epoch: its holder's take minted it (M2 3.2), and a migrate runs
    -- beside the members on every upgrade. The epoch given can be above a
    -- held seat's -- an item moved into the group stands at its switch's
    -- token (0043) -- and a seat raised under its holder is one its holder
    -- no longer finds its own: it learns no moved-in item's token and every
    -- compare-and-set it makes is refused (PR CI 51223450425, ha part 2,
    -- rebalance; DL 2026-12-22). Nothing is minted at or below the epoch
    -- given either way: the sequence below is moved past it on every run.
    raised := held_at;
    IF held_by IS NULL THEN
        raised := greatest(held_at, epoch);
    END IF;
    IF raised > held_at THEN
        UPDATE ownership_seat s SET epoch = raised
         WHERE s.store = store AND s.writer_group = writer_group;
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause, backfilled)
        VALUES (sequence, clock_timestamp(), 'seat:' || store || '/' || writer_group,
                coalesce(held_by, 'none') || '@' || held_at,
                coalesce(held_by, 'none') || '@' || raised, session_user, 'seed', true);
    END IF;

    -- The sequence past the epoch given: the next minted is above it.
    -- Never moved back. Where it was called, its value is set again even
    -- where the epoch given is below it, so the value is in the WAL: the
    -- value read here can be ahead of the one a standby holds (a server
    -- that replayed the sequence reads what was logged, up to 32 past the
    -- last minted; a former primary following again keeps its own, lower),
    -- and that standby, promoted, would mint at or below this head (PR CI
    -- 49152927795). Numbers passed over stay unminted: gaps are allowed
    -- (M2 2.3).
    SELECT e.last_value, e.is_called INTO STRICT minted_last, called FROM ownership_epoch e;
    IF called THEN
        PERFORM setval('ownership_epoch', greatest(epoch, minted_last), true);
    ELSIF epoch >= minted_last THEN
        PERFORM setval('ownership_epoch', epoch, true);
    END IF;

    RETURN raised;
END
$body$);

    EXECUTE
        'CREATE FUNCTION ownership_seed_shard(instance text, shard integer, epoch bigint,
                                              valid_from_ns bigint)
         RETURNS bigint
         LANGUAGE plpgsql
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
#variable_conflict use_variable
DECLARE
    held_by     text;
    held_at     bigint;
    made        boolean := false;
    minted_last bigint;
    called      boolean;
    sequence    bigint;
BEGIN
    IF session_user::text IN ('meridian_instrument', 'meridian_street', 'meridian_conductor') THEN
        RAISE EXCEPTION 'shard seed refused: only the book''s and the lake''s logins seed shard fences, not %',
            session_user;
    END IF;
    IF instance IS NULL OR instance = '' THEN
        RAISE EXCEPTION 'shard seed refused: a shard fence''s seed names its instance';
    END IF;
    IF shard IS NULL OR shard < 0 THEN
        RAISE EXCEPTION 'shard seed refused: %''s shard fence names no shard (read %)',
            instance, coalesce(shard::text, 'none');
    END IF;
    IF epoch IS NULL OR epoch < 0 THEN
        RAISE EXCEPTION 'shard seed refused: shard % of % has no epoch to seed from (read %)',
            shard, instance, coalesce(epoch::text, 'none');
    END IF;
    -- M2 3.1: never at the ceiling (0039's reason).
    IF epoch >= 9223372036854775807 THEN
        RAISE EXCEPTION 'shard seed refused: shard % of % would put the record''s epoch at %, at the ceiling 9223372036854775807; an epoch never wraps',
            shard, instance, epoch;
    END IF;

    -- The generation's row first (0036's rule): no mint falls between the
    -- sequence's read and its setval below.
    PERFORM 1 FROM ownership_generation g FOR UPDATE;

    SELECT s.holder, s.epoch INTO held_by, held_at
      FROM ownership_shard s WHERE s.instance = instance AND s.shard = shard FOR UPDATE;
    IF NOT FOUND THEN
        INSERT INTO ownership_shard (instance, shard, epoch) VALUES (instance, shard, epoch);
        made := true;
    ELSIF epoch > held_at THEN
        UPDATE ownership_shard s SET epoch = epoch
         WHERE s.instance = instance AND s.shard = shard;
    END IF;
    IF made OR epoch > held_at THEN
        UPDATE ownership_change_head h SET last_sequence = h.last_sequence + 1
         RETURNING h.last_sequence INTO STRICT sequence;
        INSERT INTO ownership_change (sequence, at, what, was, became, who, cause,
                                      backfilled, valid_from_ns)
        VALUES (sequence, clock_timestamp(), 'shard:' || instance || '/' || shard,
                CASE WHEN made THEN NULL ELSE coalesce(held_by, 'none') || '@' || held_at END,
                coalesce(held_by, 'none') || '@' || epoch, session_user, 'seed', true,
                valid_from_ns);
        held_at := epoch;
    END IF;

    -- The sequence past the fence, its value set again where it was
    -- called, so it is in the WAL (0039's reasons, PR CI 49152927795).
    SELECT e.last_value, e.is_called INTO STRICT minted_last, called FROM ownership_epoch e;
    IF called THEN
        PERFORM setval('ownership_epoch', greatest(epoch, minted_last), true);
    ELSIF epoch >= minted_last THEN
        PERFORM setval('ownership_epoch', greatest(epoch, 1), true);
    END IF;

    RETURN held_at;
END
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_list_items(store text, writer_group integer)
         RETURNS TABLE (watermark bigint, seat_epoch bigint, item text, writer_group integer,
                        database integer, state text, target_group integer,
                        target_database integer, generation integer, epoch bigint)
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
           greatest(a.epoch, coalesce(a.seat_epoch, 0))
      FROM ownership_change_head h
     CROSS JOIN ownership_generation g
      LEFT JOIN (SELECT i.*, s.epoch AS seat_epoch
                   FROM ownership_assignment i
                   LEFT JOIN ownership_seat s
                     ON s.store = i.store AND s.writer_group = i.writer_group) a
        ON a.store = $1 AND ($2 IS NULL OR a.writer_group = $2)
     ORDER BY a.item
$body$);
    EXECUTE
        'CREATE FUNCTION ownership_changes_after(after bigint, most integer)
         RETURNS TABLE (sequence bigint, what text, was text, became text, cause text)
         LANGUAGE sql
         STABLE
         SECURITY DEFINER
         SET search_path = ' || quote_ident(current_schema()) || ', pg_temp
         AS ' || quote_literal($body$
    SELECT c.sequence, c.what, c.was, c.became, c.cause
      FROM ownership_change c
     WHERE c.sequence > $1
     ORDER BY c.sequence
     LIMIT least(greatest($2, 0), 1000)
$body$);
END
$do$;

REVOKE ALL ON FUNCTION ownership_seed_seat(text, integer, integer, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_seed_shard(text, integer, bigint, bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_list_items(text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION ownership_changes_after(bigint, integer) FROM PUBLIC;
