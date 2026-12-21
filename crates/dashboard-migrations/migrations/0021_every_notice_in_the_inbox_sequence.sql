-- Every notice a person is told of numbered in the person's inbox sequence
-- (the dashboard event stream spec, ruling 3; open decision 3; section 7,
-- condition 14).
--
-- Until now only a ticket's notices took a number (migration 15). A
-- prepared change's, a service account's, a latency or backlog episode's,
-- a component's or a plugin's health and a dataset's gap were shown but
-- were never read by a place, so a reader's place never returned one as
-- new. Now every notice takes the next number of its person's sequence:
-- as it is inserted by this release, by migration 15's trigger, widened.
--
-- A notice already kept takes no number: every copy of the dashboard files
-- the same keyed notice (a latency episode's, a gap's, a component's
-- health), which the table keeps once, and its second insert does nothing.
-- The trigger takes the person's head first, then looks, so the copy that
-- waited for the head sees the notice the other committed, and no number is
-- left unused by two copies of this release.
--
-- One case leaves a number unused, and is not closed here: the release
-- before inserts a keyed notice of another kind, which takes no head, and
-- has not committed when a copy of this release inserts the same one. This
-- copy takes the head, does not see the other's row, takes the next
-- number, then waits on that row and inserts nothing. Closing it would take
-- a lock of a kind this table does not use. The number is never reused: a
-- person's sequence can skip one there while an upgrade rolls, so a skipped
-- number is not a notice lost (the re-review of C1 part 3's fixes, N5).
--
-- The notices kept before this one with no number are numbered after each
-- person's last number, in their IDs' order. Nothing already numbered is
-- renumbered. A reader whose place was at the person's last number had
-- read everything, and the notices numbered here were shown to it before
-- as the latest: its place moves past them, so it reads none again. Any
-- other place stays where it was, and its next read returns them once,
-- after the tickets' notices it had not read. The backfill changes no
-- notice but its number and files none. The table and the places are held
-- from the start, so no notice is inserted unnumbered and no place is moved
-- while they are numbered.
--
-- While an upgrade rolls, a dashboard of the release before reads only a
-- ticket's notices, and moves a reader's place to the last it read, past
-- any notice of another kind numbered between. The places' trigger keeps
-- where such a move began passing them (`kinds_from`): the place stays
-- where the release before moved it, so neither release reads a ticket's
-- notice again, and this release reads the notices of other kinds the
-- place passed, from there, before those after it. This release says it
-- reads every kind (`meridian.inbox_every_kind`, set in the transaction),
-- and its moves are kept as they are.
--
-- The release before also files notices of other kinds, in no order of
-- people: they take no number and no person's head as they are inserted,
-- so its filings and this release's, which take heads in people's order,
-- never wait on each other in a cycle. Each is numbered by this release's
-- next read of that person's inbox, after the person's last number, in
-- the read's own transaction; this release's own filings, which say so as
-- its reads do, are numbered as they are inserted.
--
-- Written to be run again harmlessly, as every migration here is.

LOCK TABLE dashboard_notice IN SHARE ROW EXCLUSIVE MODE;
-- And the places, so a read by the release before does not move one while
-- the places at a person's last number are moved below (the re-review of
-- C1 part 3's fixes, N8). A read that holds one waits, or the migration's
-- transaction is ended and run again.
LOCK TABLE dashboard_inbox_cursor IN SHARE ROW EXCLUSIVE MODE;

-- This migration moves places as this release moves them.
SELECT set_config('meridian.inbox_every_kind', 'on', true);

ALTER TABLE dashboard_inbox_cursor ADD COLUMN IF NOT EXISTS kinds_from bigint;

CREATE INDEX IF NOT EXISTS dashboard_notice_unnumbered
    ON dashboard_notice (subject) WHERE inbox_seq IS NULL;

-- Whoever was told of a prepared change, read as it settles on a copy that
-- cannot tell who may make its act (the fourth review of C1 part 3, G3).
CREATE INDEX IF NOT EXISTS dashboard_notice_by_prepared_call
    ON dashboard_notice (prepared_call_id) WHERE prepared_call_id <> '';

CREATE OR REPLACE FUNCTION dashboard_notice_takes_its_number() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.inbox_seq IS NOT NULL THEN
        RETURN NEW;
    END IF;
    -- One of another kind than a ticket's filed by the release before:
    -- numbered by this release's next read of the person's inbox.
    IF NEW.ticket_id IS NULL
       AND current_setting('meridian.inbox_every_kind', true) IS DISTINCT FROM 'on' THEN
        RETURN NEW;
    END IF;
    -- The person's head, made where this is their first notice, then held
    -- until this transaction ends.
    INSERT INTO dashboard_inbox_head (subject, seq) VALUES (NEW.subject, 0)
    ON CONFLICT (subject) DO NOTHING;
    PERFORM 1 FROM dashboard_inbox_head WHERE subject = NEW.subject FOR UPDATE;
    IF EXISTS (SELECT 1 FROM dashboard_notice WHERE notice_id = NEW.notice_id) THEN
        RETURN NEW;
    END IF;
    UPDATE dashboard_inbox_head SET seq = seq + 1 WHERE subject = NEW.subject
    RETURNING seq INTO NEW.inbox_seq;
    RETURN NEW;
END
$$;

-- A place at the person's last number moves past the notices numbered
-- below, which it was shown before as the latest.
UPDATE dashboard_inbox_cursor c
   SET seq = c.seq + unnumbered.count
  FROM (SELECT subject, count(*) AS count FROM dashboard_notice
         WHERE inbox_seq IS NULL GROUP BY subject) unnumbered
 WHERE unnumbered.subject = c.subject
   AND c.seq = coalesce((SELECT h.seq FROM dashboard_inbox_head h WHERE h.subject = c.subject), 0);

WITH numbered AS (
    SELECT n.notice_id,
           coalesce(h.seq, 0)
             + row_number() OVER (PARTITION BY n.subject ORDER BY n.notice_id) AS seq
      FROM dashboard_notice n
      LEFT JOIN dashboard_inbox_head h ON h.subject = n.subject
     WHERE n.inbox_seq IS NULL
)
UPDATE dashboard_notice n SET inbox_seq = numbered.seq
  FROM numbered WHERE n.notice_id = numbered.notice_id;

INSERT INTO dashboard_inbox_head (subject, seq)
SELECT subject, max(inbox_seq) FROM dashboard_notice
 WHERE inbox_seq IS NOT NULL GROUP BY subject
ON CONFLICT (subject) DO UPDATE SET seq = greatest(dashboard_inbox_head.seq, excluded.seq);

CREATE OR REPLACE FUNCTION dashboard_inbox_cursor_keeps_its_number() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    had    bigint := 0;
    was    text := '';
    upto   bigint;
    passed bigint;
BEGIN
    -- This release's moves, as they are.
    IF current_setting('meridian.inbox_every_kind', true) IS NOT DISTINCT FROM 'on' THEN
        RETURN NEW;
    END IF;
    IF coalesce(NEW.notice_id, '') = '' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        had := OLD.seq;
        was := coalesce(OLD.notice_id, '');
    END IF;
    IF NEW.seq > had THEN
        -- Moved by number by the release before, which reads a ticket's
        -- notices only: kept where it moved, with where it began passing
        -- notices of another kind, for this release to read them from.
        SELECT min(n.inbox_seq) INTO passed FROM dashboard_notice n
         WHERE n.subject = NEW.subject AND n.ticket_id IS NULL
           AND n.inbox_seq > had AND n.inbox_seq <= NEW.seq;
        IF TG_OP = 'UPDATE' THEN
            NEW.kinds_from := least(OLD.kinds_from, passed);
        ELSE
            NEW.kinds_from := passed;
        END IF;
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF NEW.notice_id IS NOT DISTINCT FROM OLD.notice_id OR NEW.seq <> OLD.seq THEN
            RETURN NEW;
        END IF;
    ELSIF NEW.seq <> 0 THEN
        RETURN NEW;
    END IF;
    -- Moved by its notice ID alone (migration 15): the first notice after
    -- the number it had that was not delivered -- of another kind than a
    -- ticket's, or its ID at or below the old one, or past the new.
    SELECT min(n.inbox_seq) - 1 INTO upto FROM dashboard_notice n
     WHERE n.subject = NEW.subject AND n.inbox_seq > had
       AND (n.ticket_id IS NULL OR n.notice_id <= was OR n.notice_id > NEW.notice_id);
    IF upto IS NULL THEN
        SELECT max(n.inbox_seq) INTO upto FROM dashboard_notice n
         WHERE n.subject = NEW.subject AND n.inbox_seq IS NOT NULL;
    END IF;
    NEW.seq := greatest(had, coalesce(upto, 0));
    RETURN NEW;
END
$$;
