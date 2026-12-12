-- Every notice a person is told of numbered in the person's inbox sequence
-- (the dashboard event stream spec, ruling 3; open decision 3; section 7,
-- condition 14).
--
-- Until now only a ticket's notices took a number (migration 15). A
-- prepared change's, a service account's, a latency or backlog episode's,
-- a component's or a plugin's health and a dataset's gap were shown but
-- were never read by a place, so a reader's place never returned one as
-- new. Now every notice takes the next number of its person's sequence as
-- it is inserted, by migration 15's trigger, widened.
--
-- A notice already kept takes no number: every copy of the dashboard files
-- the same keyed notice (a latency episode's, a gap's, a component's
-- health), which the table keeps once, and its second insert does nothing.
-- The trigger takes the person's head first, then looks, so the copy that
-- waited for the head sees the notice the other committed, and no number is
-- left unused.
--
-- The notices kept before this one with no number are numbered after each
-- person's last number, in their IDs' order. Nothing already numbered is
-- renumbered and no place moves, so a reader skips nothing it had not read
-- and reads nothing again: the notices numbered here were never returned
-- by a place, and each reader's next read returns them once. The backfill
-- changes no notice but its number and files none. The table is held from
-- the start, so no notice is inserted unnumbered while they are numbered.
--
-- While an upgrade rolls, a dashboard of the release before reads only a
-- ticket's notices, and moves a reader's place to the last it read, past
-- any notice of another kind numbered between. The places' trigger keeps
-- such a notice unread: a place the release before moves, or makes, stops
-- before the first notice of another kind it passed, counted from the place
-- already kept (none: from the start). That release reads the tickets'
-- notices after it again: while the upgrade rolls a notice may be read
-- twice, and none is lost. This release says it reads every kind
-- (`meridian.inbox_every_kind`, set in the reading transaction), and its
-- moves are kept as they are.
--
-- Written to be run again harmlessly, as every migration here is.

LOCK TABLE dashboard_notice IN SHARE ROW EXCLUSIVE MODE;

CREATE OR REPLACE FUNCTION dashboard_notice_takes_its_number() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.inbox_seq IS NOT NULL THEN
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
    had  bigint := 0;
    was  text := '';
    upto bigint;
    held bigint;
BEGIN
    IF coalesce(NEW.notice_id, '') = '' THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        had := OLD.seq;
        was := coalesce(OLD.notice_id, '');
    END IF;
    IF NEW.seq > had THEN
        -- Moved by number: by this release, as it is; by the release
        -- before, which reads a ticket's notices only, to just before the
        -- first notice of another kind it passed. A place it makes, or
        -- moves by upsert, is counted from the place already kept.
        IF current_setting('meridian.inbox_every_kind', true) IS DISTINCT FROM 'on' THEN
            held := had;
            IF TG_OP = 'INSERT' THEN
                SELECT c.seq INTO held FROM dashboard_inbox_cursor c
                 WHERE c.subject = NEW.subject AND c.reader = NEW.reader;
                held := coalesce(held, 0);
            END IF;
            SELECT min(n.inbox_seq) - 1 INTO upto FROM dashboard_notice n
             WHERE n.subject = NEW.subject AND n.ticket_id IS NULL
               AND n.inbox_seq > held AND n.inbox_seq <= NEW.seq;
            IF upto IS NOT NULL THEN
                NEW.seq := upto;
            END IF;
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
