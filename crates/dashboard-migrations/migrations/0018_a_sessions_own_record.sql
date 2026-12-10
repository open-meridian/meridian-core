-- A browser session's own record (decisions/031): one row when it ends, on
-- every path -- the person's Sign out, "Sign in as someone else", a sign-in
-- that replaced it, a password reset, a person the directory no longer
-- finds, and its idle or absolute clock -- and one for each "Stay signed in"
-- asked for, made or refused. Written in the statement that removes the
-- session's row, so a session's end is recorded exactly once, whichever
-- replica or sweep removed it.
--
-- Fixed in size: who and when, never a name, groups, an address, a browser
-- string or the token (the session's hash only). Kept 90 days, as the call
-- record is, and removed by the dashboard's sweep; so it is not named
-- dashboard_*_change, which migration 17 makes append-only.
--
-- Nothing to backfill: no session's end was recorded before this. Sessions
-- live now need nothing, since their row holds their start. Ends made by the
-- release before, while both serve during an upgrade, are not recorded.
--
-- Written to be run again harmlessly, as every migration here is.

-- When "Stay signed in" last extended a session; 0 if never. Its 12 hours
-- count from here once set, never past 7 days from the fresh sign-in.
ALTER TABLE dashboard_browser_session
    ADD COLUMN IF NOT EXISTS extended_at_ns bigint NOT NULL DEFAULT 0;

CREATE TABLE IF NOT EXISTS dashboard_session_record (
    session_hash    text   NOT NULL CHECK (session_hash <> ''),
    subject         text   NOT NULL,
    started_at_ns   bigint NOT NULL,
    last_seen_at_ns bigint NOT NULL,
    -- When it happened: a clock's end is dated at the bound that passed.
    at_ns           bigint NOT NULL,
    recorded_at_ns  bigint NOT NULL,
    kind            text   NOT NULL CHECK (kind IN ('ended', 'extended')),
    -- How it ended, or the extension's branch.
    reason          text   NOT NULL,
    -- An extension's outcome; empty for an end.
    outcome         text   NOT NULL DEFAULT '',
    -- Who made it; empty for the dashboard's own clocks.
    by_subject      text   NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS dashboard_session_record_subject
    ON dashboard_session_record (subject, at_ns DESC);
CREATE INDEX IF NOT EXISTS dashboard_session_record_age
    ON dashboard_session_record (recorded_at_ns);
