-- The bounds a browser session's row is counted by, and since when
-- (decisions/015, amended 2026-12-10). A clock's end is recorded at the time
-- it was found, never back-dated to a bound that was not in force then: so a
-- row says which idle, absolute and cap bounds it was counted by, and from
-- when. The dashboard writes its own bounds when it keeps a session, and its
-- sweep marks again, from that moment, every row counted by other bounds, as
-- when sessions until sign-out are turned on or off. An end is dated at its
-- bound only where the row was counted by the bounds that end it, and since
-- before the bound fell; otherwise when found.
--
-- The defaults are the ruled bounds (30 minutes, 12 hours, 7 days, in
-- nanoseconds): no release before this one counted by anything else, so the
-- rows live now need nothing written. A release before this one, serving
-- beside it during an upgrade, never reads the columns and keeps rows with
-- the defaults, which is what it counts by.
--
-- Written to be run again harmlessly, as every migration here is.

ALTER TABLE dashboard_browser_session
    ADD COLUMN IF NOT EXISTS counted_idle_ns     bigint NOT NULL DEFAULT 1800000000000,
    ADD COLUMN IF NOT EXISTS counted_absolute_ns bigint NOT NULL DEFAULT 43200000000000,
    ADD COLUMN IF NOT EXISTS counted_cap_ns      bigint NOT NULL DEFAULT 604800000000000,
    ADD COLUMN IF NOT EXISTS counted_since_ns    bigint NOT NULL DEFAULT 0;
