-- A single plugin install is a job (v32 item 20; the record-store spec's
-- section 4.1, "Not acts"; ruling 407's pack-job pattern). Additive.
--
-- InstallPlugin is answered at once, once the checks that need no copy have
-- passed; the copy runs after, bounded by INSTALL_MOST_SECONDS. While it
-- runs the job is one row here, written in the same commit as its
-- `plugin_install_began` record, so an "installing" answer is never given
-- for a job a restart would lose. It ends one of two ways: installed, the
-- version's own install record written and the row cleared; or failed, a
-- `plugin_install_failed` record naming what failed written in the same
-- commit that marks the row failed. A job that ends finding the version
-- recorded with no record of its own -- by another start, a pack's member,
-- a bundle, or itself before a restart -- writes
-- `plugin_install_found_installed`, naming who recorded it, in the commit
-- that clears the row (review-d4-pr1 F10). A failed row is the listing's last
-- failed install of that version until the version installs or is asked
-- again, which replaces it. A conductor that starts and finds a row under
-- way carries the job on, or ends it failed where it is past its bound.
--
-- Nothing before this is backfilled: an install made earlier has its one
-- record, the version's, and no start time is invented for it.
CREATE TABLE IF NOT EXISTS config_plugin_install_job (
    listing        text   NOT NULL,
    version        text   NOT NULL,
    registry       text   NOT NULL DEFAULT '',
    pack           text   NOT NULL DEFAULT '',
    -- Who asked through what (the Envelope, encoded), for the records the
    -- install leaves.
    envelope       bytea  NOT NULL,
    note           text   NOT NULL DEFAULT '',
    started_at_ns  bigint NOT NULL,
    -- 0 while it is under way; when it failed, otherwise.
    finished_at_ns bigint NOT NULL DEFAULT 0,
    -- For a failed one, what failed, in words.
    reason         text   NOT NULL DEFAULT '',
    PRIMARY KEY (listing, version)
);

CREATE TABLE IF NOT EXISTS config_plugin_install_change (
    change_id          bigserial PRIMARY KEY,
    kind               text      NOT NULL
                       CHECK (kind IN ('plugin_install_began', 'plugin_install_failed',
                                       'plugin_install_found_installed')),
    listing            text      NOT NULL,
    version            text      NOT NULL,
    registry           text      NOT NULL DEFAULT '',
    pack               text      NOT NULL DEFAULT '',
    changed_by         text      NOT NULL DEFAULT '',
    through_delegation text      NOT NULL DEFAULT '',
    client_name        text      NOT NULL DEFAULT '',
    prepared_call_id   text      NOT NULL DEFAULT '',
    note               text      NOT NULL DEFAULT '',
    -- For a failed install, what failed, in words.
    reason             text      NOT NULL DEFAULT '',
    changed_at_ns      bigint    NOT NULL
);

CREATE INDEX IF NOT EXISTS config_plugin_install_change_by_listing
    ON config_plugin_install_change (listing, change_id);

DROP TRIGGER IF EXISTS config_append_only ON config_plugin_install_change;
CREATE TRIGGER config_append_only BEFORE UPDATE OR DELETE ON config_plugin_install_change
    FOR EACH ROW EXECUTE FUNCTION config_append_only();

-- A pack's job keeps its whole bound (one install's for each member queued
-- at its start), so a restart holds it to that bound rather than to the
-- members left (review-d4-pr1 F4). 0 for a job kept before this: bound by
-- the members left, as before.
ALTER TABLE config_pack_job ADD COLUMN IF NOT EXISTS bound_ns bigint NOT NULL DEFAULT 0;
