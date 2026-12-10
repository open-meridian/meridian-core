-- "Stay signed in" asked of a firm's OpenID Connect provider (decisions/015,
-- amended 2026-12-09): an authorisation request with `prompt=none`, bound by
-- state, nonce and PKCE as a sign-in is, under an in-flight kind of its own,
-- so a sign-in's state never finishes an extension nor an extension's a
-- sign-in. Its row holds the session it extends, by that session's hash.
--
-- One more kind the table's check admits; nothing else changes. Nothing to
-- backfill: no extension was asked of a provider before this. A release
-- before this one, serving beside it during an upgrade, never reads the
-- kind, and an extension it cannot find is refused as not started, leaving
-- the session as it was.
--
-- Written to be run again harmlessly, as every migration here is.

ALTER TABLE dashboard_in_flight DROP CONSTRAINT IF EXISTS dashboard_in_flight_kind_check;
ALTER TABLE dashboard_in_flight ADD CONSTRAINT dashboard_in_flight_kind_check
    CHECK (kind IN ('sign-in', 'plugin-code', 'authorisation', 'provider-state', 'agent-code',
                    'extension'));
