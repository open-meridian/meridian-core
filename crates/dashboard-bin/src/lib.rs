//! The dashboard: the one address a firm's staff use for their deployment.
//!
//! It signs people in through the firm's directory over OpenID Connect -- a
//! firm's LDAP, or an account this deployment holds -- and decides what
//! they may reach from the permissions the conductor's configuration store
//! holds, evaluated by [`meridian_access`]. It holds no deployment key and
//! never reaches the platform; what goes there goes through the conductor.
//! spec/deployment-dashboard-and-access.
//!
//! # Where the bounds live
//!
//! Sessions end after 30 minutes idle or 12 hours absolute ([`session`]).
//! A delegation lasts at most 90 days, on ten-minute access tokens
//! ([`delegation`], decisions/029).
//! The records are read every 30 seconds and refused past 10 minutes
//! ([`records`]). All four are decisions/015's, stated as constants rather
//! than configuration, because a bound somebody can widen in a values file is
//! not a bound.

pub mod router;

// The pages and the MCP surface, by the paths they had here.
pub use meridian_dashboard_mcp::mcp;
pub use meridian_dashboard_pages::{timing, web};

// The admin part's modules, by the paths they had here.
pub use meridian_dashboard_admin::{
    admin, agent_token, archive, area, catalogue, component_health, data_use, dataset_gaps,
    documentation, fair, figures, latency, markdown, notice, plugin_status, plugins, prepared,
    registry, service_accounts, signing, tickets, tools,
};

// The base's and sign-in's modules, by the paths they had here.
pub use meridian_dashboard_base::{brand, clock, custody, health, html, kit, records, terminal};
pub use meridian_dashboard_sign_in::{
    accounts, database, delegation, directory, first_run, hint, in_flight, oidc, session, sign_in,
};

#[cfg(test)]
mod tests;

/// A version's declaration as the SDK prints it, the domain's (contract v25).
pub use meridian_domain::{declaration, protojson};

pub use admin::App;
pub use clock::Clock;
pub use first_run::WizardSession;
pub use records::{refresh, refresh_forever, RecordsCache, Stale};
pub use router::router;
pub use session::{Session, Sessions};

/// The bounds this dashboard counts every session by, from its environment
/// as `var` reads it, built once at start (decisions/015, amended
/// 2026-12-10): the default ones, or in a development deployment that asks,
/// sessions until sign-out. Asked outside development, refused: the chart
/// refuses to render it, and this is the backstop.
pub fn session_bounds_at_start(
    var: impl Fn(&str) -> Option<String>,
) -> Result<session::SessionBounds, String> {
    session::SessionBounds::at_start(
        var("MERIDIAN_DEVELOPMENT").as_deref() == Some("true"),
        var(session::UNTIL_SIGN_OUT_VAR).as_deref(),
    )
}
