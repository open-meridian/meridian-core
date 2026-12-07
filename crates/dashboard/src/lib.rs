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

pub mod accounts;
pub mod admin;
pub mod archive;
pub mod area;
pub mod brand;
pub mod catalogue;
pub mod clock;
pub mod component_health;
pub mod custody;
pub mod data_use;
pub mod database;
pub mod dataset_gaps;
pub mod delegation;
pub mod directory;
pub mod documentation;
pub mod fair;
pub mod figures;
pub mod first_run;
pub mod health;
pub mod html;
pub mod in_flight;
pub mod kit;
pub mod latency;
pub mod markdown;
pub mod mcp;
pub mod not_served;
pub mod notice;
pub mod oidc;
pub mod plugin_status;
pub mod plugins;
pub mod prepared;
pub mod records;
pub mod registry;
pub mod service_accounts;
pub mod session;
pub mod sign_in;
pub mod signing;
pub mod terminal;
pub mod tickets;
pub mod timing;
pub mod web;

/// A version's declaration as the SDK prints it, the domain's (contract v25).
pub use meridian_domain::{declaration, protojson};

pub use clock::Clock;
pub use first_run::WizardSession;
pub use records::{refresh, refresh_forever, RecordsCache, Stale};
pub use session::{Session, Sessions};
pub use web::{router, App};
