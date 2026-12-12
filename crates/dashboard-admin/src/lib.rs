//! The dashboard's admin part: what a person administers at its pages and
//! through core's own tools -- plugins, the registry, tickets, prepared
//! changes, service accounts, data use, the archive -- and the stores those
//! keep; and the state the router and the MCP surface share ([`admin::App`]),
//! with its fair shares ([`fair`]) and the MCP surface's bounds
//! ([`tools::bounds`]). The router and the MCP surface are above it; sign-in
//! and the base are below.

pub mod admin;
pub mod agent_token;
pub mod archive;
pub mod area;
pub mod catalogue;
pub mod component_health;
pub mod data_use;
pub mod dataset_gaps;
pub mod documentation;
pub mod fair;
pub mod figures;
pub mod latency;
pub mod markdown;
pub mod notice;
pub mod plugin_status;
pub mod plugins;
pub mod prepared;
pub mod registry;
pub mod service_accounts;
pub mod signing;
pub mod tickets;
pub mod tools;

// The base's and sign-in's modules, by the paths they had beside these.
use meridian_dashboard_base::{brand, clock, custody, health, html, kit, records, terminal};
use meridian_dashboard_sign_in::{database, delegation, in_flight, session, sign_in};
/// A version's declaration as the SDK prints it, the domain's (contract v25).
use meridian_domain::declaration;
