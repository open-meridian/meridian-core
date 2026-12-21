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
pub mod sender_refused;
pub mod service_accounts;
pub mod signing;
pub mod tickets;
pub mod tools;

/// A book command's key, minted at random for each act (M8 3.5; open point
/// 20, settled): the dashboard sends for many people, so it composes no key
/// from who acts; 128 bits make two acts' keys collide by chance only, and
/// the book refuses a collision rather than answer with another's reply.
pub fn act_key() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

// The base's and sign-in's modules, by the paths they had beside these.
use meridian_dashboard_base::{brand, clock, custody, health, html, kit, records, terminal};
use meridian_dashboard_sign_in::{database, delegation, in_flight, session, sign_in};
/// A version's declaration as the SDK prints it, the domain's (contract v25).
use meridian_domain::declaration;
