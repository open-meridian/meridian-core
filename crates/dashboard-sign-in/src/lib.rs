//! Signing a person in to the dashboard: the firm's directory over OpenID
//! Connect or LDAP, or the accounts this deployment holds; sessions; the
//! delegations people make to their clients; the first run's wizard; and the
//! dashboard's database, with its migrations' runner and the tables these
//! keep. The admin pages, MCP surface and router are above it.

pub mod accounts;
pub mod database;
pub mod delegation;
pub mod directory;
pub mod first_run;
pub mod hint;
pub mod in_flight;
pub mod oidc;
pub mod present;
pub mod session;
pub mod sign_in;

pub use first_run::WizardSession;
pub use session::{Session, Sessions};

// The base's modules, by the paths they had beside these.
use meridian_dashboard_base::{clock, custody, health, html, kit, records, terminal, Clock};
