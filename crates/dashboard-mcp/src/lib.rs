//! The dashboard's MCP surface ([`mcp`]): `/mcp`, the tools a delegation
//! may call, a plugin's and core's own. The router, which composes it with
//! the pages, is above; the admin part, sign-in and the base are below.

pub mod mcp;

// The admin part's, sign-in's and the base's modules, by the paths they had
// beside this one.
use meridian_dashboard_admin::{admin, plugins, prepared, tools};
use meridian_dashboard_base::terminal;
use meridian_dashboard_sign_in::delegation;
