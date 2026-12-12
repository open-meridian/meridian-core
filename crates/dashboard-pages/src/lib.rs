//! The dashboard's pages: signing in, the delegations' pages, the OAuth
//! endpoints and the password reset ([`web`]), and each request's timing
//! line ([`timing`]). The router, which composes them with the MCP surface,
//! is above; the admin part, sign-in and the base are below.

pub mod timing;
pub mod web;

// The admin part's, sign-in's and the base's modules, by the paths they had
// beside these.
use meridian_dashboard_admin::{
    admin, archive, area, catalogue, data_use, documentation, plugin_status, plugins, prepared,
    registry, service_accounts, tickets, tools,
};
use meridian_dashboard_base::{brand, html, records, terminal};
use meridian_dashboard_sign_in::{
    accounts, delegation, directory, first_run, hint, present, session,
};
