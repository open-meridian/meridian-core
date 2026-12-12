//! Tests of the whole app that reach into a part it is built from.

/// The first run's wizard, served by the dashboard's router.
mod first_run;

/// The admin part's acts and pages, served by the dashboard's router.
mod admin;
/// The agent token: the sidecar's rpc and the dashboard's handler, on one bus.
mod agent_token;
mod away;
mod catalogue;
mod data_use;
mod plugins;
mod prepared;
mod service_accounts;
mod streams;
mod tickets;
mod tools;

/// The MCP surface, served by the dashboard's router.
mod mcp;

/// The pages' ways in, served by the dashboard's router.
mod web;
