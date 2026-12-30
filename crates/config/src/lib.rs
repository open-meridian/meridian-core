//! The conductor's configuration store: what a deployment admin authors.
//!
//! Accounts; the three dimensions of access -- user groups, account groups,
//! access groups -- and the permissions joining them; external-account links;
//! who has signed in; which plugins have reported what they carry, and the
//! settings each declared; and the settings a deployment admin gave them,
//! secrets sealed ([`sealing`]). Every record a deployment admin authors lives
//! here, and the platform receives none of it
//! (spec/deployment-dashboard-and-access).
//!
//! # Why the conductor holds a store after all
//!
//! It held none, on the argument that a control process accumulating a store
//! becomes a fourth thing to migrate and the one nobody writes migrations
//! for. The product owner ruled on 2026-09-21 that configuration lives with
//! the conductor, as it did in v1, so this store was written with its
//! migration history from its first commit, and answers that argument rather
//! than ignoring it.
//!
//! # How anything else reaches it
//!
//! Over the bus, in the `config` domain. The dashboard writes by command and
//! reads by query; a sidecar reads its own plugin's part. Evaluating access is
//! [`meridian_access`], which the dashboard links too; this crate's store it
//! does not, and `make check-crate-boundaries` keeps it that way.

pub mod archive;
pub mod connectivity;
pub mod data;
pub mod groups;
pub mod ids;
pub mod install_jobs;
pub mod migrations;
pub mod owner_map;
pub mod plugins;
pub mod postgres;
pub mod registries;
pub mod rules;
pub mod sealing;
pub mod service;
pub mod shared;
pub mod store;

mod memory;

pub use archive::{ArchiveGrant, ArchiveKind};
pub use memory::MemoryStore;
pub use meridian_access::DEPLOYMENT_ADMIN;
pub use plugins::serve_plugins;
pub use plugins::serve_plugins_with;
pub use plugins::{
    serve_plugins_and_registries, serve_plugins_on, serve_plugins_reaching, LocalRegistry, Several,
};
pub use postgres::PostgresStore;
pub use sealing::SettingsKey;
pub use service::{
    access_records_of, all_accounts, all_plugins_admin, configuration, deployment_admin,
    deployment_admin_as_signed_in, install_named_administrator, serve, serve_with, Clock, Upstream,
};
pub use store::{
    AccessChangeKind, AccessChangeRecord, Author, ChangeKind, Ending, Held, KnownPlugin,
    LastChange, LaunchAct, LaunchNote, PackChange, PackChangeKind, RecordedMove, SettingChange,
    SettingChangeRecord, SettingsAuthor, Snapshot, Store, StoreError, StoredSetting, Withdrawal,
    LAUNCH_THROUGH_NOT_KNOWN, MOST_NOTE,
};

#[cfg(test)]
mod tests;
