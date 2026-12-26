//! A plugin's serving: its sidecar's front door and its shards. What every
//! process shares is meridian-member's, re-exported here so the module's
//! paths are what they were.

pub mod sidecar_serving;

pub use meridian_member::*;
