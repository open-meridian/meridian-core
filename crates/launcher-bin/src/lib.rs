//! The launcher's own module: a plugin's workloads, made and removed. What
//! every process shares is meridian-member's, re-exported here so the
//! module's paths are what they were.

pub mod launcher;
pub mod not_served;

pub use meridian_member::*;
