//! A single install as a job (v32 item 20): InstallPlugin answers at once
//! with the job, `PluginInstall`, and each listing carries its installs
//! under way and the last failed one per version
//! (`PluginListing.install_jobs`). The page, the terminal and /mcp read the
//! job there; none waits on the copy.
//!
//! The words here are candidates for the product owner's approval.

use std::time::Duration;

use meridian_domain::v1::{PluginInstall, PluginInstallState, PluginListing};
use serde_json::{json, Value};

use crate::html::escape;

/// How long a start of an install is waited on: the checks that need no
/// copy, and the job's row written (InstallPack's figure).
pub const STARTING: Duration = Duration::from_secs(30);

pub fn state_key(install: &PluginInstall) -> &'static str {
    match PluginInstallState::try_from(install.state) {
        Ok(PluginInstallState::Installing) => "installing",
        Ok(PluginInstallState::Installed) => "installed",
        Ok(PluginInstallState::Failed) => "failed",
        _ => "unspecified",
    }
}

/// The job as /mcp and the terminal say it.
pub fn install_json(install: &PluginInstall) -> Value {
    json!({
        "listing": install.listing,
        "version": install.version,
        "registry": install.registry,
        "pack": install.pack,
        "state": state_key(install),
        "reason": install.reason,
        "started_at_ns": install.started_at_ns,
        "finished_at_ns": install.finished_at_ns,
    })
}

/// What a start is answered with, in words.
pub fn said(install: &PluginInstall) -> Result<String, String> {
    match PluginInstallState::try_from(install.state) {
        Ok(PluginInstallState::Installed) => Ok(format!(
            "{} {} is installed already. Launch it to run it.",
            install.listing, install.version
        )),
        Ok(PluginInstallState::Failed) => Err(format!(
            "{} {} was not installed: {}",
            install.listing, install.version, install.reason
        )),
        _ => Ok(format!(
            "{} {} is being installed: copied, then verified. Its listing's page shows when it ends.",
            install.listing, install.version
        )),
    }
}

/// A listing's installs under way and last failed, one line each, for its
/// page.
pub fn status_lines(listing: &PluginListing) -> String {
    listing
        .install_jobs
        .iter()
        .map(|install| match PluginInstallState::try_from(install.state) {
            Ok(PluginInstallState::Failed) => format!(
                "<p class=\"error\" role=\"status\">The install of {} failed: {}</p>",
                escape(&install.version),
                escape(&install.reason)
            ),
            _ => format!(
                "<p class=\"hint\" role=\"status\">{} is being installed. Reload to see when it ends.</p>",
                escape(&install.version)
            ),
        })
        .collect()
}
