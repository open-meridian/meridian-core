//! A single plugin install as a job (v32 item 20; the record-store spec's
//! section 4.1, "Not acts"; ruling 407's pack-job pattern): the row kept
//! while it runs, and its two records, `plugin_install_began` and
//! `plugin_install_failed` (decisions/031). An install that ends well leaves
//! the version's own install record, as before.

use std::collections::BTreeMap;
use std::sync::Mutex;

use crate::store::{Author, Result};

/// The job's store, which every configuration store keeps beside
/// [`crate::Store`].
pub trait InstallJobs {
    /// The job's row and its `plugin_install_began` record, in one commit;
    /// a failed one's row for the listing and version replaced. False, with
    /// nothing written, where one is under way.
    fn begin_plugin_install(
        &self,
        job: &PluginInstallJob,
        began: &PluginInstallChange,
    ) -> Result<bool>;

    /// Every install under way, and the last failed one per listing and
    /// version until it installs, oldest first.
    fn plugin_install_jobs(&self) -> Result<Vec<PluginInstallJob>>;

    /// Ended installed: the row cleared. The version's install record,
    /// written before, says so; where the job made no record of its own --
    /// it found the version recorded -- `found`, its
    /// `plugin_install_found_installed` record, in the same commit.
    fn end_plugin_install(
        &self,
        listing: &str,
        version: &str,
        found: Option<&PluginInstallChange>,
    ) -> Result<()>;

    /// Ended failed: its `plugin_install_failed` record written and its row
    /// marked failed with the record's reason and time, in one commit. The
    /// row stays, read as the last failed install, until the version
    /// installs or is asked again.
    fn fail_plugin_install(&self, failed: &PluginInstallChange) -> Result<()>;

    /// A listing's install records, oldest first; every listing's where
    /// `listing` is empty.
    fn plugin_install_changes(&self, listing: &str) -> Result<Vec<PluginInstallChange>>;
}

/// An install under way, or the last one that failed: what was asked, by
/// whom through what, when, and for a failed one when and why it ended.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginInstallJob {
    pub listing: String,
    pub version: String,
    pub registry: String,
    pub pack: String,
    /// The asking envelope, for the records the install leaves.
    pub envelope: meridian_domain::v1::Envelope,
    pub note: String,
    pub started_at_ns: i64,
    /// 0 while it is under way.
    pub finished_at_ns: i64,
    /// For a failed one, what failed, in words.
    pub reason: String,
}

impl PluginInstallJob {
    pub fn under_way(&self) -> bool {
        self.finished_at_ns == 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginInstallChangeKind {
    Began,
    Failed,
    /// Ended because the version was found recorded -- by another start, a
    /// pack's member, a bundle, or this job before a restart -- with no
    /// record of the job's own (review-d4-pr1 F10). Its name is a
    /// candidate.
    FoundInstalled,
}

impl PluginInstallChangeKind {
    pub fn name(self) -> &'static str {
        match self {
            PluginInstallChangeKind::Began => "plugin_install_began",
            PluginInstallChangeKind::Failed => "plugin_install_failed",
            PluginInstallChangeKind::FoundInstalled => "plugin_install_found_installed",
        }
    }

    pub fn named(name: &str) -> Option<Self> {
        match name {
            "plugin_install_began" => Some(PluginInstallChangeKind::Began),
            "plugin_install_failed" => Some(PluginInstallChangeKind::Failed),
            "plugin_install_found_installed" => Some(PluginInstallChangeKind::FoundInstalled),
            _ => None,
        }
    }
}

/// One install record.
#[derive(Debug, Clone, PartialEq)]
pub struct PluginInstallChange {
    pub kind: PluginInstallChangeKind,
    pub listing: String,
    pub version: String,
    pub registry: String,
    pub pack: String,
    pub by: Author,
    /// For a failed install, what failed, in words.
    pub reason: String,
    pub at_ns: i64,
}

/// The in-memory store's jobs and records.
#[derive(Default)]
pub struct Held {
    jobs: Mutex<BTreeMap<(String, String), PluginInstallJob>>,
    changes: Mutex<Vec<PluginInstallChange>>,
    /// A test's store that cannot write a job's row.
    #[cfg(test)]
    pub(crate) refusing: std::sync::atomic::AtomicBool,
}

impl Held {
    /// Refused, as a database that cannot be reached would, where a test
    /// says so.
    pub(crate) fn refused(&self) -> Result<()> {
        #[cfg(test)]
        if self.refusing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(crate::store::StoreError::Unavailable(
                "a test's store refuses this write".into(),
            ));
        }
        Ok(())
    }
}

impl InstallJobs for Held {
    fn begin_plugin_install(
        &self,
        job: &PluginInstallJob,
        began: &PluginInstallChange,
    ) -> Result<bool> {
        self.refused()?;
        let mut jobs = self.jobs.lock().expect("store lock poisoned");
        let key = (job.listing.clone(), job.version.clone());
        if jobs.get(&key).is_some_and(PluginInstallJob::under_way) {
            return Ok(false);
        }
        jobs.insert(key, job.clone());
        self.changes
            .lock()
            .expect("store lock poisoned")
            .push(began.clone());
        Ok(true)
    }

    fn plugin_install_jobs(&self) -> Result<Vec<PluginInstallJob>> {
        let mut jobs: Vec<PluginInstallJob> = self
            .jobs
            .lock()
            .expect("store lock poisoned")
            .values()
            .cloned()
            .collect();
        jobs.sort_by_key(|job| job.started_at_ns);
        Ok(jobs)
    }

    fn end_plugin_install(
        &self,
        listing: &str,
        version: &str,
        found: Option<&PluginInstallChange>,
    ) -> Result<()> {
        let mut jobs = self.jobs.lock().expect("store lock poisoned");
        if let Some(found) = found {
            self.refused()?;
            self.changes
                .lock()
                .expect("store lock poisoned")
                .push(found.clone());
        }
        jobs.remove(&(listing.to_string(), version.to_string()));
        Ok(())
    }

    fn fail_plugin_install(&self, failed: &PluginInstallChange) -> Result<()> {
        self.refused()?;
        let mut jobs = self.jobs.lock().expect("store lock poisoned");
        self.changes
            .lock()
            .expect("store lock poisoned")
            .push(failed.clone());
        if let Some(job) = jobs.get_mut(&(failed.listing.clone(), failed.version.clone())) {
            job.finished_at_ns = failed.at_ns;
            job.reason = failed.reason.clone();
        }
        Ok(())
    }

    fn plugin_install_changes(&self, listing: &str) -> Result<Vec<PluginInstallChange>> {
        Ok(self
            .changes
            .lock()
            .expect("store lock poisoned")
            .iter()
            .filter(|change| listing.is_empty() || change.listing == listing)
            .cloned()
            .collect())
    }
}

impl InstallJobs for crate::MemoryStore {
    fn begin_plugin_install(
        &self,
        job: &PluginInstallJob,
        began: &PluginInstallChange,
    ) -> Result<bool> {
        self.install_jobs.begin_plugin_install(job, began)
    }

    fn plugin_install_jobs(&self) -> Result<Vec<PluginInstallJob>> {
        self.install_jobs.plugin_install_jobs()
    }

    fn end_plugin_install(
        &self,
        listing: &str,
        version: &str,
        found: Option<&PluginInstallChange>,
    ) -> Result<()> {
        self.install_jobs
            .end_plugin_install(listing, version, found)
    }

    fn fail_plugin_install(&self, failed: &PluginInstallChange) -> Result<()> {
        self.install_jobs.fail_plugin_install(failed)
    }

    fn plugin_install_changes(&self, listing: &str) -> Result<Vec<PluginInstallChange>> {
        self.install_jobs.plugin_install_changes(listing)
    }
}
