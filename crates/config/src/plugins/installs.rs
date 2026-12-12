//! InstallPlugin as a job (v32 item 20; the record-store spec's section
//! 4.1, "Not acts"; ruling 407's pack-job pattern). The ask is answered at
//! once, after the checks that need no copy, with the job as it stands; the
//! job's row and its `plugin_install_began` record are committed before
//! that answer, or the start is refused. The copy, the verification and the
//! version's record run after, bounded by [`INSTALL_MOST_SECONDS`]: past it
//! the copy in flight is cancelled and the install ends failed, recorded as
//! `plugin_install_failed`. A repeat start while it runs is answered with
//! the job; once installed, with the install. A conductor that starts
//! carries on each job under way, or ends one past its bound failed.
//!
//! [`INSTALL_MOST_SECONDS`]: crate::registries::INSTALL_MOST_SECONDS

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use meridian_bus::Envelope;
use meridian_domain::v1::{
    InstallPluginRequest, PluginInstall, PluginInstallState, PluginListing, PluginVersion,
};

use super::Plugins;
use crate::install_jobs::{PluginInstallChange, PluginInstallChangeKind, PluginInstallJob};
use crate::registries::{floor_refused, offered, INSTALL_MOST_SECONDS};
use crate::service::author;
use crate::store::{note_refused, Author};

/// The single installs under way here, by listing and version: what a
/// repeat start is answered with until each ends.
#[derive(Default)]
pub(super) struct Installs(Mutex<BTreeMap<(String, String), PluginInstall>>);

impl Installs {
    fn get(&self, listing: &str, version: &str) -> Option<PluginInstall> {
        self.0
            .lock()
            .expect("installs lock poisoned")
            .get(&(listing.to_string(), version.to_string()))
            .cloned()
    }

    /// Begin one, unless it is under way.
    fn begin(&self, install: &PluginInstall) -> bool {
        let mut held = self.0.lock().expect("installs lock poisoned");
        let key = (install.listing.clone(), install.version.clone());
        if held.contains_key(&key) {
            return false;
        }
        held.insert(key, install.clone());
        true
    }

    fn end(&self, listing: &str, version: &str) {
        self.0
            .lock()
            .expect("installs lock poisoned")
            .remove(&(listing.to_string(), version.to_string()));
    }
}

/// What is left of a bound `most` begun at `started_at_ns`, by `now_ns`.
pub(super) fn left_of(most: Duration, started_at_ns: i64, now_ns: i64) -> Duration {
    let spent = u64::try_from(now_ns.saturating_sub(started_at_ns)).unwrap_or(0);
    most.saturating_sub(Duration::from_nanos(spent))
}

fn as_answered(job: &PluginInstallJob) -> PluginInstall {
    PluginInstall {
        listing: job.listing.clone(),
        version: job.version.clone(),
        registry: job.registry.clone(),
        pack: job.pack.clone(),
        state: if job.under_way() {
            PluginInstallState::Installing
        } else {
            PluginInstallState::Failed
        } as i32,
        reason: job.reason.clone(),
        started_at_ns: job.started_at_ns,
        finished_at_ns: job.finished_at_ns,
    }
}

fn installed(version: &PluginVersion) -> PluginInstall {
    let metadata = version.metadata.clone().unwrap_or_default();
    PluginInstall {
        listing: version.listing.clone(),
        version: metadata.version,
        registry: version.source_registry.clone(),
        pack: String::new(),
        state: PluginInstallState::Installed as i32,
        reason: String::new(),
        started_at_ns: version.uploaded_at_ns,
        finished_at_ns: version.uploaded_at_ns,
    }
}

fn record(
    job: &PluginInstallJob,
    kind: PluginInstallChangeKind,
    reason: &str,
    at_ns: i64,
) -> PluginInstallChange {
    PluginInstallChange {
        kind,
        listing: job.listing.clone(),
        version: job.version.clone(),
        registry: job.registry.clone(),
        pack: job.pack.clone(),
        by: Author {
            note: job.note.clone(),
            ..author(&job.envelope)
        },
        reason: reason.to_string(),
        at_ns,
    }
}

impl Plugins {
    /// The listed version held, by its listing: installed and not retired.
    pub(super) fn listed_version_held(
        &self,
        listing: &str,
        version: &str,
    ) -> Result<Option<PluginVersion>, String> {
        Ok(self
            .snapshot()?
            .catalogue
            .versions
            .iter()
            .find(|v| {
                v.listing == listing
                    && v.retired_at_ns == 0
                    && v.metadata.as_ref().is_some_and(|m| m.version == version)
            })
            .cloned())
    }

    /// The longest a whole install may take here.
    pub(super) fn install_most(&self) -> Duration {
        self.registries
            .as_ref()
            .map(|hold| hold.install_most())
            .unwrap_or(Duration::from_secs(INSTALL_MOST_SECONDS))
    }

    /// InstallPlugin (W8.10; v32 item 20): a deployment admin's act;
    /// launches nothing. Answered at once with the job.
    pub(super) fn install(
        self: &Arc<Self>,
        request: InstallPluginRequest,
        envelope: &Envelope,
    ) -> Result<PluginInstall, String> {
        if let Some(refusal) = note_refused(&request.note) {
            return Err(refusal);
        }
        // A repeat start (M3 5.6, by its natural key): the job as it stands.
        if let Some(under_way) = self.installs.get(&request.listing, &request.version) {
            return Ok(under_way);
        }
        // Already recorded: answered as what it is, never refused (M3 5.5).
        if let Some(held) = self.listed_version_held(&request.listing, &request.version)? {
            return Ok(installed(&held));
        }
        // The checks that need no copy, before anything starts.
        let hold = self.registries()?;
        let (_, chosen) = hold.listed(&request.listing, &request.version, &request.registry)?;
        if !offered(&chosen) {
            return Err(format!(
                "{} {} is not offered: it was {}",
                request.listing,
                request.version,
                if chosen.withdrawn_at_ns != 0 {
                    "withdrawn by its vendor"
                } else {
                    "pulled"
                }
            ));
        }
        if let Some(refusal) = floor_refused(&chosen) {
            return Err(refusal);
        }
        if let Some(refusal) = hold.taken_refused(&chosen.registry) {
            return Err(refusal);
        }
        let job = PluginInstallJob {
            listing: request.listing.clone(),
            version: request.version.clone(),
            registry: chosen.registry.clone(),
            pack: request.pack.clone(),
            envelope: envelope.clone(),
            note: request.note.clone(),
            started_at_ns: self.clock.now_ns(),
            finished_at_ns: 0,
            reason: String::new(),
        };
        let answer = as_answered(&job);
        if !self.installs.begin(&answer) {
            return Ok(self
                .installs
                .get(&request.listing, &request.version)
                .unwrap_or(answer));
        }
        // The row and its began record, committed before the answer: an
        // "installing" is never answered for a job a restart would lose.
        let began = record(&job, PluginInstallChangeKind::Began, "", job.started_at_ns);
        match self.store.begin_plugin_install(&job, &began) {
            Ok(true) => {}
            // A row found under way is a job not yet carried on here (a
            // restart's, its resume not yet reached): answered as it
            // stands. Starting a stored row is the resume path's alone.
            Ok(false) => {
                self.installs.end(&job.listing, &job.version);
                return Ok(self
                    .stored_install(&job.listing, &job.version)?
                    .map(|row| as_answered(&row))
                    .unwrap_or(answer));
            }
            Err(failed) => {
                self.installs.end(&job.listing, &job.version);
                return Err(format!("the install was not started: {failed}"));
            }
        }
        self.run_in_background(job);
        Ok(answer)
    }

    /// The stored row of one listing and version, under way or failed.
    fn stored_install(
        &self,
        listing: &str,
        version: &str,
    ) -> Result<Option<PluginInstallJob>, String> {
        Ok(self
            .store
            .plugin_install_jobs()
            .map_err(|failed| failed.to_string())?
            .into_iter()
            .find(|row| row.listing == listing && row.version == version))
    }

    /// The job on a thread of its own (407): the answer does not wait.
    fn run_in_background(self: &Arc<Self>, job: PluginInstallJob) {
        let plugins = Arc::clone(self);
        let run = move || plugins.run_install(&job);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(run);
            }
            Err(_) => run(),
        }
    }

    /// The job: fetched, verified and recorded within what its bound
    /// leaves, then ended installed or failed.
    fn run_install(&self, job: &PluginInstallJob) {
        let most = self.install_most();
        let left = left_of(most, job.started_at_ns, self.clock.now_ns());
        let outcome = match self.listed_version_held(&job.listing, &job.version) {
            // Installed before a restart, its record written: ended here.
            Ok(Some(_)) => Ok(()),
            _ if left.is_zero() => Err(format!(
                "the install passed its bound of {} s before the conductor restarted; it was \
                 not carried on",
                most.as_secs_f64()
            )),
            _ => self
                .install_version(
                    &job.listing,
                    &job.version,
                    &job.registry,
                    &job.note,
                    &job.envelope,
                    &job.pack,
                    left,
                )
                .map(|_| ()),
        };
        // An install that completed meanwhile by another path -- a pack's
        // member, a bundle -- is installed, not failed.
        let outcome =
            outcome.or_else(
                |why| match self.listed_version_held(&job.listing, &job.version) {
                    Ok(Some(_)) => Ok(()),
                    _ => Err(why),
                },
            );
        // The job ends here only once its row is ended: until then a start
        // is answered with the job, never begins a second copy beside it.
        match outcome {
            Ok(()) => {
                if let Err(failed) = self.store.end_plugin_install(&job.listing, &job.version) {
                    tracing::warn!(
                        listing = job.listing,
                        version = job.version,
                        %failed,
                        "an install ended, and its job's row was not cleared; the next start ends it"
                    );
                }
            }
            Err(why) => {
                tracing::warn!(
                    listing = job.listing,
                    version = job.version,
                    %why,
                    "a plugin install failed"
                );
                let failed = record(
                    job,
                    PluginInstallChangeKind::Failed,
                    &why,
                    self.clock.now_ns(),
                );
                if let Err(unkept) = self.store.fail_plugin_install(&failed) {
                    tracing::error!(
                        listing = job.listing,
                        version = job.version,
                        %unkept,
                        "a failed install was not recorded; the next start ends it again"
                    );
                }
            }
        }
        self.installs.end(&job.listing, &job.version);
    }

    /// At start (616): each single install a restart interrupted, carried
    /// on by whoever asked, or ended failed where it is past its bound.
    pub(super) fn resume_installs(self: &Arc<Self>) {
        let plugins = Arc::clone(self);
        let resume = move || {
            let jobs = match plugins.store.plugin_install_jobs() {
                Ok(jobs) => jobs,
                Err(failed) => {
                    tracing::error!(%failed, "the plugin installs under way could not be read");
                    return;
                }
            };
            // Every job begun here first, so a start meanwhile is answered
            // with it; then each on its own thread, none waiting on another.
            let begun: Vec<PluginInstallJob> = jobs
                .into_iter()
                .filter(PluginInstallJob::under_way)
                .filter(|job| plugins.installs.begin(&as_answered(job)))
                .collect();
            for job in begun {
                tracing::info!(
                    listing = job.listing,
                    version = job.version,
                    "a plugin install carried on after a restart"
                );
                plugins.run_in_background(job);
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(resume);
            }
            Err(_) => resume(),
        }
    }

    /// Each listing's installs (`PluginListing.install_jobs`): those under
    /// way, and the last failed one per version until it installs.
    pub(super) fn with_installs(&self, listings: &mut [PluginListing]) -> Result<(), String> {
        let jobs = self
            .store
            .plugin_install_jobs()
            .map_err(|failed| failed.to_string())?;
        if jobs.is_empty() {
            return Ok(());
        }
        let snapshot = self.snapshot()?;
        let held = |listing: &str, version: &str| {
            snapshot.catalogue.versions.iter().any(|v| {
                v.listing == listing
                    && v.retired_at_ns == 0
                    && v.metadata.as_ref().is_some_and(|m| m.version == version)
            })
        };
        for listing in listings.iter_mut() {
            listing.install_jobs = jobs
                .iter()
                .filter(|job| job.listing == listing.listing)
                .filter(|job| job.under_way() || !held(&job.listing, &job.version))
                .map(as_answered)
                .collect();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
