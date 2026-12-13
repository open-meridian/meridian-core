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

use meridian_bus::{refusal_with_status, Envelope, RefusalStatus};
use meridian_domain::v1::{
    InstallPluginRequest, PluginInstall, PluginInstallState, PluginListing, PluginVersion,
};

use super::Plugins;
use crate::install_jobs::{PluginInstallChange, PluginInstallChangeKind, PluginInstallJob};
use crate::registries::{floor_refused, offered, INSTALL_MOST_SECONDS};
use crate::service::author;
use crate::store::{note_refused, Author};

type Key = (String, String);

fn key(listing: &str, version: &str) -> Key {
    (listing.to_string(), version.to_string())
}

/// The single installs here, by listing and version: what a repeat start
/// is answered with until each ends. A job that ended and whose end the
/// store has not yet taken stays, read as it ended, its end owed.
#[derive(Default)]
pub(super) struct Installs(Mutex<BTreeMap<Key, Install>>);

struct Install {
    answer: PluginInstall,
    owed: Option<Owed>,
}

/// An ended job's write the store refused, tried again at each start and
/// each read of the installs until it is taken.
#[derive(Clone)]
enum Owed {
    /// Ended installed: the row cleared, with the record of the version
    /// found recorded where the job made none of its own.
    Installed(Option<PluginInstallChange>),
    /// Ended failed: its record, and the row marked failed.
    Failed(PluginInstallChange),
}

impl Installs {
    fn get(&self, listing: &str, version: &str) -> Option<PluginInstall> {
        self.0
            .lock()
            .expect("installs lock poisoned")
            .get(&key(listing, version))
            .map(|held| held.answer.clone())
    }

    /// Begin one, unless it is under way.
    fn begin(&self, install: &PluginInstall) -> bool {
        let mut held = self.0.lock().expect("installs lock poisoned");
        let key = key(&install.listing, &install.version);
        if held.contains_key(&key) {
            return false;
        }
        held.insert(
            key,
            Install {
                answer: install.clone(),
                owed: None,
            },
        );
        true
    }

    fn end(&self, listing: &str, version: &str) {
        self.0
            .lock()
            .expect("installs lock poisoned")
            .remove(&key(listing, version));
    }

    /// An ended job kept, read as it ended, until its end is written.
    fn owe(&self, answer: PluginInstall, owed: Owed) {
        self.0.lock().expect("installs lock poisoned").insert(
            key(&answer.listing, &answer.version),
            Install {
                answer,
                owed: Some(owed),
            },
        );
    }

    /// The ends owed, each taken while it is tried, so no two threads write
    /// one twice.
    fn take_owed(&self) -> Vec<(Key, Owed)> {
        self.0
            .lock()
            .expect("installs lock poisoned")
            .iter_mut()
            .filter_map(|(key, held)| held.owed.take().map(|owed| (key.clone(), owed)))
            .collect()
    }

    fn put_back(&self, key: &Key, owed: Owed) {
        if let Some(held) = self.0.lock().expect("installs lock poisoned").get_mut(key) {
            held.owed = Some(owed);
        }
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

/// A row under way that no job here carries, past its bound: it can no
/// longer end any other way than failed (review-d4-pr1 F5).
fn stale(job: &PluginInstallJob, most: Duration, now_ns: i64) -> bool {
    job.under_way() && left_of(most, job.started_at_ns, now_ns).is_zero()
}

/// An install ended by its time limit while its copy, or the resolve
/// before it, was in flight (the PO's wording, Q72, 2026-12-12).
pub(super) fn time_limit_passed(most: Duration) -> String {
    format!(
        "the install passed its time limit of {} s; the copy in flight was cancelled",
        most.as_secs_f64()
    )
}

fn no_job_carries_it(most: Duration) -> String {
    format!(
        "the install passed its time limit of {} s with no job carrying it on; it was not carried on",
        most.as_secs_f64()
    )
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

    /// An install that failed while another path recorded the version
    /// meanwhile -- a single install, a pack's member, an update's fetch, a
    /// bundle -- is installed, not failed: every install path reads it so.
    pub(super) fn or_installed_meanwhile(
        &self,
        listing: &str,
        version: &str,
        outcome: Result<(), String>,
    ) -> Result<(), String> {
        outcome.or_else(|why| match self.listed_version_held(listing, version) {
            Ok(Some(_)) => Ok(()),
            _ => Err(why),
        })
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
        self.settle_owed();
        // A repeat start (M3 5.6, by its natural key): the job as it stands.
        if let Some(under_way) = self.installs.get(&request.listing, &request.version) {
            return Ok(under_way);
        }
        // Already recorded: answered as what it is, never refused (M3 5.5).
        if let Some(held) = self.listed_version_held(&request.listing, &request.version)? {
            return Ok(installed(&held));
        }
        // Recorded otherwise -- retired, or under the same name from
        // elsewhere -- it can never be recorded again: refused before any
        // copy (review-d4-pr1 F9), as before v32.
        if let Some(recorded) = self.recorded(&request.listing, &request.version)? {
            return Err(refusal_with_status(
                RefusalStatus::FailedPrecondition,
                &["version".to_string()],
                if recorded.retired_at_ns != 0 {
                    format!(
                        "{} {} was retired, by {}; a retired version is never installed again",
                        request.listing, request.version, recorded.retired_by
                    )
                } else {
                    format!(
                        "{} {} is recorded already; a recorded version is never replaced",
                        request.listing, request.version
                    )
                },
            ));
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
        match self.begin_stored(&job, &began) {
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

    /// The row and its began record. A row under way past its bound, which
    /// no job here carries (this start holds the listing and version), is
    /// ended failed first, recorded, and the start begins its own.
    fn begin_stored(
        &self,
        job: &PluginInstallJob,
        began: &PluginInstallChange,
    ) -> Result<bool, String> {
        if self
            .store
            .begin_plugin_install(job, began)
            .map_err(|failed| failed.to_string())?
        {
            return Ok(true);
        }
        let most = self.install_most();
        let now_ns = self.clock.now_ns();
        match self.stored_install(&job.listing, &job.version)? {
            Some(row) if stale(&row, most, now_ns) => {
                let failed = record(
                    &row,
                    PluginInstallChangeKind::Failed,
                    &no_job_carries_it(most),
                    now_ns,
                );
                self.store
                    .fail_plugin_install(&failed)
                    .map_err(|unkept| unkept.to_string())?;
                self.store
                    .begin_plugin_install(job, began)
                    .map_err(|failed| failed.to_string())
            }
            _ => Ok(false),
        }
    }

    /// Each ended job's end the store refused, tried again: written, the
    /// job ends here; refused again, it stays owed.
    fn settle_owed(&self) {
        for (key, owed) in self.installs.take_owed() {
            match self.write_end(&key.0, &key.1, &owed) {
                Ok(()) => self.installs.end(&key.0, &key.1),
                Err(failed) => {
                    tracing::warn!(
                        listing = key.0,
                        version = key.1,
                        %failed,
                        "an ended install's end is still not written; tried again at the next \
                         start or read"
                    );
                    self.installs.put_back(&key, owed);
                }
            }
        }
    }

    fn write_end(&self, listing: &str, version: &str, owed: &Owed) -> Result<(), String> {
        match owed {
            Owed::Installed(found) => {
                self.store
                    .end_plugin_install(listing, version, found.as_ref())
            }
            Owed::Failed(failed) => self.store.fail_plugin_install(failed),
        }
        .map_err(|failed| failed.to_string())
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
        // Whether this run made the version's record (true), or found it
        // made (false).
        let outcome = match self.listed_version_held(&job.listing, &job.version) {
            // Installed before a restart, its record written: ended here.
            Ok(Some(_)) => Ok(false),
            _ if left.is_zero() => Err(format!(
                "the install passed its time limit of {} s before the conductor restarted; it \
                 was not carried on",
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
                .map(|_| true)
                .or_else(|why| {
                    self.or_installed_meanwhile(&job.listing, &job.version, Err(why))
                        .map(|()| false)
                }),
        };
        let now_ns = self.clock.now_ns();
        let (owed, ended) = match outcome {
            Ok(made) => (
                Owed::Installed((!made).then(|| self.found_installed(job, now_ns))),
                PluginInstall {
                    state: PluginInstallState::Installed as i32,
                    finished_at_ns: now_ns,
                    ..as_answered(job)
                },
            ),
            Err(why) => {
                tracing::warn!(
                    listing = job.listing,
                    version = job.version,
                    %why,
                    "a plugin install failed"
                );
                let failed = record(job, PluginInstallChangeKind::Failed, &why, now_ns);
                let ended = as_answered(&PluginInstallJob {
                    finished_at_ns: now_ns,
                    reason: why,
                    ..job.clone()
                });
                (Owed::Failed(failed), ended)
            }
        };
        // The job ends here only once its end is written: until then a
        // start is answered with it as it ended, never begins a copy beside
        // it, and each start and read tries the write again.
        match self.write_end(&job.listing, &job.version, &owed) {
            Ok(()) => self.installs.end(&job.listing, &job.version),
            Err(unkept) => {
                tracing::error!(
                    listing = job.listing,
                    version = job.version,
                    %unkept,
                    "an install ended and its end was not written; tried again at the next start \
                     or read"
                );
                self.installs.owe(ended, owed);
            }
        }
    }

    /// A job's end where it found its version recorded and made no record
    /// of its own (decisions/031: its began record gets an outcome),
    /// naming who recorded it.
    fn found_installed(&self, job: &PluginInstallJob, at_ns: i64) -> PluginInstallChange {
        let by = self
            .listed_version_held(&job.listing, &job.version)
            .ok()
            .flatten()
            .map(|held| held.uploaded_by)
            .unwrap_or_default();
        record(
            job,
            PluginInstallChangeKind::FoundInstalled,
            &format!("found installed when the job ended, recorded by {by}"),
            at_ns,
        )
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
        self.settle_owed();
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
        let most = self.install_most();
        let now_ns = self.clock.now_ns();
        // A job here is read as it stands, one ended with its end owed as
        // it ended; a row under way past its bound that no job here carries,
        // as failed.
        let shown = |job: &PluginInstallJob| match self.installs.get(&job.listing, &job.version) {
            Some(here) => (here.state != PluginInstallState::Installed as i32).then_some(here),
            None if stale(job, most, now_ns) => Some(PluginInstall {
                state: PluginInstallState::Failed as i32,
                reason: no_job_carries_it(most),
                finished_at_ns: job
                    .started_at_ns
                    .saturating_add(i64::try_from(most.as_nanos()).unwrap_or(i64::MAX)),
                ..as_answered(job)
            }),
            None => {
                (job.under_way() || !held(&job.listing, &job.version)).then(|| as_answered(job))
            }
        };
        for listing in listings.iter_mut() {
            listing.install_jobs = jobs
                .iter()
                .filter(|job| job.listing == listing.listing)
                .filter_map(shown)
                .collect();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
