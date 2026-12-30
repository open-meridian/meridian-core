//! The plugin's configuration, as the conductor last said it (W4.7).
//!
//! One answer carries everything the sidecar needs to know about its plugin
//! from the deployment: the settings' values, the external accounts linked to
//! core accounts (W6.4), and the plugin's account scope -- every account some
//! person may read or write through it, derived by the conductor from
//! permissions and never declared (spec/deployment-dashboard-and-access,
//! requirement 20).
//!
//! Asked as this instance, since the conductor answers for the instance the
//! envelope names. Forgotten when the conductor announces a change to it, and
//! read again when 30 seconds old whatever was announced, since an
//! announcement can be lost; used as last read for up to 10 minutes when the
//! conductor cannot answer, and refused past that. Requirement 17's bounds,
//! as the dashboard keeps them.
//!
//! One read is under way at a time, and every call that needs one shares its
//! outcome, so a silent conductor holds up each call for one read's bound at
//! most, however many wait. A read that failed isn't made again for
//! [`FAILED_FOR`] while there is a configuration to answer from. A change
//! announced while a read is under way begins it again: what was asked before
//! the change is neither kept nor answered.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use meridian_bus::{Bus, BusError};
use meridian_clock::Deadline;
use meridian_domain::v1::{
    PluginConfiguration, PluginConfigurationChangedEvent, ReadPluginConfigurationRequest,
};
use meridian_pb::v1::RefusalReason;
use prost::Message;
use tokio::sync::watch;
use tonic::Status;

use crate::service::Sidecar;

pub const PLUGIN_CONFIGURATION: &str = "platform.config.query.read-plugin-configuration";
pub const PLUGIN_CONFIGURATION_CHANGED: &str = "platform.config.event.plugin-configuration-changed";

/// A test's conductor, answering the configuration of a sidecar no launch
/// made: nothing linked, nothing set, no declaration to hold a registration
/// to.
#[cfg(test)]
pub(crate) fn answer_unlaunched(bus: &Bus) {
    bus.serve(PLUGIN_CONFIGURATION, |_| {
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            PluginConfiguration::default().encode_to_vec(),
        ))
    });
}

const SECOND_NS: i64 = 1_000_000_000;
pub(crate) const REFRESH_NS: i64 = 30 * SECOND_NS;
const CEILING_NS: i64 = 10 * 60 * SECOND_NS;

/// How long the conductor has to answer one read, and how long a call waits
/// for one.
const READ_BOUND: Duration = Duration::from_secs(5);
/// How long after a read that failed the calls are answered from the
/// configuration held, before one of them has it read again.
const FAILED_FOR: Duration = Duration::from_secs(5);

/// The configuration, and when it was read.
type Read = (PluginConfiguration, i64);

/// What one read brought back, for every call that waited on it; none yet
/// while it is under way.
type Outcome = Option<Result<PluginConfiguration, Status>>;

/// What is known of the configuration. Its lock is never held across a wait.
#[derive(Default)]
struct Known {
    held: Option<Read>,
    /// The read under way, if one is.
    reading: Option<watch::Receiver<Outcome>>,
    /// Since the last read failed, when the next may be made.
    failed: Option<Deadline>,
}

impl Known {
    /// The configuration held, read at most `within_ns` before `now_ns`.
    fn held_within(&self, now_ns: i64, within_ns: i64) -> Option<PluginConfiguration> {
        self.held
            .as_ref()
            .filter(|(_, read_at)| now_ns - read_at <= within_ns)
            .map(|(configuration, _)| configuration.clone())
    }

    /// What a call is answered with no read: the configuration held, where it
    /// is fresh, or usable and the last read failed a moment ago.
    fn unasked(&self, now_ns: i64) -> Option<PluginConfiguration> {
        let failed = self.failed.is_some_and(|until| !until.left().is_zero());
        self.held_within(now_ns, if failed { CEILING_NS } else { REFRESH_NS })
    }
}

/// Cheap to clone: every clone is the same cache, so a stream holds one.
#[derive(Clone)]
pub struct Configuration {
    bus: Arc<Bus>,
    /// The bus's clock, which is the deployment's.
    clock: Arc<dyn meridian_clock::Clock>,
    instance: String,
    known: Arc<Mutex<Known>>,
    watching: Arc<AtomicBool>,
    /// Bumped whenever the conductor says the configuration changed, so a
    /// stream waiting on it reads again at once.
    changed: Arc<watch::Sender<u64>>,
}

// Status is tonic's error throughout the operations; boxing it here alone
// would buy nothing.
#[allow(clippy::result_large_err)]
impl Configuration {
    /// The bus it reads by: its session sees what is delivered (contract
    /// v30, stage B).
    pub(crate) fn bus(&self) -> &Arc<Bus> {
        &self.bus
    }

    pub(crate) fn new(bus: Arc<Bus>, instance: String) -> Configuration {
        Configuration {
            clock: bus.clock(),
            bus,
            instance,
            known: Arc::default(),
            watching: Arc::default(),
            changed: Arc::new(watch::channel(0).0),
        }
    }

    /// The time now, by the deployment's clock.
    pub(crate) fn now_ns(&self) -> i64 {
        self.clock.now_ns()
    }

    /// Woken on each announced change. Taken before reading, so a change
    /// between the two is not missed.
    pub(crate) fn changes(&self) -> watch::Receiver<u64> {
        self.watch();
        self.changed.subscribe()
    }

    fn watch(&self) {
        // Once, however often it is read again.
        if !self.watching.swap(true, Ordering::SeqCst) {
            self.forget_on_change();
        }
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().expect("configuration lock poisoned")
    }

    /// This plugin's configuration, as of at most 30 seconds ago, or since
    /// the conductor last announced a change.
    pub(crate) async fn current(&self, now_ns: i64) -> Result<PluginConfiguration, Status> {
        self.watch();
        let mut reading = {
            let mut known = self.known();
            if let Some(configuration) = known.unasked(now_ns) {
                return Ok(configuration);
            }
            self.reading(&mut known, now_ns)
        };
        // Its own bound beside the read's: one begun again by a change may
        // take longer than this call waits.
        let outcome = meridian_clock::within(READ_BOUND, reading.wait_for(Option::is_some)).await;
        let failed = match outcome {
            Ok(Ok(read)) => match read.clone().expect("waited for") {
                Ok(configuration) => return Ok(configuration),
                Err(failed) => failed,
            },
            // The bound passed, or the read ended with no outcome.
            Ok(Err(_)) | Err(_) => crate::typed::refused(BusError::Timeout {
                topic: PLUGIN_CONFIGURATION.into(),
                timeout_ms: READ_BOUND.as_millis() as u64,
            }),
        };
        self.known().held_within(now_ns, CEILING_NS).ok_or(failed)
    }

    /// The read under way, begun by this call where none is.
    fn reading(&self, known: &mut Known, now_ns: i64) -> watch::Receiver<Outcome> {
        // One whose task ended with no outcome is not under way.
        if let Some(reading) = known.reading.as_ref().filter(|r| r.has_changed().is_ok()) {
            return reading.clone();
        }
        let (outcome, reading) = watch::channel(None);
        known.reading = Some(reading.clone());
        // Heard from here on: under the lock a change is announced under.
        let mut changes = self.changed.subscribe();
        let configuration = self.clone();
        // Its own task, so it ends whichever of its calls gives up.
        tokio::spawn(async move {
            loop {
                let read = tokio::select! {
                    biased;
                    Ok(()) = changes.changed() => continue,
                    read = configuration.read() => read,
                };
                if configuration.keep(&changes, &read, now_ns) {
                    outcome.send_replace(Some(read));
                    return;
                }
            }
        });
        reading
    }

    /// Keep what a read brought back, or that it failed, and say so; or, a
    /// change having been announced since it was asked, do neither.
    fn keep(
        &self,
        changes: &watch::Receiver<u64>,
        read: &Result<PluginConfiguration, Status>,
        now_ns: i64,
    ) -> bool {
        let mut known = self.known();
        if changes.has_changed().unwrap_or(false) {
            return false;
        }
        known.reading = None;
        match read {
            Ok(configuration) => {
                known.held = Some((configuration.clone(), now_ns));
                known.failed = None;
            }
            Err(failed) => {
                if known.held.is_some() {
                    tracing::warn!("the plugin's configuration could not be read again: {failed}");
                }
                known.failed = Some(Deadline::after(FAILED_FOR));
            }
        }
        true
    }

    async fn read(&self) -> Result<PluginConfiguration, Status> {
        let (_, payload) = self
            .bus
            .call(
                PLUGIN_CONFIGURATION,
                "meridian.v1.ReadPluginConfigurationRequest",
                ReadPluginConfigurationRequest {}.encode_to_vec(),
                None,
                Some(READ_BOUND),
            )
            .await
            .map_err(crate::typed::refused)?;
        let mut configuration =
            PluginConfiguration::decode(payload.as_slice()).map_err(|failed| {
                Status::internal(format!(
                    "the plugin's configuration did not decode: {failed}"
                ))
            })?;
        // Only this plugin's links, whatever else an answer carries.
        configuration
            .links
            .retain(|link| link.plugin_instance_id == self.instance);
        Ok(configuration)
    }

    /// Forget the configuration whenever the conductor says this plugin's
    /// changed, and wake whatever streams it.
    fn forget_on_change(&self) {
        let mut changes = self.bus.subscribe_every(PLUGIN_CONFIGURATION_CHANGED);
        let configuration = self.clone();
        let instance = self.instance.clone();
        tokio::spawn(async move {
            while let Some(delivery) = changes.recv().await {
                let changed =
                    PluginConfigurationChangedEvent::decode(&delivery.envelope.payload[..]);
                if matches!(changed, Ok(event) if event.plugin_instance_id == instance) {
                    let mut known = configuration.known();
                    known.held = None;
                    known.failed = None;
                    configuration.changed.send_modify(|seen| *seen += 1);
                }
            }
        });
    }
}

#[allow(clippy::result_large_err)]
impl Sidecar {
    pub(crate) async fn configuration(&self, now_ns: i64) -> Result<PluginConfiguration, Status> {
        self.configuration.current(now_ns).await
    }

    /// The account an external account is linked to, or empty when nobody has
    /// linked it; never a refusal. For a message about the connection rather
    /// than data recorded against the account -- a sync status -- which the
    /// dashboard shows beside an unlinked account so an administrator can
    /// tell whether it is worth linking (ruled 2026-09-28). Nothing was
    /// refused, so nothing is counted in the plugin's report.
    pub(crate) async fn linked_account_if_any(
        &self,
        external_account_id: &str,
    ) -> Result<String, Status> {
        if external_account_id.is_empty() {
            return Err(Status::invalid_argument(
                "external_account_id is required: the account as the rail knows it",
            ));
        }
        let configuration = self.configuration(self.clock.now_ns()).await?;
        Ok(configuration
            .links
            .iter()
            .find(|link| link.external_account_id == external_account_id)
            .map(|link| link.account_id.clone())
            .unwrap_or_default())
    }

    /// The account an external account is linked to (W6.4), or the refusal
    /// that names what to do: a row or a statement for an unlinked account is
    /// refused, not guessed at, and recorded once somebody links it. The
    /// refusal carries REFUSAL_REASON_EXTERNAL_ACCOUNT_NOT_LINKED, which a
    /// plugin matches rather than the words. The message it is stamped on,
    /// which the generated operations name, changes nothing: every message
    /// names its external account (W2.2).
    pub(crate) async fn linked_account(
        &self,
        _payload_type: &str,
        external_account_id: &str,
    ) -> Result<String, Status> {
        if external_account_id.is_empty() {
            return Err(Status::invalid_argument(
                "external_account_id is required: the account as the rail knows it",
            ));
        }
        let configuration = self.configuration(self.clock.now_ns()).await?;
        let linked = configuration
            .links
            .iter()
            .find(|link| link.external_account_id == external_account_id)
            .map(|link| link.account_id.clone());
        let mut unlinked = self.unlinked.lock().expect("unlinked lock poisoned");
        match linked {
            Some(account) => {
                unlinked.remove(external_account_id);
                Ok(account)
            }
            None => {
                let now = self.clock.now_ns();
                let seen = unlinked.entry(external_account_id.to_string()).or_insert(
                    crate::service::Unlinked {
                        first_seen_at_ns: now,
                        ..Default::default()
                    },
                );
                seen.refused_rows += 1;
                seen.last_seen_at_ns = now;
                drop(unlinked);
                self.changed.notify_one();
                Err(crate::typed::refused_for(
                    tonic::Code::FailedPrecondition,
                    format!(
                        "external account {external_account_id} is not linked to an account; a \
                         deployment admin links it on the plugin's admin page (W6.4), and the \
                         next statement records it"
                    ),
                    RefusalReason::ExternalAccountNotLinked,
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests;
