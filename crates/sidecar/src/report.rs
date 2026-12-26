//! The sidecar reports its plugin (W4.8).
//!
//! What the sidecar knows of its plugin, on the bus for the conductor and the
//! dashboard: registered or not, healthy or not with the plugin's own reason,
//! when it last said so, the contract version it registered with, the grants
//! it was refused, and the settings and the interface it declared -- which is
//! how the conductor learns what a settings form holds and which of it is
//! secret, and the dashboard which admin pages to show as tabs -- and the
//! figures of its last accepted heartbeat, which the dashboard draws on its
//! Summary (W4.5, W6.9). The sidecar
//! speaks for the plugin because it is the one that sees refusals and silence,
//! which the plugin cannot report about itself.
//!
//! A plugin missing a required setting it declared is reported unhealthy with
//! that reason, whatever it says of itself (W4.7). Beside the report, the
//! external accounts it sent rows for that nobody has linked, which the
//! dashboard counts on the plugin's health (W4.8, W6.10).
//!
//! Sent when the sidecar starts, whenever the plugin registers or leaves or
//! its configuration changes, and every 30 seconds between. The first is what makes a plugin known to the
//! conductor before anybody grants a person access to it: an access group
//! naming a plugin that has never reported is refused, since what it carries
//! is unknown.
//!
//! One sent before the conductor has answered this sidecar once may have gone
//! to nobody, a conductor started after it hearing none, so the conductor is
//! asked every few seconds and the report sent again once it answers. One the
//! sidecar's own bus did not send is tried again as soon, a few times.

use std::sync::Arc;
use std::time::Duration;

use meridian_domain::v1::{PluginReport, UnlinkedExternalAccount, UnlinkedExternalAccountsEvent};
use prost::Message;

use crate::service::Sidecar;

pub const PLUGIN_REPORT: &str = "platform.deployment.event.plugin-reported";
pub const UNLINKED_EXTERNAL_ACCOUNTS: &str =
    "platform.config.event.unlinked-external-accounts-reported";
const EVERY: Duration = Duration::from_secs(30);
/// How long after a report that was not sent, or that the conductor may not
/// have been there for, it is looked at again.
const AGAIN: Duration = Duration::from_secs(2);
/// The most reports sent [`AGAIN`] after one not sent, before the next waits
/// [`EVERY`].
const AGAIN_AT_MOST: u32 = 5;
/// Core's figure on a connectivity plugin's admin view (W11.13).
pub(crate) const UNPLACED_LABEL: &str = "Unplaced facts";
/// The book's read of its records, and the book it keeps the facts naming no
/// account in (meridian_bor::store::NO_ACCOUNT), which a core reader names.
const LIST_ORDERS: &str = "platform.book.query.list-orders";
const NO_ACCOUNT: &str = "~unplaced";
/// The most a page of that read holds (ListOrdersRequest.page_size).
const PAGE: i32 = 500;

impl Sidecar {
    /// Count a refused grant and keep its reason.
    pub(crate) fn note_refusal(&self, reason: &str) {
        let mut refusals = self.refusals.lock().expect("refusal lock poisoned");
        refusals.0 += 1;
        refusals.1 = reason.to_string();
        drop(refusals);
        // And in a live instance's events, where whoever is developing it is
        // watching for exactly this.
        if let Some(live) = self.live.get() {
            live.refused(reason);
        }
    }

    /// The report, with the plugin unhealthy while a required setting it
    /// declared has no value.
    pub(crate) async fn report_now(&self, now_ns: i64) -> PluginReport {
        // A connectivity plugin's unplaced facts, counted from the book, so
        // the count survives a restart and drops as a later record places
        // one; kept as it was while the book does not answer.
        if self
            .identity
            .roles
            .iter()
            .any(|role| role == "connectivity")
        {
            match self.unplaced_in_the_book().await {
                Ok(count) => self
                    .unplaced
                    .store(count, std::sync::atomic::Ordering::Relaxed),
                Err(failed) => {
                    tracing::debug!(%failed, "the unplaced facts were not counted from the book")
                }
            }
        }
        let mut report = self.report(now_ns);
        let missing = self.missing_settings().await;
        if report.registered && !missing.is_empty() {
            report.healthy = false;
            report.health_detail = match missing.as_slice() {
                [one] => format!("required setting {one} is not set"),
                many => format!("required settings {} are not set", many.join(", ")),
            };
        }
        report
    }

    /// The venue facts this plugin sent that the book keeps naming no
    /// account and nothing has placed since (W11.13): its book of no
    /// account, which the book answers a plugin with its own facts of alone,
    /// every page, one with none too.
    async fn unplaced_in_the_book(&self) -> Result<u64, String> {
        let mut count = 0u64;
        let mut cursor = String::new();
        loop {
            let (_, payload) = self
                .bus
                .call(
                    LIST_ORDERS,
                    "meridian.v1.ListOrdersRequest",
                    meridian_domain::v1::ListOrdersRequest {
                        account_id: NO_ACCOUNT.into(),
                        page_size: PAGE,
                        cursor: cursor.clone(),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                    None,
                    Some(Duration::from_secs(5)),
                )
                .await
                .map_err(|failed| failed.to_string())?;
            let page = meridian_domain::v1::ListOrdersReply::decode(payload.as_slice())
                .map_err(|failed| failed.to_string())?;
            count += page
                .unplaced_facts
                .iter()
                .filter(|fact| {
                    fact.account_id.is_empty()
                        && fact.placed_by.is_none()
                        && fact
                            .raw_record
                            .as_ref()
                            .is_some_and(|raw| raw.instance_id == self.identity.instance_id)
                })
                .count() as u64;
            if page.next_cursor.is_empty() {
                return Ok(count);
            }
            cursor = page.next_cursor;
        }
    }

    /// The plugin's figures, and core's count of its venue facts kept
    /// unplaced for want of a mapped venue account code (contract v22,
    /// W11.13), drawn beside them on its admin view where there are any.
    fn with_unplaced(
        &self,
        mut figures: Vec<meridian_pb::v1::PluginFigure>,
    ) -> Vec<meridian_pb::v1::PluginFigure> {
        let unplaced = self.unplaced.load(std::sync::atomic::Ordering::Relaxed);
        if unplaced > 0 {
            figures.push(meridian_pb::v1::PluginFigure {
                label: UNPLACED_LABEL.into(),
                value: Some(meridian_pb::v1::plugin_figure::Value::Count(
                    i64::try_from(unplaced).unwrap_or(i64::MAX),
                )),
                state: meridian_pb::v1::FigureState::Warn as i32,
                why: "facts from the venue naming a venue account code no ems mapped on this \
                      plugin, kept with no account and not placed since"
                    .into(),
                ..Default::default()
            });
        }
        figures
    }

    /// The external accounts refused for want of a link, if any.
    pub(crate) fn unlinked_now(&self) -> Option<UnlinkedExternalAccountsEvent> {
        let unlinked = self.unlinked.lock().expect("unlinked lock poisoned");
        (!unlinked.is_empty()).then(|| UnlinkedExternalAccountsEvent {
            plugin_instance_id: self.identity.instance_id.clone(),
            accounts: unlinked
                .iter()
                .map(|(external_account_id, seen)| UnlinkedExternalAccount {
                    external_account_id: external_account_id.clone(),
                    refused_rows: seen.refused_rows,
                    first_seen_at_ns: seen.first_seen_at_ns,
                    last_seen_at_ns: seen.last_seen_at_ns,
                })
                .collect(),
        })
    }

    /// What the sidecar would say about its plugin now, from what it has
    /// seen; the settings it asks the configuration for are added by
    /// `report_now`.
    pub fn report(&self, now_ns: i64) -> PluginReport {
        let (refused_grants, last_refusal_reason) =
            self.refusals.lock().expect("refusal lock poisoned").clone();
        let registration = self.registration().filter(|r| !r.departed);
        let (daily_operations, daily_requests) = self.daily.seven(now_ns);
        PluginReport {
            plugin_instance_id: self.identity.instance_id.clone(),
            roles: self.identity.roles.clone(),
            registered: registration.is_some(),
            healthy: registration.as_ref().is_some_and(|r| r.healthy),
            health_detail: registration
                .as_ref()
                .map(|r| r.health_detail.clone())
                .unwrap_or_default(),
            last_heartbeat_at_ns: registration
                .as_ref()
                .map(|r| r.last_heartbeat_ns)
                .unwrap_or_default(),
            contract_version: registration
                .as_ref()
                .map(|r| r.contract_version.clone())
                .unwrap_or_default(),
            refused_grants,
            last_refusal_reason,
            reported_at_ns: now_ns,
            // The shard this pod holds, where it holds one (item 30): each
            // shard keeps its own storage, so the instance's `stored` is the
            // sum of its shards' reports.
            shard: self.shards.as_ref().map_or(0, |shards| shards.mine()),
            // What it declared, for the conductor to check a setting against
            // and tell a secret by (W6.11). Declarations, never values.
            declared_settings: registration
                .as_ref()
                .map(|r| r.settings.clone())
                .unwrap_or_default(),
            // Its admin pages among them, which the dashboard's admin view of
            // the instance shows as tabs (W6.9).
            declared_interface: registration.as_ref().and_then(|r| r.interface.clone()),
            // The figures of its last accepted heartbeat (W4.5), drawn on its
            // Summary below core's own status; none while it is not
            // registered or after a refused heartbeat.
            figures: registration
                .as_ref()
                .map(|r| self.with_unplaced(r.figures.clone()))
                .unwrap_or_default(),
            // The declaration it registered with, and how often it saw each
            // name it does not carry (W4.5, W4.8, contract v11): names and
            // counts, never a value, and the conductor carries neither on.
            declaration: registration.as_ref().and_then(|r| r.declaration.clone()),
            not_carried_seen: registration
                .as_ref()
                .map(|r| r.not_carried_seen.clone())
                .unwrap_or_default(),
            // What each kind of raw record holds in storage, as its last
            // accepted heartbeat said (W4.5, W4.8, contract v16): a count
            // and a span per kind, never a record.
            stored: registration
                .as_ref()
                .map(|r| r.stored.clone())
                .unwrap_or_default(),
            // The model tokens its last accepted heartbeat counted (W4.5,
            // contract v26, item 191): counts, never a prompt or an answer,
            // shown on its Summary and never sent to the platform.
            model_tokens: registration
                .as_ref()
                .map(|r| r.model_tokens.clone())
                .unwrap_or_default(),
            // The tools it declared and this sidecar admitted, and a sentence
            // for each refused (W4.1, W4.8, contract v12): the dashboard's
            // catalogue for /mcp, and the Summary's.
            declared_tools: registration
                .as_ref()
                .map(|r| r.tools.clone())
                .unwrap_or_default(),
            tool_refusals: registration
                .as_ref()
                .map(|r| r.tool_refusals.clone())
                .unwrap_or_default(),
            // What it carried per UTC day (W5.19, contract v25): counts only.
            daily_operations,
            daily_requests,
        }
    }
}

impl Sidecar {
    /// Whether the conductor serves, by its answer to a read of the
    /// configuration, which it serves where it hears reports. A refusal is an
    /// answer; nothing serving the read, or no answer in time, is none.
    async fn conductor_answers(&self) -> bool {
        match self.configuration(self.clock.now_ns()).await {
            Ok(_) => true,
            Err(failed) => !matches!(
                failed.code(),
                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
            ),
        }
    }
}

/// For as long as the process runs. A report that cannot be published is
/// logged at debug and the next one tried: the plugin still runs, and the
/// conductor shows an age rather than inferring failure from one silence.
pub async fn report_forever(sidecar: Arc<Sidecar>) {
    if sidecar.identity.instance_id.is_empty() {
        return;
    }
    let mut configuration = sidecar.configuration.changes();
    let mut answered = false;
    let mut tries = AGAIN_AT_MOST;
    loop {
        // Asked before the report, so one sent after an answer is heard; not
        // asked again once answered.
        answered = answered || sidecar.conductor_answers().await;
        let mut sent = true;
        let report = sidecar.report_now(sidecar.clock.now_ns()).await;
        if let Err(failed) = sidecar.bus.publish(
            PLUGIN_REPORT,
            "meridian.v1.PluginReport",
            report.encode_to_vec(),
            None,
            None,
        ) {
            tracing::debug!(%failed, "the plugin report was not published");
            sent = false;
        }
        if let Some(unlinked) = sidecar.unlinked_now() {
            if let Err(failed) = sidecar.bus.publish(
                UNLINKED_EXTERNAL_ACCOUNTS,
                "meridian.v1.UnlinkedExternalAccountsEvent",
                unlinked.encode_to_vec(),
                None,
                None,
            ) {
                tracing::debug!(%failed, "the unlinked external accounts were not published");
            }
        }
        if sent {
            tries = AGAIN_AT_MOST;
        }
        let again = async {
            meridian_clock::wait(AGAIN).await;
            while !answered && !sidecar.conductor_answers().await {
                meridian_clock::wait(AGAIN).await;
            }
        };
        tokio::select! {
            _ = tokio::time::sleep(EVERY) => {}
            () = again, if !answered || (!sent && tries > 0) => {
                tries = tries.saturating_sub(1);
            }
            _ = sidecar.changed.notified() => {}
            _ = configuration.changed() => {}
        }
    }
}

#[cfg(test)]
mod tests;
