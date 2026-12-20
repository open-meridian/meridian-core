//! What of a person's new notices one reader is shown: each kind cut by its
//! own rule, as access stands at the read (the dashboard event stream spec,
//! sections 5.3, 5.7 and 5.10). A ticket's, to the tickets the reader may
//! see; an episode's -- a latency or backlog episode, a component's or a
//! plugin's health -- to those who administer the plugin now, or a linked
//! `ems`, and a core component's or a dataset's gap to the deployment
//! admins, as each was told; a prepared change's, to those it is shown to
//! now, as `dashboard__read_prepared` reads it; a service account's, to its
//! owner now. Through a delegation, what the delegation reaches: its access
//! is narrowed already. A notice cut is passed over: the reader's place is
//! past it.

use std::collections::BTreeMap;

use meridian_domain::v1::AccessRecords;

use super::store::InboxNotice;
use super::{Inbox, Reader, Ticket};
use crate::admin::Admin;

/// `notices`, read for `reader` at `place` (a delegation's ID, or empty for
/// the person's pages), cut to what the reader is shown; `visible`, the
/// tickets the reader may see. With how many of them, from the first, were
/// decided: the reader's place passes those alone. A notice that cannot be
/// decided now -- a store not answering, a plugin's act unknown while it
/// reports no health -- ends them before it; and so does one cut that is
/// newer than the records it was cut by, which another copy of the
/// dashboard may have filed by records this one has not read yet (the
/// re-review of C1 part 3's fixes, N7): it is decided again at a read after
/// the records are.
pub async fn shown(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    notices: Vec<InboxNotice>,
    visible: &BTreeMap<String, Ticket>,
) -> (Inbox, usize) {
    let mut inbox = Inbox::default();
    let mut decided = 0;
    for notice in notices {
        let changed_ns = changed_ns(&notice);
        let shown = match &notice {
            InboxNotice::Ticket(n) => Some(visible.contains_key(&n.ticket_id)),
            InboxNotice::ServiceAccount(n) => {
                owns(app, &n.service_account_id, &reader.subject).await
            }
            InboxNotice::Prepared(n) => {
                prepared_shown(app, records, reader, place, &n.prepared_call_id).await
            }
            InboxNotice::Episode(n) => Some(episode_shown(records, reader, &n.plugin_instance_id)),
        };
        match shown {
            None => break,
            Some(false) if changed_ns > records.read_at_ns => break,
            Some(false) => {}
            Some(true) => match notice {
                InboxNotice::Ticket(n) => {
                    let ticket = visible[&n.ticket_id].clone();
                    inbox.tickets.push((n, ticket));
                }
                InboxNotice::ServiceAccount(n) => inbox.service_accounts.push(n),
                InboxNotice::Prepared(n) => inbox.prepared.push(n),
                InboxNotice::Episode(n) => inbox.episodes.push(n),
            },
        }
        decided += 1;
    }
    (inbox, decided)
}

/// When the notice was filed, by the clock of the dashboard that filed it.
fn changed_ns(notice: &InboxNotice) -> i64 {
    match notice {
        InboxNotice::Ticket(n) => n.changed_ns,
        InboxNotice::ServiceAccount(n) => n.changed_ns,
        InboxNotice::Prepared(n) => n.changed_ns,
        InboxNotice::Episode(n) => n.changed_ns,
    }
}

/// Whether `subject` owns the service account now; none where the store
/// does not answer.
async fn owns(app: &Admin, service_account_id: &str, subject: &str) -> Option<bool> {
    match app.service_accounts.account(service_account_id).await {
        Ok(account) => Some(account.is_some_and(|account| account.owner_subject == subject)),
        Err(_) => None,
    }
}

/// Whether the reader is shown the prepared change now: one prepared
/// through this delegation, or one shown to the person. None where it
/// cannot be told now: the store not answering, or a plugin's act unknown
/// while the plugin reports no health.
async fn prepared_shown(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    prepared_call_id: &str,
) -> Option<bool> {
    let kept = match app.prepared.get(prepared_call_id).await {
        Ok(Some(kept)) => kept,
        Ok(None) => return Some(false),
        Err(_) => return None,
    };
    if !place.is_empty() && kept.through_delegation == place {
        return Some(true);
    }
    match crate::prepared::resolve_kept(app, &kept, records).await {
        Some(act) => {
            let eyes = app.prepared.eyes(app, &act, &kept).await;
            Some(
                crate::prepared::Prepared::shown_to(app, records, &act, &kept, eyes)
                    .contains(&reader.subject),
            )
        }
        None if !kept.instance.is_empty() && !app.health.view().contains_key(&kept.instance) => {
            None
        }
        None => Some(kept.preparer_subject == reader.subject),
    }
}

/// Whether the reader is told of an episode on `instance` now: a plugin's
/// to its admins, a connectivity plugin's linked to an `ems` to that `ems`'s
/// too; anything else -- a core component's, the lake's gaps -- to the
/// deployment admins.
fn episode_shown(records: &AccessRecords, reader: &Reader, instance: &str) -> bool {
    let a_plugin = records
        .known_plugins
        .iter()
        .any(|held| held.plugin_instance_id == instance);
    if !a_plugin {
        return reader.access.deployment_admin;
    }
    reader.access.administers(instance)
        || records
            .connectivity_links
            .iter()
            .filter(|link| link.connectivity_instance_id == instance)
            .any(|link| {
                !link.ems_instance_id.is_empty() && reader.access.administers(&link.ems_instance_id)
            })
}
