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
/// tickets the reader may see.
pub async fn shown(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    notices: Vec<InboxNotice>,
    visible: &BTreeMap<String, Ticket>,
) -> Inbox {
    let mut inbox = Inbox::default();
    for notice in notices {
        match notice {
            InboxNotice::Ticket(n) => {
                if let Some(t) = visible.get(&n.ticket_id) {
                    inbox.tickets.push((n, t.clone()));
                }
            }
            InboxNotice::ServiceAccount(n) => {
                if owns(app, &n.service_account_id, &reader.subject).await {
                    inbox.service_accounts.push(n);
                }
            }
            InboxNotice::Prepared(n) => {
                if prepared_shown(app, records, reader, place, &n.prepared_call_id).await {
                    inbox.prepared.push(n);
                }
            }
            InboxNotice::Episode(n) => {
                if episode_shown(records, reader, &n.plugin_instance_id) {
                    inbox.episodes.push(n);
                }
            }
        }
    }
    inbox
}

/// Whether `subject` owns the service account now.
async fn owns(app: &Admin, service_account_id: &str, subject: &str) -> bool {
    matches!(
        app.service_accounts.account(service_account_id).await,
        Ok(Some(account)) if account.owner_subject == subject
    )
}

/// Whether the reader is shown the prepared change now: one prepared
/// through this delegation, or one shown to the person.
async fn prepared_shown(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    prepared_call_id: &str,
) -> bool {
    let Ok(Some(kept)) = app.prepared.get(prepared_call_id).await else {
        return false;
    };
    if !place.is_empty() && kept.through_delegation == place {
        return true;
    }
    match crate::prepared::resolve_kept(app, &kept, records).await {
        Some(act) => {
            let eyes = app.prepared.eyes(app, &act, &kept).await;
            crate::prepared::Prepared::shown_to(app, records, &act, &kept, eyes)
                .contains(&reader.subject)
        }
        None => kept.preparer_subject == reader.subject,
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
