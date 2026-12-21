//! What of a person's new notices one reader is shown: each kind cut by its
//! own rule, as access stands at the read (the dashboard event stream spec,
//! sections 5.3, 5.7 and 5.10). A ticket's, to the tickets the reader may
//! see; an episode's -- a latency or backlog episode, a component's or a
//! plugin's health -- to those who administer the plugin now, or a linked
//! `ems`, and a core component's or a dataset's gap to the deployment
//! admins, as each was told; a prepared change's, to its own preparer and
//! to whoever may make its act now; a service account's, to its owner now.
//! Through a delegation, what the delegation reaches: its access is
//! narrowed already. A notice cut is passed over: the reader's place is
//! past it.

use std::collections::BTreeMap;

use meridian_domain::v1::AccessRecords;

use super::store::InboxNotice;
use super::{Inbox, Reader, Ticket};
use crate::admin::Admin;
use crate::delegation::Covers;

/// `notices`, read for `reader` at `place` (a delegation's ID, or empty for
/// the person's pages), cut to what the reader is shown; `visible`, the
/// tickets the reader may see. With how many of them, from the first, were
/// decided: the reader's place passes those alone. A notice that cannot be
/// decided now -- a store not answering, a plugin's act unknown while it
/// may yet be heard -- ends them before it; and so does one cut that is
/// newer than the records it was cut by, which another copy of the
/// dashboard may have filed by records this one has not read yet (the
/// re-review of C1 part 3's fixes, N7): it is decided again at a read after
/// the records are. Newer by [`STAMPS_APART_NS`]: the records' stamp is the
/// conductor's clock and the notice's the filing replica's (the third
/// review of C1 part 3, F3). Through a delegation, one its own scope cuts
/// is passed at once, whatever its stamp ([`beyond`]; the fourth review,
/// G1).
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
    // The delegation's own scope, read once where a notice needs it.
    let mut scope = None;
    for notice in notices {
        let changed_ns = changed_ns(&notice);
        let (shown, about) = match &notice {
            InboxNotice::Ticket(n) => (Some(visible.contains_key(&n.ticket_id)), None),
            InboxNotice::ServiceAccount(n) => (
                owns(app, &n.service_account_id, &reader.subject).await,
                None,
            ),
            InboxNotice::Prepared(n) => {
                prepared_shown(app, records, reader, place, &n.prepared_call_id).await
            }
            InboxNotice::Episode(n) => (
                Some(episode_shown(records, reader, &n.plugin_instance_id)),
                Some(About::Episode),
            ),
        };
        let near = changed_ns > records.read_at_ns.saturating_sub(STAMPS_APART_NS);
        match shown {
            None => break,
            Some(false) if near && !beyond(app, place, &mut scope, about.as_ref()).await => break,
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

/// How far a notice's stamp may sit from the stamp of records read after
/// it: the snapshot the conductor answers may be up to a second older than
/// its answer (`meridian_config::shared::FRESH_FOR`), and one replica's
/// clock may step by up to 40 s (the dashboard event stream spec, section
/// 6). A cut notice is passed for good only when it is older than the
/// records' stamp by more than this; a nearer one holds the place until
/// records read later decide it. A clock further out than section 6's
/// bound is outside the fault model: a notice it stamps may be passed
/// before records that would show it are read.
///
/// Through a delegation, a notice its own scope cuts is not held: no later
/// records show it there ([`beyond`]; the fourth review of C1 part 3, G1).
/// That scope is read from the delegation's row after the notices, so the
/// read sees every renewal committed before a notice it returns; it widens
/// only by a renewal or the rows' one rewrite at contract v15, each its own
/// record, and a row not yet rewritten is taken as reaching its plugin.
/// Where a cut could still be undone by the records -- a plugin the reader
/// may yet hold, a link to an `ems` it administers -- the margin holds.
///
/// The hold delays what is behind such a notice by up to this margin plus
/// the records' age. The stream's page delivery must not take its bound
/// (the dashboard event stream spec, section 7, condition 3) through it.
pub const STAMPS_APART_NS: i64 = 41_000_000_000;

/// What a notice is about, where a delegation's own scope can cut it.
enum About {
    /// A plugin's or a core component's episode: told to who administers
    /// it, a linked `ems`'s admins, or the deployment admins.
    Episode,
    /// A prepared change on a plugin's act: told to who holds anything on
    /// it.
    Act(String),
}

/// Whether, through a delegation (`place`), the delegation's own scope
/// cuts a notice about `about`, so that no later records show it there:
/// an act on a plugin its rows do not name, or any episode where it names
/// no plugin to administer and not the deployment admin's capabilities.
/// False at the person's pages, for a notice of another kind, and where
/// the delegation cannot be read now.
async fn beyond(
    app: &Admin,
    place: &str,
    scope: &mut Option<Option<Covers>>,
    about: Option<&About>,
) -> bool {
    let Some(about) = about else {
        return false;
    };
    if place.is_empty() {
        return false;
    }
    if scope.is_none() {
        let read = app.delegations.delegation(place).await;
        *scope = Some(read.ok().flatten().map(|delegation| delegation.covers));
    }
    let Some(Some(covers)) = scope.as_ref() else {
        return false;
    };
    if covers.everything {
        return false;
    }
    match about {
        About::Act(instance) => {
            !instance.is_empty()
                && !covers.plugins.iter().any(|(on, _, _)| on == instance)
                && !covers.unmatched.iter().any(|(on, _)| on == instance)
        }
        About::Episode => {
            !covers.deployment_admin
                && !covers.plugins.iter().any(|(_, _, level)| level == "admin")
                && !covers.unmatched.iter().any(|(_, level)| level == "admin")
        }
    }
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

/// Whether the reader is shown a notice of the prepared change now, with
/// the plugin its act is on: one prepared through this delegation; at the person's pages, one they
/// prepared; one a service account they own prepared, through a delegation
/// where it reaches the plugin; or one whose act
/// the reader may make now, as access stands (the dashboard event stream
/// spec, section 5.3). Not by the change's state: whoever was told of it
/// is told of it as it settles, while they may still make its act (the
/// re-review of C1 part 3's fixes, N2). None where it cannot be told now:
/// the store not answering, or a plugin's act unknown while it may yet be
/// heard -- a plugin the conductor knows, within the grace after this
/// replica began hearing reports. Past it, or for a plugin the conductor
/// no longer knows, it is decided with what is known: the reader was told
/// of the change, so is shown it where their access as it stands holds
/// anything on the plugin -- through a delegation, where the delegation's
/// access does -- and nothing is held past the grace (the third review of
/// C1 part 3, F1; the fourth, G5).
async fn prepared_shown(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    prepared_call_id: &str,
) -> (Option<bool>, Option<About>) {
    let kept = match app.prepared.get(prepared_call_id).await {
        Ok(Some(kept)) => kept,
        Ok(None) => return (Some(false), None),
        Err(_) => return (None, None),
    };
    let about = Some(About::Act(kept.instance.clone()));
    (shown_now(app, records, reader, place, &kept).await, about)
}

/// [`prepared_shown`], of the change as kept.
async fn shown_now(
    app: &Admin,
    records: &AccessRecords,
    reader: &Reader,
    place: &str,
    kept: &crate::prepared::store::Kept,
) -> Option<bool> {
    let own = if place.is_empty() {
        kept.preparer_subject == reader.subject
    } else {
        kept.through_delegation == place
    };
    // A service account's change, to its owner: through a delegation, only
    // where the delegation reaches the plugin (section 5.7; the third
    // review of C1 part 3, F12). Otherwise as anyone's, below.
    let owner = app.service_accounts.owner_of(&kept.preparer_subject);
    let owns = owner.as_deref() == Some(reader.subject.as_str())
        && (!reader.through_delegation
            || (!kept.instance.is_empty() && reader.access.held(&kept.instance).holds_any()));
    if own || owns {
        return Some(true);
    }
    match crate::prepared::resolve_kept(app, kept, records).await {
        Some(act) => Some(crate::prepared::Prepared::may_make_with(
            app,
            &act,
            kept,
            &reader.access,
        )),
        None if kept.instance.is_empty() || app.health.view().contains_key(&kept.instance) => {
            Some(false)
        }
        None if known(records, &kept.instance) && app.health.may_yet_hear(app.clock.now_ns()) => {
            None
        }
        None => Some(reader.access.held(&kept.instance).holds_any()),
    }
}

/// Whether the conductor knows `instance` as a plugin, as `records` say.
fn known(records: &AccessRecords, instance: &str) -> bool {
    records
        .known_plugins
        .iter()
        .any(|held| held.plugin_instance_id == instance)
}

/// Whether the reader is told of an episode on `instance` now: a plugin's
/// to its admins, a connectivity plugin's linked to an `ems` to that `ems`'s
/// too; anything else -- a core component's, the lake's gaps -- to the
/// deployment admins.
fn episode_shown(records: &AccessRecords, reader: &Reader, instance: &str) -> bool {
    if !known(records, instance) {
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
