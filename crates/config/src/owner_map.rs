//! The owner map, served (M5 5.1; v32 item 3): `ReadOwnerMap`, which every
//! member of the conductor answers from the record, a standby among them,
//! and the tail that publishes each entry a change touched, once the change
//! commits.
//!
//! An asker is answered inside what it may see: the stores its roles send a
//! routed request to, and, of the lake's, the datasets it is entitled to.
//! What it may not see is refused before the record is read, so a refusal
//! never says whether the item is there. Where the record does not answer,
//! nor does this: UNAVAILABLE, to be asked again, never an empty map.
//!
//! What an asker may see and the map are read on one connection, in one
//! snapshot. What the pool and the database take is held to
//! [`ANSWERS_WITHIN`], a database that has gone silent is not. A position is
//! of the scope it was answered in: what a dataset or a role gained since adds is before
//! it, and is learned by a read from 0.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_bus::bus_tables::Request;
use meridian_bus::sender::{verified, Class, Verified};
use meridian_bus::{refusal_status_retrying, refusal_with_status, Bus, RefusalStatus};
use meridian_changes::owner_map::{
    self as record, After, Alone, Asked, Inside, NotRead, Page, Position, BOOK, HEADROOM,
};
use meridian_domain::v1::{
    OwnerMapChangedEvent, OwnerMapEntry, ReadOwnerMapReply, ReadOwnerMapRequest,
};
use prost::Message;

use crate::store::{Snapshot, Store};

mod whose;
pub use whose::Whose;

pub use meridian_bus::routing::READ_OWNER_MAP;

/// The lake's store name.
const LAKE: &str = "lake";

/// The lake's items every asker of the lake may see, beside its datasets:
/// its control partition, and the reserved dataset's ranges its kept state
/// is in (M5 4.4). Neither names anyone's data.
const EVERY_ASKERS: [&str; 2] = [meridian_changes::CONTROL, "kept-state"];

/// How long an asker waits before it asks a silent record again.
const ASK_AGAIN_SECONDS: u32 = 2;

/// How long an answer waits for a connection of the pool's to be free and
/// for its statements, together: for a lock, a slow read, a busy pool. Inside
/// the default deadline of the asker that waits
/// ([`meridian_bus::constants`], 5 seconds), so it is told UNAVAILABLE.
///
/// Not held to it: a database that has gone silent, its machine or the
/// network to it lost without a reset. The pool tries each idle connection
/// before it gives it out, outside its own wait, and a statement already
/// sent waits on the server. Each such wait ends by the client's own limit,
/// [`meridian_changes::DATABASE_GIVE_UP`] of 5 seconds, one after the other
/// for each idle connection tried, and holds the answer's thread meanwhile.
/// Where the server's process is stopped and its machine still
/// acknowledges, no limit of the client's ends it.
///
/// The asker is right all the same: its own deadline passes, it was told
/// nothing, so it keeps the map it holds and asks again, of any member of
/// the conductor. An answer that comes later is heard by nobody.
const ANSWERS_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

/// What a sender may see of the map.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Scope {
    stores: BTreeSet<&'static str>,
    /// The lake's datasets, or every one.
    datasets: Option<BTreeSet<String>>,
    /// The book's accounts, or every one.
    accounts: Option<BTreeSet<String>>,
}

/// The stores a request is routed to by an item of theirs, of those `sent`
/// admits.
fn routed_stores(sent: impl Fn(&Request) -> bool) -> BTreeSet<&'static str> {
    meridian_bus::bus_tables::REQUESTS
        .iter()
        .filter(|request| request.routing_key != "none" && sent(request))
        .filter_map(|request| request.queue_group)
        .collect()
}

/// What `sender` may see, as `configuration` holds it. One of the
/// deployment's own components sees each store its request rows name, every
/// dataset of the lake, and any account it looks up; the conductor itself,
/// the whole.
fn scope(configuration: &Snapshot, sender: &Verified) -> Result<Scope, String> {
    let of = |stores| Scope {
        stores,
        datasets: None,
        accounts: None,
    };
    let instance = match sender {
        Verified::Here => return Ok(of(routed_stores(|_| true))),
        Verified::Sender(sender) if sender.class == Class::Component => {
            // `dashboard-1` is the dashboard's credential.
            let component = sender
                .name
                .trim_end_matches(|c: char| c.is_ascii_digit())
                .trim_end_matches('-');
            return Ok(of(routed_stores(|request| {
                request.sender.contains(&component)
            })));
        }
        Verified::Sender(sender) => &sender.name,
        Verified::Unnamed => {
            return Err(denied("the owner map is read by a sender the broker names"))
        }
    };
    let Some(roles) = crate::archive::roles_of(configuration, instance) else {
        return Err(denied(format!(
            "{instance} is no plugin of this deployment"
        )));
    };
    let grants = &meridian_grants::broker_tables::TOPICS;
    Ok(Scope {
        stores: routed_stores(|request| {
            grants.iter().any(|row| {
                row.topic == request.topic
                    && row
                        .publisher
                        .iter()
                        .any(|who| *who == "sidecar" || roles.iter().any(|role| role == who))
            })
        }),
        datasets: Some(datasets_of(configuration, instance)),
        accounts: Some(accounts_of(configuration, instance)),
    })
}

/// The datasets `instance` may read, as the launcher grants them, and those
/// it declares itself, which it writes.
fn datasets_of(snapshot: &Snapshot, instance: &str) -> BTreeSet<String> {
    crate::data::datasets(snapshot)
        .into_iter()
        .filter(|held| {
            held.instance_id == instance
                || snapshot.entitlements.iter().any(|entitled| {
                    entitled.allowed
                        && entitled.instance_id == instance
                        && entitled.dataset == held.dataset
                })
        })
        .map(|held| held.dataset)
        .collect()
}

/// The accounts `instance` reads, as its sidecar is told them.
fn accounts_of(snapshot: &Snapshot, instance: &str) -> BTreeSet<String> {
    let mut read: BTreeSet<String> =
        meridian_access::plugin_scope(&snapshot.records, &snapshot.links, instance)
            .read
            .into_iter()
            .collect();
    read.extend(crate::connectivity::told(snapshot, instance).mapped_accounts);
    read
}

fn denied(words: impl std::fmt::Display) -> String {
    refusal_with_status(RefusalStatus::PermissionDenied, &[], words)
}

fn invalid(field: &str, words: &str) -> String {
    refusal_with_status(RefusalStatus::InvalidArgument, &[field.to_string()], words)
}

fn silent(why: &str) -> String {
    refusal_status_retrying(RefusalStatus::Unavailable, ASK_AGAIN_SECONDS, why)
}

/// `request` as the record is asked it, inside `scope`; refused where it
/// asks for what the sender may not see. Its answer fits `payload_most`, the
/// broker's largest message.
fn asked(
    request: &ReadOwnerMapRequest,
    scope: Scope,
    payload_most: usize,
) -> Result<Asked, String> {
    let (store, item, account) = (
        request.store.as_str(),
        request.item.as_str(),
        request.account_id.as_str(),
    );
    if store.is_empty() && !(item.is_empty() && account.is_empty()) {
        return Err(invalid("store", "an entry looked up alone names its store"));
    }
    if !item.is_empty() && !account.is_empty() {
        return Err(invalid("account_id", "an item or an account, never both"));
    }
    if !account.is_empty() && store != BOOK {
        return Err(invalid("store", "an account is the book's"));
    }
    if !store.is_empty() && !scope.stores.contains(store) {
        return Err(denied(format!(
            "{store}'s owner map is not this sender's to read"
        )));
    }
    // An empty map would read as "nothing is owned".
    if scope.stores.is_empty() {
        return Err(denied("no request of this sender's is routed by an owner"));
    }
    let datasets = scope.datasets.map(|mut datasets| {
        datasets.extend(EVERY_ASKERS.map(String::from));
        datasets
    });
    let alone = if !account.is_empty() {
        if scope.accounts.is_some_and(|held| !held.contains(account)) {
            return Err(denied("that account is not this sender's to read"));
        }
        Some(Alone::Account(account.to_string()))
    } else if !item.is_empty() {
        let dataset = meridian_changes::groups::dataset_of(item);
        if store == LAKE
            && datasets
                .as_ref()
                .is_some_and(|held| !held.contains(dataset))
        {
            return Err(denied("that dataset is not this sender's to read"));
        }
        Some(Alone::Item(item.to_string()))
    } else {
        None
    };
    Ok(Asked {
        stores: if store.is_empty() {
            scope.stores.iter().map(|store| store.to_string()).collect()
        } else {
            vec![store.to_string()]
        },
        datasets: datasets.map(|held| held.into_iter().collect()),
        alone,
        bytes_most: payload_most.saturating_sub(HEADROOM),
    })
}

/// Where `request` says its asker has read to: the position and the
/// generation it was read under, and its cursor, each as the answer before
/// gave them. None where the sequence is 0 with no cursor, before any change
/// of the record's, or where the cursor is of another generation than the
/// one beside it: answered whole. A cursor of another position, or that no
/// answer gave, is refused.
fn named(request: &ReadOwnerMapRequest) -> Result<Option<After>, String> {
    let position = Position {
        sequence: request.after_map_position,
        generation: request.after_generation,
    };
    if request.cursor.is_empty() {
        return Ok((position.sequence > 0).then(|| position.into()));
    }
    let Some(given) = given(&request.cursor) else {
        return Err(invalid(
            "cursor",
            "not a cursor the owner map gave: start again without one",
        ));
    };
    if given.position.sequence != position.sequence {
        return Err(invalid(
            "cursor",
            "given with another position: start again without one",
        ));
    }
    Ok((given.position.generation == position.generation).then_some(given))
}

/// The cursor of an answer complete to `position` that stopped `inside` the
/// next change. Its item stands last, so no character of one ends it.
fn cursor(position: Position, inside: &Inside) -> String {
    let Position {
        sequence,
        generation,
    } = position;
    let Inside { at, store, item } = inside;
    format!("{sequence}:{generation}:{at}:{store}:{item}")
}

/// [`cursor`] read back; none where it is not one.
fn given(cursor: &str) -> Option<After> {
    let mut parts = cursor.splitn(5, ':');
    let position = Position {
        sequence: parts.next()?.parse().ok()?,
        generation: parts.next()?.parse().ok()?,
    };
    let inside = Inside {
        at: parts.next()?.parse().ok()?,
        store: parts.next()?.into(),
        item: parts.next()?.into(),
    };
    // No item of the record's holds a NUL, nor can the record be asked one.
    (inside.at > position.sequence && !cursor.contains('\0')).then_some(After {
        position,
        inside: Some(inside),
    })
}

/// The answer to `request` from `sender`, inside `payload_most` bytes: what
/// changed after the position it names, read on by the position, the
/// generation and the cursor this one gives until an answer holds no entry.
///
/// A read answered whole for another generation, or for a position the
/// record went back from, that stops inside its first change is complete to
/// position 0, never to the one named.
pub fn answered(
    store: &dyn Store,
    sender: &Verified,
    request: &ReadOwnerMapRequest,
    payload_most: usize,
) -> Result<ReadOwnerMapReply, String> {
    let whose = Whose {
        plugin: match sender {
            Verified::Sender(sender) if sender.class != Class::Component => Some(&sender.name),
            _ => None,
        },
        account: &request.account_id,
        item: &request.item,
    };
    let Page {
        entries,
        position,
        inside,
        shapes,
    } = store.owner_map(whose, named(request)?, ANSWERS_WITHIN, &|configuration| {
        asked(request, scope(configuration, sender)?, payload_most)
    })?;
    Ok(ReadOwnerMapReply {
        entries,
        map_position: position.sequence,
        generation: position.generation,
        shapes,
        next_cursor: inside.map_or_else(String::new, |inside| cursor(position, &inside)),
    })
}

/// The refusal an asker is given where the map was not read.
pub(crate) fn unread(why: NotRead) -> String {
    match why {
        NotRead::TooLong { .. } => refusal_with_status(RefusalStatus::FailedPrecondition, &[], why),
        NotRead::Silent(_)
        | NotRead::NotRaised
        | NotRead::Behind { .. }
        | NotRead::Lost { .. }
        | NotRead::NotSeeded(_) => silent(&why.to_string()),
    }
}

struct Serving {
    bus: Arc<Bus>,
    store: Arc<dyn Store>,
}

/// Serve the owner map's read. Every member of the conductor does, from its
/// start and once: it is a read of the record and needs no Lease (M5 5.1:
/// "any member serving reads").
pub fn serve(bus: &Arc<Bus>, store: Arc<dyn Store>) {
    crate::service::answer_on(
        bus,
        &Arc::new(Serving {
            bus: Arc::clone(bus),
            store,
        }),
        READ_OWNER_MAP,
        (
            "meridian.v1.ReadOwnerMapRequest",
            "meridian.v1.ReadOwnerMapReply",
        ),
        |cx: &Serving, request: ReadOwnerMapRequest, _| {
            answered(
                cx.store.as_ref(),
                &verified(),
                &request,
                cx.bus.payload_most(READ_OWNER_MAP),
            )
        },
    );
}

/// The subject an entry's change is published on: the one place that says
/// (the CTO's ruling of 2026-12-23). Its scope, the third place, is the
/// entry's dataset as the lake's own events carry it, or its store where it
/// is of no dataset: the control partition's and kept state's go under the
/// lake. None for a dataset whose ID can't stand in a subject: it is
/// published nowhere, and learned by the read.
pub fn changed_subject(entry: &OwnerMapEntry) -> Option<String> {
    let dataset = meridian_changes::groups::dataset_of(&entry.item);
    let scope = if entry.store == LAKE && !EVERY_ASKERS.contains(&dataset) {
        dataset
    } else {
        entry.store.as_str()
    };
    let subject = format!("platform.config.{scope}.event.owner-map-changed");
    let stands = scope
        .bytes()
        .all(|b| b.is_ascii_graphic() && !matches!(b, b'.' | b'*' | b'>'));
    (stands && !scope.is_empty()).then_some(subject)
}

/// Start the owner map's tail: each entry a committed change touched,
/// published on its own subject ([`meridian_changes::owner_map::Tail`]).
/// Those subjects are bundle 32.1's: nothing in the runtime starts it before.
pub fn spawn_tail(url: String, bus: Arc<Bus>) -> std::thread::JoinHandle<()> {
    let stores = routed_stores(|_| true)
        .into_iter()
        .map(String::from)
        .collect();
    record::Tail::spawn(url, stores, move |entry| publish(&bus, entry))
}

fn publish(bus: &Bus, entry: &OwnerMapEntry) -> Result<(), String> {
    let Some(subject) = changed_subject(entry) else {
        return Ok(());
    };
    let event = OwnerMapChangedEvent {
        entry: Some(entry.clone()),
    };
    bus.publish(
        &subject,
        "meridian.v1.OwnerMapChangedEvent",
        event.encode_to_vec(),
        None,
        None,
    )
    .map(|_| ())
    .map_err(|failed| failed.to_string())
}

#[cfg(test)]
#[path = "owner_map/tests.rs"]
mod tests;
