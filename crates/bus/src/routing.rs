//! The asker's routing (M5 sections 4.1, 4.2, 5.1, 5.2, 5.4): one module,
//! the same for every asker's bus, a sidecar's and a component's.
//!
//! - **The subject.** A request subject is its topic with two tokens the
//!   bus adds, `.<sender>.<owner>`: six tokens always (4.1). The sender is
//!   the bus's own name; the owner is copied from the owner map, and `any`
//!   is the only value an asker writes itself (4.2).
//! - **The owner map** ([`OwnerMap`]): an entry per item, corrected only
//!   upward by token (5.1). Operational state, overwritten in place.
//! - **The routing key** ([`Key`]): each request row's, from the generated
//!   [`crate::bus_tables::REQUESTS`], read as one of M5 5.2's four forms.
//! - **The retry rule** ([`Retry`]): one re-route; a lower named token
//!   changes nothing; "no responders" held at [`HOLD_EVERY`] to the deadline
//!   less [`crate::constants::ANSWER_BACK`], not counted; no answer is "not
//!   known" (5.4).

use std::collections::{BTreeMap, HashMap};
use std::sync::RwLock;
use std::time::Duration;

use meridian_domain::v1::OwnerMapEntry;
use meridian_pb::v1::{OwnershipFacts, RoutedToken};

use crate::bus_tables::REQUESTS;

pub mod asked;
mod items;
pub mod range;
mod reading;
pub use items::items_of;
pub use reading::{LookedUp, OwnerMapReader, ReadPosition, Unread, READ_OWNER_MAP};

/// The owner value every member of a component serves: a request about no
/// owned item (4.2).
pub const ANY: &str = "any";

/// The longest an owner segment may be (4.2).
pub const OWNER_MOST: usize = 32;

/// How often a request whose owner nobody serves right now is asked again
/// (5.4, "no responders"), until its deadline less `ANSWER_BACK`: the fixed
/// product-constant interval 5.4 names, no setting (1047). 250 ms, the same
/// as `ANSWER_BACK`: a hold asks at most four times a second, and a wake on
/// a map change asks sooner (ruled 2026-12-14, part 2a's question 1).
pub const HOLD_EVERY: Duration = Duration::from_millis(250);

/// The longest a request waits for its account's lookup, or for the map's
/// read before its re-send (5.4), and never more than half of what its
/// deadline leaves; it is then asked of `any` (5.1), or sent again to what
/// the map names as it is. A
/// product constant, no setting: equal to `ANSWERS_WITHIN` in
/// `crates/changes`, what a silent record is given, which this crate does not
/// depend on.
pub const LOOK_UP_WITHIN: Duration = Duration::from_millis(750);

/// Writer group `n`'s writer: writes, and reads that must see its own acts.
pub fn writer(group: u32) -> String {
    format!("g{group}")
}

/// Any member serving reads from writer group `n`'s database.
pub fn readers(group: u32) -> String {
    format!("r{group}")
}

/// Whether `segment` may stand as an owner segment: `[a-z0-9-]`, one to
/// [`OWNER_MOST`] characters (4.2).
pub fn is_owner(segment: &str) -> bool {
    !segment.is_empty()
        && segment.len() <= OWNER_MOST
        && segment
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Whether `segment` may stand as a sender: one token, no dots, no
/// wildcard (4.1).
pub fn is_sender(segment: &str) -> bool {
    !segment.is_empty()
        && segment
            .bytes()
            .all(|b| b.is_ascii_graphic() && !matches!(b, b'.' | b'*' | b'>'))
}

/// The internal request rows that take both tail tokens (4.3): a store's
/// change-log read, a store's shard raise, the lake's hand-on
/// ([`crate::owners::INTERNAL_RECORD`], until A2), a booking's child entries
/// (`command`, which nothing sends in v32), and the readers' row, which
/// nothing sends or serves and contract 32.1 takes away with its grant.
// INTERIM(v32): the row of the reads a lake reader handed on, `read-from-writer`, is listed though nothing sends or serves it, until contract 32.1 takes it away with its grant.
const INTERNAL_REQUESTS: [&str; 5] = [
    "read-changes",
    "raise-shard",
    "command",
    "record",
    "read-from-writer",
];

/// Whether a request on `topic` takes the tail (4.1, 4.3): a command or a
/// query, `platform.<domain>.<kind>.<action>`, and the internal request
/// rows that take both segments. Every other row keeps its subject as it is
/// (an event; `standing.{member}` until its part).
pub fn takes_tail(topic: &str) -> bool {
    let segments: Vec<&str> = topic.split('.').collect();
    match segments.as_slice() {
        ["platform", _, "command" | "query", _] => true,
        ["platform", _, "internal", action] => INTERNAL_REQUESTS.contains(action),
        _ => false,
    }
}

/// The topic a contract row's request is asked on, where it takes the tail
/// (4.1, 4.3): the row itself, or the row less its own last token where
/// that token addressed its writer group, now the owner segment
/// (`raise-shard.{group}`, its table's `raise-shard.*`). None for a row
/// that keeps its subject.
pub fn request_row(row: &str) -> Option<&str> {
    if takes_tail(row) {
        return Some(row);
    }
    row.strip_suffix(".*").filter(|topic| takes_tail(topic))
}

/// The subject a request on `topic` is sent on: six tokens,
/// `<topic>.<sender>.<owner>`, where its topic takes the tail; its topic
/// otherwise. Refused where either segment could not stand.
pub fn request_subject(topic: &str, sender: &str, owner: &str) -> Result<String, String> {
    if !takes_tail(topic) {
        return Ok(topic.to_string());
    }
    if !is_sender(sender) {
        return Err(format!("{sender:?} cannot stand as a sender segment"));
    }
    if !is_owner(owner) {
        return Err(format!("{owner:?} cannot stand as an owner segment"));
    }
    Ok(format!("{topic}.{sender}.{owner}"))
}

/// The subject a member serves `topic` on for the owner value `owner`:
/// every sender, that owner (4.2); its topic where it takes no tail.
// INTERIM(v32): a member reads a request's sender segment, reply subject and class (M5 3.4 steps 1, 3 and 4) but not yet that its envelope agrees, its core-only fields or its stamped fields (steps 2, 5 and 6), so its scope is still taken from what the envelope says rather than the credential that published it, until B3 part 2 places them (the sender, then its grant, then ownership); B2 and B3 reach main with no release and no dev upgrade between (Q2, condition 4)
pub fn served_subject(topic: &str, owner: &str) -> String {
    if takes_tail(topic) {
        format!("{topic}.*.{owner}")
    } else {
        topic.to_string()
    }
}

/// An ownership token: `generation` then `epoch`, compared in that order
/// (M2 3.1). Both 0 is no token.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token {
    pub generation: u32,
    pub epoch: u64,
}

impl Token {
    pub fn new(generation: u32, epoch: u64) -> Self {
        Self { generation, epoch }
    }

    pub fn is_none(&self) -> bool {
        self.generation == 0 && self.epoch == 0
    }

    /// The token as it is stamped on a request for `item` (M2 section 5
    /// rule 2): `routed_tokens`.
    pub fn routed(&self, item: &str) -> RoutedToken {
        RoutedToken {
            generation: self.generation,
            epoch: self.epoch,
            item: item.to_string(),
        }
    }
}

/// One item's owner, as the map holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    /// Its owner segment, copied from the record: `g<n>`.
    pub segment: String,
    /// The segment a read without the writer's own acts is addressed to, as
    /// its entry names it: `r<n>`. Empty where none does, a refusal's facts
    /// among them.
    pub read_segment: String,
    pub token: Token,
    /// The map position this entry was read at.
    pub map_position: u64,
}

/// What [`OwnerMap::correct`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Corrected {
    /// Taken: the entry was absent, or its token below the one named.
    Raised,
    /// Left: the token named is not above the entry's (5.1).
    Unchanged,
}

/// The owner map an asker holds (5.1): seats, assignments, ranges and
/// accounts, by store. Corrected only upward by token, within one item
/// alone; an account is the name of its partition. Overwritten in
/// place, no record.
#[derive(Default)]
pub struct OwnerMap {
    held: RwLock<Held>,
    /// Told whenever an entry changes: a request held for "no responders"
    /// asks again at once (5.4).
    changed: tokio::sync::Notify,
    /// Told when an entry names a generation above the one the map was read
    /// under: a reason to read at once.
    ahead: tokio::sync::Notify,
}

#[derive(Default)]
struct Held {
    /// By (store, item): a partition, `control`, a lake range.
    items: HashMap<(String, String), Owner>,
    /// By (store, account): the partition holding it, whose entry among the
    /// items names its owner. Looked up on a miss, never listed (5.1).
    accounts: HashMap<(String, String), String>,
    /// Each store's shape number, from the listings alone.
    shapes: HashMap<String, u64>,
    /// How far the listings read are complete. A listing alone moves it:
    /// reading on after an event's or a refusal's position would skip what
    /// was missed before it.
    read: Option<ReadPosition>,
}

impl OwnerMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// Take `entries` read at `position` (a `ReadOwnerMap` reply, or a
    /// seed from the record's seats and the stores' views until part 3
    /// serves the map): each corrected upward by token.
    pub fn seed(&self, entries: &[OwnerMapEntry], position: u64) {
        for entry in entries {
            let owner = Owner {
                segment: entry.owner_segment.clone(),
                read_segment: entry.read_segment.clone(),
                token: Token::new(entry.generation, entry.epoch),
                map_position: entry.map_position.max(position),
            };
            self.raise(&entry.store, &entry.item, owner);
        }
    }

    /// `account` held in `partition`, looked up or seeded: the name alone,
    /// whatever was held before. Its owner and token are the partition's
    /// entry, never compared with another partition's (5.1).
    pub fn seed_account(&self, store: &str, account: &str, partition: &str) {
        let mut held = self.held.write().expect("owner map poisoned");
        let key = (store.to_string(), account.to_string());
        let before = held.accounts.insert(key, partition.to_string());
        drop(held);
        if before.as_deref() != Some(partition) {
            self.changed.notify_waiters();
        }
    }

    /// `account`'s entry dropped: its next request looks it up (5.1).
    pub fn drop_account(&self, store: &str, account: &str) {
        let mut held = self.held.write().expect("owner map poisoned");
        held.accounts
            .remove(&(store.to_string(), account.to_string()));
    }

    /// `item`'s owner in `store`, where the map holds one.
    pub fn item(&self, store: &str, item: &str) -> Option<Owner> {
        let held = self.held.read().expect("owner map poisoned");
        held.items
            .get(&(store.to_string(), item.to_string()))
            .cloned()
    }

    /// The partition `account` is held in in `store`, where the map holds
    /// one.
    pub fn account(&self, store: &str, account: &str) -> Option<String> {
        let held = self.held.read().expect("owner map poisoned");
        held.accounts
            .get(&(store.to_string(), account.to_string()))
            .cloned()
    }

    /// The item a request for `item` is routed by: itself, or where it is
    /// an `account` the partition the map holds it in, if any.
    pub fn routed_item(&self, store: &str, item: &str, account: bool) -> Option<String> {
        if account {
            self.account(store, item)
        } else {
            Some(item.to_string())
        }
    }

    /// The item a request for `item` is routed by ([`Self::routed_item`])
    /// and its owner in `store`. The one lookup the address, the retry rule
    /// and the hold each make (5.1).
    pub fn owner(&self, store: &str, item: &str, account: bool) -> Option<(String, Owner)> {
        let routed = self.routed_item(store, item, account)?;
        let owner = self.item(store, &routed)?;
        Some((routed, owner))
    }

    /// The owner segments of `store`'s items, each with the read segment an
    /// entry of it names, if any does: every group a read over all owners is
    /// sent to once (5.2, "every owner").
    pub fn owners(&self, store: &str) -> BTreeMap<String, String> {
        let held = self.held.read().expect("owner map poisoned");
        let mut owners: BTreeMap<String, String> = BTreeMap::new();
        for ((held_store, _), owner) in &held.items {
            if held_store == store {
                let read = owners.entry(owner.segment.clone()).or_default();
                if read.is_empty() {
                    read.clone_from(&owner.read_segment);
                }
            }
        }
        owners
    }

    /// Correct `item`'s entry from a refusal's facts or the feed: taken only
    /// where it names a token above the entry's, or the map holds none
    /// (5.1). A lower or equal token changes nothing. The position the map
    /// was read to stays where it is.
    pub fn correct(
        &self,
        store: &str,
        item: &str,
        segment: &str,
        token: Token,
        map_position: u64,
    ) -> Corrected {
        let owner = Owner {
            segment: segment.to_string(),
            read_segment: String::new(),
            token,
            map_position,
        };
        self.raise(store, item, owner)
    }

    /// `item`'s entry made `owner`, where its token is above the one held.
    fn raise(&self, store: &str, item: &str, owner: Owner) -> Corrected {
        if !is_owner(&owner.segment) {
            return Corrected::Unchanged;
        }
        let token = owner.token;
        let mut held = self.held.write().expect("owner map poisoned");
        let key = (store.to_string(), item.to_string());
        if !raised(held.items.get(&key), token) {
            return Corrected::Unchanged;
        }
        held.items.insert(key, owner);
        let ahead = held
            .read
            .is_some_and(|read| token.generation > read.generation);
        drop(held);
        self.changed.notify_waiters();
        if ahead {
            self.ahead.notify_one();
        }
        Corrected::Raised
    }

    /// Wait for the next change of any entry.
    pub async fn changed(&self) {
        self.changed.notified().await;
    }
}

/// Whether `token` is taken over `held` (5.1: only upward).
fn raised(held: Option<&Owner>, token: Token) -> bool {
    match held {
        None => !token.is_none(),
        Some(held) => token > held.token,
    }
}

/// A request row's routing key (5.2), read from the generated table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Key {
    /// One item: the account the request names (`account_id`), a book
    /// act's, looked up among the map's accounts (5.1).
    Account,
    /// One item, named by another field of the request: a lake
    /// partition's, looked up among the map's items.
    Field(&'static str),
    /// One item: the sending instance's own kept-state range (4.4).
    SenderInstance,
    /// One item: the store's control partition.
    Control,
    /// One item: the book's control account, `~control`, so its control
    /// partition. Its rows name no other account, and none is read of them.
    AccountElseControl,
    /// Several items: a lake write, split by the asker, one request per
    /// owner.
    SeveralItems,
    /// Every owner: once to each group's readers, assembled.
    EveryOwner,
    /// None: a take, a list, a catalogue read, addressed `any`.
    None,
}

/// M5 5.2's four forms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Form {
    OneItem,
    SeveralItems,
    EveryOwner,
    None,
}

impl Key {
    /// Its routing key as the table writes it.
    pub fn parse(said: &'static str) -> Option<Self> {
        Some(match said {
            "one-item:account_id" => Key::Account,
            "one-item:sender-instance" => Key::SenderInstance,
            "partition:control" => Key::Control,
            "account:~control" => Key::AccountElseControl,
            "several-items" => Key::SeveralItems,
            "every-owner" => Key::EveryOwner,
            "none" => Key::None,
            _ => Key::Field(said.strip_prefix("one-item:")?),
        })
    }

    /// Which of the four forms it is.
    pub fn form(self) -> Form {
        match self {
            Key::Account
            | Key::Field(_)
            | Key::SenderInstance
            | Key::Control
            | Key::AccountElseControl => Form::OneItem,
            Key::SeveralItems => Form::SeveralItems,
            Key::EveryOwner => Form::EveryOwner,
            Key::None => Form::None,
        }
    }
}

/// Who a row is answered by (the table's `owner_form`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Answerer {
    /// `g<n>`: the item's writer.
    Writer,
    /// `r<n>`: any member serving reads from the item's database.
    Readers,
    /// `any`.
    Any,
}

/// A request row as the asker routes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Row {
    /// Its store: the component that serves it.
    pub store: &'static str,
    pub key: Key,
    pub answerer: Answerer,
}

/// `topic`'s row, where the contract has one.
pub fn row(topic: &str) -> Option<Row> {
    let request = REQUESTS.iter().find(|request| request.topic == topic)?;
    Some(Row {
        store: request.queue_group?,
        key: Key::parse(request.routing_key)?,
        answerer: match request.owner_form {
            "g<n>" => Answerer::Writer,
            "r<n>" => Answerer::Readers,
            _ => Answerer::Any,
        },
    })
}

/// The segment a row answered by `answerer` addresses, for an item whose
/// map entry names `owner`, copied and never derived (4.2): for a read, the
/// entry's read segment where it names one that can stand; its owner segment
/// otherwise, since the writer serves reads too (5.1).
pub fn addressed(answerer: Answerer, owner: &Owner) -> String {
    match answerer {
        Answerer::Readers if is_owner(&owner.read_segment) => owner.read_segment.clone(),
        Answerer::Readers | Answerer::Writer => owner.segment.clone(),
        Answerer::Any => ANY.to_string(),
    }
}

/// Where one request goes: its owner segment, and the token stamped for
/// its item (M2 section 5 rule 2), none where it is addressed `any`.
#[derive(Debug, Clone, PartialEq)]
pub struct Address {
    pub owner: String,
    pub routed: Option<RoutedToken>,
}

impl Address {
    pub fn any() -> Self {
        Self {
            owner: ANY.to_string(),
            routed: None,
        }
    }
}

/// The address of a one-item request for `item` of `row`'s store: its
/// owner from the map and its token, an account's its partition's; `any`
/// where the map does not place it: no entry, an account the record has not
/// placed, or a lookup not answered in its bound. A standing rule (5.2): the
/// member that takes it places it, or answers "not the owner" naming who
/// does.
pub fn address(map: &OwnerMap, row: &Row, item: &str, account: bool) -> Address {
    if row.answerer == Answerer::Any {
        return Address::any();
    }
    match map.owner(row.store, item, account) {
        Some((routed, owner)) => Address {
            owner: addressed(row.answerer, &owner),
            routed: Some(owner.token.routed(&routed)),
        },
        None => Address::any(),
    }
}

/// The addresses a read over every owner of `row`'s store is sent to: once
/// to each group's readers (5.2), `any` where the map holds none.
pub fn every_owner(map: &OwnerMap, row: &Row) -> Vec<Address> {
    let owners = map.owners(row.store);
    if owners.is_empty() {
        return vec![Address::any()];
    }
    owners
        .into_iter()
        .map(|(segment, read_segment)| Address {
            owner: addressed(
                row.answerer,
                &Owner {
                    segment,
                    read_segment,
                    token: Token::default(),
                    map_position: 0,
                },
            ),
            routed: None,
        })
        .collect()
}

/// One part of a split request: the owner it goes to, the indices of its
/// items in the request's order, and each item's routed token (M2 section 5
/// rule 2), none for an item the map holds no entry for.
#[derive(Debug, Clone, PartialEq)]
pub struct Part {
    pub owner: String,
    pub indices: Vec<usize>,
    pub routed: Vec<RoutedToken>,
}

/// `items` split by owner (5.2 point 4): one part per owner, each holding
/// the indices of its items in order and every item's routed token. Items
/// the map holds no entry for go together, `any`.
pub fn split(map: &OwnerMap, row: &Row, items: &[String]) -> Vec<Part> {
    let mut parts: Vec<Part> = Vec::new();
    for (index, item) in items.iter().enumerate() {
        let one = address(map, row, item, false);
        let part = match parts.iter_mut().position(|held| held.owner == one.owner) {
            Some(at) => &mut parts[at],
            None => {
                parts.push(Part {
                    owner: one.owner.clone(),
                    indices: Vec::new(),
                    routed: Vec::new(),
                });
                parts.last_mut().expect("just pushed")
            }
        };
        part.indices.push(index);
        part.routed.extend(one.routed);
    }
    parts
}

/// What an attempt's answer was, as the retry rule reads it.
#[derive(Debug, Clone, PartialEq)]
pub enum Heard {
    /// An answer, or a refusal not about ownership: returned.
    Final,
    /// "not the owner" or "fenced", with the facts where it carries them.
    Ownership(Option<OwnershipFacts>),
    /// Nobody holds the owner segment asked right now.
    NoResponders,
    /// No answer by the deadline: "not known".
    NotKnown,
}

/// What to do next with a request (5.4).
#[derive(Debug, Clone, PartialEq)]
pub enum Next {
    /// Return what was heard.
    Return,
    /// Send again, to this address.
    Send(Address),
    /// Read the map, then send again to what it now names: to this address
    /// where it was not read.
    ReadFirst(Address),
    /// Ask again at [`HOLD_EVERY`], or when the map changes.
    Hold,
    /// The second ownership refusal: `UNAVAILABLE`, retry-after 1, with
    /// the reason and the facts.
    Unavailable,
}

/// One request's retry state (5.4): whether its one re-route is spent, and
/// whether whoever refused it named the writer that answers it.
#[derive(Debug, Default)]
pub struct Retry {
    rerouted: bool,
    referred: bool,
}

impl Retry {
    /// `row` as this request asks it now: a read referred to a writer is the
    /// writer's from then on, whatever its token becomes. The readers would
    /// refuse it again.
    pub fn asks(&self, row: &Row) -> Row {
        let answerer = match row.answerer {
            Answerer::Readers if self.referred => Answerer::Writer,
            said => said,
        };
        Row { answerer, ..*row }
    }

    /// What to do after `heard`, for an attempt on `item` of `store` sent
    /// to `sent`, the map corrected from the facts upward by token. `row`
    /// says which segment a named owner is addressed by; `account`, whether
    /// `item` is an account: the partition the facts name replaces the one
    /// the map holds it in, a second ownership refusal drops it, and tokens
    /// compare within one partition alone (5.1).
    pub fn after(
        &mut self,
        heard: &Heard,
        map: &OwnerMap,
        row: &Row,
        item: &str,
        account: bool,
        sent: &Address,
    ) -> Next {
        match heard {
            Heard::Final | Heard::NotKnown => Next::Return,
            // Nothing was delivered, so nothing can double: not counted.
            Heard::NoResponders if sent.owner != ANY => Next::Hold,
            Heard::NoResponders => Next::Return,
            Heard::Ownership(_) if self.rerouted => {
                if account {
                    map.drop_account(row.store, item);
                }
                Next::Unavailable
            }
            Heard::Ownership(facts) => {
                self.rerouted = true;
                if let Some(moved) = facts
                    .as_ref()
                    .map(|facts| facts.item.as_str())
                    .filter(|partition| account && !partition.is_empty())
                {
                    map.seed_account(row.store, item, moved);
                }
                let named = facts
                    .as_ref()
                    .filter(|facts| is_owner(&facts.owner_segment))
                    .map(|facts| {
                        (
                            facts.owner_segment.clone(),
                            Token::new(facts.owner_generation, facts.owner_epoch),
                            facts.map_position,
                        )
                    });
                // A row that names no item has none to file or compare by.
                let routed = map
                    .routed_item(row.store, item, account)
                    .filter(|routed| !routed.is_empty());
                let mapped = map.owner(row.store, item, account);
                // The item the facts name, else the one asked: tokens
                // compare, and are filed, within that one alone (M2 2.3).
                let of = facts
                    .as_ref()
                    .map(|facts| facts.item.clone())
                    .filter(|item| !item.is_empty())
                    .or(routed.clone());
                let known = of
                    .as_ref()
                    .filter(|_| routed.is_some())
                    .and_then(|of| map.item(row.store, of));
                let mut behind = false;
                if let Some((segment, token, position)) = named {
                    let lower = known.is_some_and(|held| token < held.token);
                    // A reader names its writer under the token the read
                    // was routed by, which the map may be above by now.
                    self.referred = !lower
                        || sent
                            .routed
                            .as_ref()
                            .is_some_and(|sent| token == Token::new(sent.generation, sent.epoch));
                    if !lower {
                        // Not lower: the map corrected where it is above,
                        // and the named owner asked once. An equal token
                        // naming another segment is a reader naming its
                        // writer, followed the same; and no token is lower
                        // than none, where the map holds no entry.
                        if let Some(of) = of.as_ref().filter(|_| routed.is_some()) {
                            map.correct(row.store, of, &segment, token, position);
                        }
                        return Next::Send(Address {
                            owner: segment,
                            routed: of.map(|item| token.routed(&item)),
                        });
                    }
                    behind = map.is_past(position, token.generation);
                }
                // A lower token, or no owner named: the map unchanged, and
                // the owner it names asked once, the map read first unless
                // the answer is from behind it.
                let held = match mapped {
                    Some((routed, owner)) => Address {
                        owner: addressed(self.asks(row).answerer, &owner),
                        routed: Some(owner.token.routed(&routed)),
                    },
                    None => sent.clone(),
                };
                // Of no item, `any` whatever is read.
                if behind || item.is_empty() {
                    Next::Send(held)
                } else {
                    Next::ReadFirst(held)
                }
            }
        }
    }
}

/// How much of `wait` a held request may spend asking again: its deadline
/// less the time its answer needs to get back (5.4).
pub fn hold_budget(wait: Duration) -> Duration {
    let back = Duration::from_nanos(crate::constants::ANSWER_BACK.max(0) as u64);
    wait.saturating_sub(back)
}

/// Whether a refusal's detail is about ownership (5.3, 5.4): "not the
/// owner" by its reason, or "fenced" by its value or its words' prefix
/// (contract 32's `REFUSAL_REASON_WRITER_FENCED`, row 20, once pinned; until
/// then by its words, Q3). The one place a fence is known. A shard's fence
/// is never one: its receiver stands down (`SHARD_FENCED`, 5.4).
pub fn is_ownership_refusal(detail: &str) -> bool {
    use meridian_pb::v1::RefusalReason;
    let fenced = |words: &str| {
        words.starts_with(STOPPED)
            || (words.starts_with(FENCED) && !words.starts_with(SHARD_FENCED))
    };
    if let Some((reason, _)) = crate::backend::read_refusal(detail) {
        return reason == RefusalReason::NotTheOwner as i32 || reason == WRITER_FENCED;
    }
    if let Some((status, _, words)) = crate::backend::read_refusal_status(detail) {
        return status == crate::backend::RefusalStatus::Unavailable && fenced(words);
    }
    fenced(detail)
}

/// The words between a held request's topic and the owner it was held for,
/// and those after it.
const HELD: (&str, &str) = (" was held for ", ", whom nobody served before its deadline");

/// The detail a request of `topic` is refused with once it was held for
/// `owner` as long as its deadline let it be (5.4): UNAVAILABLE, retry-after
/// 1. Known again by [`is_held_out`].
pub fn held_out(topic: &str, owner: &str) -> String {
    crate::backend::refusal_status_retrying(
        crate::backend::RefusalStatus::Unavailable,
        1,
        format!("{topic}{}{owner}{}", HELD.0, HELD.1),
    )
}

/// Whether `detail` is the asking bus's own word that nobody served
/// `topic`'s owner ([`held_out`]): never a member's own UNAVAILABLE, nor one
/// that tells of another request held out.
pub fn is_held_out(topic: &str, detail: &str) -> bool {
    let Some((status, _, words)) = crate::backend::read_refusal_status(detail) else {
        return false;
    };
    let owner = words
        .strip_prefix(topic)
        .and_then(|words| words.strip_prefix(HELD.0))
        .and_then(|words| words.strip_suffix(HELD.1));
    status == crate::backend::RefusalStatus::Unavailable && owner.is_some_and(is_owner)
}

/// The words a fenced writer's refusal begins with (M2 3.4).
pub const FENCED: &str = "fenced:";

/// The words a commit is refused with once its writer was told to stop: a
/// fence too (M5 5.5), so what it was delivered before it left `g<n>` is
/// sent once more, to the member that holds it by then.
pub const STOPPED: &str = "this writer was told to stop and commits nothing more";

/// The words a shard's fence begins with (`meridian_changes::shard_fence`):
/// never an ownership refusal.
const SHARD_FENCED: &str = "fenced: this shard's";

/// Contract 32's `REFUSAL_REASON_WRITER_FENCED` (row 20), read here before
/// the pin carries it, so a member that sends it is understood the day it
/// does.
const WRITER_FENCED: i32 = 59;

#[cfg(test)]
#[path = "routing/tests.rs"]
mod tests;
