//! The record's items (M2 2.2, 2.3, 2.5): the calls of
//! `ownership_seed_assignment` and `ownership_item_now` (configuration
//! migration 0041).
//!
//! An *item* is anything a writer group owns: a book partition, a lake
//! dataset or range, a store's `control`. Its row in the record names its
//! writer group and the database its data lives in (A11), and its token is
//! the record's answer, `(generation, greatest(the item's epoch, its group's
//! seat epoch))`, computed by the record in one call ([`now`]): a member
//! never combines parts it cached at different times (M2 2.3).
//!
//! A take of a seat answers its group's items, each with its token and
//! database, in the take's own transaction ([`list`], called by
//! [`crate::seat::take`]): the writer holds a token per item (M2 2.3, 4.1
//! step 1), and a reader of the owner map lists the record at a watermark
//! before it follows the feed after it ([`crate::feed`]).
//!
//! A move changes an item's row by three compare-and-sets (M2 4.2 steps 1
//! and 4, and Abort), and a new item is assigned by a compare-and-set
//! insert (10.7): [`set`], through `ownership_move_intent`,
//! `ownership_move_switch`, `ownership_move_abort` and
//! `ownership_assign_item` (configuration migration 0043). Each is won only
//! by the record's current holder of the seat it is made from, at the token
//! it holds it under, compared in the same statement under a lock on that
//! seat's row (DL 2026-12-19, "CONSENSUS: M2 batch 1219b", item 1): a
//! move's, the mover's seat, its store's group 0; the insert, the seat of
//! the group the new row names, so a writer places its own group's new
//! item and no other's (DL 2026-12-20, "CONSENSUS: rows 4d L9"). Each
//! refuses a stale expectation by name, and an answer not known is read
//! back before anything else (2.3). The lake's mover and writer call them.
//!
//! A range its store split is split here after, by one more
//! ([`Change::Split`], through `ownership_split_item`, configuration
//! migration 0047; DL 2026-12-22): the parent's row deleted and its two
//! children's made at its epoch, won only by the holder of its group's seat.

#[cfg(feature = "scratch")]
use crate::scratch::read_only;
use std::sync::Arc;

use crate::as_read::{Asks, OpenRecord};
use crate::changed::{changed, Came};
use crate::generation::{end, said, Session};
use crate::token::Token;

/// Every refusal of an item's seed begins with this.
pub const SEED_REFUSED: &str = "item seed refused:";

/// An item of a store: the store as its component is named (`bor`,
/// `lake`), the item as the store names it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub store: String,
    pub item: String,
}

/// An item's head as one of its store's databases holds it, for the
/// record's seed (M2 2.5): the group its `writer_group` names, else its
/// rendezvous owner at the store's count; its epoch, -1 for a move's
/// pointer; the time of the takeover that raised it to that epoch, where
/// the store keeps one (the change row's valid time, 2.4); and whether it
/// was written. A database added later holds a head no one wrote of every
/// item: a written head outranks it, as v31's furthest head does.
/// `named` says the head's own `writer_group` named the group, rather than
/// the rendezvous at the count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    pub item: String,
    pub writer_group: u32,
    pub epoch: i64,
    pub valid_from_ns: Option<i64>,
    pub written: bool,
    pub named: bool,
}

/// What an item's seed did: the item's epoch after, and where the head
/// differs from the record's row, which is kept (M2 4.5: the record's row
/// wins), the difference, for the migrate to report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seeded {
    pub epoch: u64,
    pub difference: Option<String>,
}

/// Where an item is, as the record holds it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assigned {
    pub writer_group: u32,
    /// The database its data lives in; none only while a seed has found a
    /// pointer head for it and no open head yet.
    pub database: Option<u32>,
    /// While it moves (M2 4.2): the target's writer group and database.
    pub moving_to: Option<(u32, u32)>,
    /// Its token.
    pub token: Token,
    /// The sequence its last move closed at, as the record's switch wrote
    /// it (M2 2.2; 4.2 step 4): its database holds it whole only from there
    /// on. None where no switch wrote one.
    pub closed_sequence: Option<u64>,
    /// Its own epoch, which its last switch minted: its token's is the
    /// greater of this and its group's seat's, and rises with every take of
    /// that seat. None where the record does not answer it (a record before
    /// configuration migration 0046): what needs it is then not decided.
    pub item_epoch: Option<u64>,
}

/// `row`'s `item_epoch`, by name: none where the record's function has no
/// such column yet.
fn item_epoch(row: &postgres::Row) -> Result<Option<u64>, postgres::Error> {
    const COLUMN: &str = "item_epoch";
    if !row.columns().iter().any(|column| column.name() == COLUMN) {
        return Ok(None);
    }
    let epoch: Option<i64> = row.try_get(COLUMN)?;
    Ok(epoch.and_then(|epoch| u64::try_from(epoch).ok()))
}

impl Assigned {
    /// Why `item` is not served from `place` (a store's database, as its
    /// messages name one), which holds it through sequence `holds`, where
    /// its last move closed further on: what was compared before the
    /// record's switch is not there (M2 4.2 step 5; a failover since can
    /// lose its end, 4.6). None where the database holds that much, or the
    /// record has no close for the item.
    pub fn short_of_close(&self, item: &str, place: &str, holds: u64) -> Option<String> {
        self.closed_sequence
            .filter(|closed| holds < *closed)
            .map(|closed| not_the_close(item, place, closed, holds))
    }

    /// Whether `now`, the item's row read again, differs from this one in
    /// its token alone: a take of its group's seat since, and no other move
    /// (M2 4.2, Crashes).
    pub fn only_taken_since(&self, now: &Self) -> bool {
        let token = now.token;
        self.token != token
            && Self {
                token,
                ..self.clone()
            } == *now
    }

    /// Whether the record places the item in another writer group than
    /// `group`, of the store's `count`, or in another database than
    /// `here`: an open head of it there naming `group` is one a failover
    /// brought back, and no raise of `group`'s reaches it (M2 2.2; 4.6).
    pub fn placed_away(&self, group: u32, count: u32, here: u32) -> bool {
        self.names_another(group, count) || self.database.is_some_and(|there| there != here)
    }

    /// Whether the record names another writer group than `group`, of the
    /// store's `count`: the item is that group's to write. One placed away
    /// ([`Assigned::placed_away`]) and naming no other is `group`'s own, in
    /// another of its databases, and nobody else writes it.
    pub fn names_another(&self, group: u32, count: u32) -> bool {
        self.writer_group != group && self.writer_group < count
    }
}

/// The words `item` is held unserved with where `place` does not hold
/// exactly what its last move closed at (M2 4.2 step 5).
pub fn not_the_close(item: &str, place: &str, closed: u64, holds: u64) -> String {
    crate::not_served(
        item,
        &format!(
            "its last move closed at sequence {closed}, and {place} holds it through {holds}: \
             unserved until it is copied again"
        ),
    )
}

/// Why a move of `item` is refused (M2 4.2 steps 1 and 2): `source` holds
/// it through a sequence short of `closed`, its last move's close, so a
/// switch there would lose what that move compared. `read` is each
/// database read with the sequence it holds the item through, `source`
/// among them.
pub fn not_moved_short(
    item: &str,
    closed: u64,
    source: &(String, u64),
    read: &[(String, u64)],
) -> String {
    let (place, holds) = source;
    let mut words = format!(
        "{item} is not moved: its last move closed at sequence {closed}, and {place}, which it \
         would move from, holds it through {holds}. "
    );
    let furthest = read.iter().chain([source]).max_by_key(|(_, holds)| *holds);
    let (furthest, through) = furthest.unwrap_or(source);
    words += &format!(
        "The furthest any database holds it is sequence {through}, in {furthest}. Nothing was \
         changed."
    );
    if *through < closed {
        words += &format!(" Next: restore a database that holds it through sequence {closed}.");
    }
    words
}

/// The words `item` is held unserved with where its database lost what its
/// last move closed at `closed`, and it is not copied again: `whole` other
/// databases hold it there, not one. Each database read is named with the
/// sequence it holds the item through (M2 4.2 step 5; 10.16).
pub fn close_held_by(
    item: &str,
    closed: u64,
    whole: usize,
    read: &[(String, u64)],
    kept: Option<String>,
) -> String {
    let read: Vec<String> = read
        .iter()
        .map(|(place, holds)| format!("{place} holds it through {holds}"))
        .collect();
    let why = match (kept, whole) {
        (Some(kept), _) => kept,
        (None, 0) => "no database holds the close".to_string(),
        (None, several) => format!(
            "{several} other databases hold the close, and which is its source is \
                            not known"
        ),
    };
    crate::not_served(
        item,
        &format!(
            "its last move closed at sequence {closed}, and {why} ({}): unserved, not copied again",
            read.join(", ")
        ),
    )
}

/// The item now, from its function, in one call: none where the record
/// holds no row for it.
pub fn now(client: &mut postgres::Client, item: &Item) -> Result<Option<Assigned>, String> {
    const READ: &str = "the read of the item (SELECT ownership_item_now)";
    #[cfg(feature = "scratch")]
    read_only::left_out(client, read_only::LeftOut::ItemNow);
    let row = client
        .query_one(
            // Every column it answers: `item_epoch` is absent before 0046.
            "SELECT * FROM ownership_item_now($1, $2)",
            &[&item.store, &item.item],
        )
        .map_err(|failed| {
            crate::seat::silent_where_cancelled(format!("{READ}: {}", said(&failed)))
        })?;
    #[cfg(feature = "scratch")]
    read_only::opened(client);
    let read = || -> Result<Option<Assigned>, postgres::Error> {
        let Some(group) = row.try_get::<_, Option<i32>>(0)? else {
            return Ok(None);
        };
        let database: Option<i32> = row.try_get(1)?;
        let state: Option<String> = row.try_get(2)?;
        let target_group: Option<i32> = row.try_get(3)?;
        let target_database: Option<i32> = row.try_get(4)?;
        let generation: i32 = row.try_get(5)?;
        let epoch: i64 = row.try_get(6)?;
        let closed: Option<i64> = row.try_get(7)?;
        // The columns' CHECKs hold every number at 0 or more.
        let unsigned = |value: i32| u32::try_from(value).unwrap_or_default();
        Ok(Some(Assigned {
            writer_group: unsigned(group),
            database: database.map(unsigned),
            moving_to: match (state.as_deref(), target_group, target_database) {
                (Some("moving"), Some(group), Some(database)) => {
                    Some((unsigned(group), unsigned(database)))
                }
                _ => None,
            },
            token: Token {
                generation: u32::try_from(generation).unwrap_or_default(),
                epoch: u64::try_from(epoch).unwrap_or_default(),
            },
            closed_sequence: closed.map(|closed| u64::try_from(closed).unwrap_or_default()),
            item_epoch: item_epoch(&row)?,
        }))
    };
    read().map_err(|failed| format!("{READ}: {}", said(&failed)))
}

/// Seed `item` from an open head its store found in `database` at
/// `epoch`, naming `writer_group` -- the head's `writer_group`, else its
/// rendezvous owner at the store's count (M2 2.5). Where the record names
/// the item's group and database already they are kept, and an open head
/// in another database is refused by name; the item's epoch is raised to
/// the greater and the record's sequence moved past it. Answers the item's
/// epoch after. `epoch` -1 -- a pointer head in that database and no open
/// head there -- raises nothing: [`crate::seat::check_seed`] decides across
/// the store's databases. Its change rows carry no valid time:
/// [`seed_valid_from`] gives one.
pub fn seed(
    client: &mut postgres::Client,
    item: &Item,
    writer_group: u32,
    database: u32,
    epoch: i64,
) -> Result<u64, String> {
    seed_valid_from(client, item, writer_group, database, epoch, None)
}

/// [`seed`], each change row it writes marked backfilled with
/// `valid_from_ns` as its valid time: the time of the takeover that raised
/// the head to `epoch`, where the store keeps one (M2 2.4; none is a gap).
pub fn seed_valid_from(
    client: &mut postgres::Client,
    item: &Item,
    writer_group: u32,
    database: u32,
    epoch: i64,
    valid_from_ns: Option<i64>,
) -> Result<u64, String> {
    seed_head(
        client,
        &item.store,
        database,
        &Head {
            item: item.item.clone(),
            writer_group,
            epoch,
            valid_from_ns,
            written: true,
            named: false,
        },
    )
    .map(|seeded| seeded.epoch)
}

/// [`seed_valid_from`] from `head` as `store`'s database `database` holds
/// it: a head no one wrote never displaces or contradicts a row that names
/// a database, and a written head outranks one no one wrote, in either
/// order (M2 2.5; v31's furthest head).
pub fn seed_head(
    client: &mut postgres::Client,
    store: &str,
    database: u32,
    head: &Head,
) -> Result<Seeded, String> {
    let item = Item {
        store: store.to_string(),
        item: head.item.clone(),
    };
    let group = i32::try_from(head.writer_group).unwrap_or(i32::MAX);
    let database = i32::try_from(database).unwrap_or(i32::MAX);
    client
        .query_one(
            "SELECT seeded, differs FROM ownership_seed_assignment($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                &item.store,
                &item.item,
                &group,
                &database,
                &head.epoch,
                &head.valid_from_ns,
                &head.written,
                &head.named,
            ],
        )
        .and_then(|row| {
            Ok(Seeded {
                epoch: u64::try_from(row.try_get::<_, i64>(0)?).unwrap_or_default(),
                difference: row.try_get(1)?,
            })
        })
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(SEED_REFUSED) => db.message().to_string(),
            _ => format!(
                "the seed of {}'s item {} (SELECT ownership_seed_assignment): {}",
                item.store,
                item.item,
                said(&failed)
            ),
        })
}

/// An item of a group, with its token and database, as the record answers
/// it (M2 4.1 step 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ItemToken {
    pub item: String,
    pub assigned: Assigned,
}

/// A store's items as the record lists them in one snapshot (M2 2.3, "the
/// feed": list-then-watch): the feed's watermark the list is as of, the
/// asked group's seat epoch in that snapshot (none where no group was
/// asked, or its seat was never seeded), and the items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub watermark: u64,
    pub seat_epoch: Option<u64>,
    pub items: Vec<ItemToken>,
}

/// `store`'s items, of `writer_group` where one is named, every group's
/// otherwise, each with its token, in one statement (`ownership_list_items`):
/// one snapshot, so the watermark, the seat's epoch and every token are of
/// one moment.
pub fn list(
    client: &mut impl postgres::GenericClient,
    store: &str,
    writer_group: Option<u32>,
) -> Result<Listed, String> {
    const READ: &str = "the list of the items (SELECT ownership_list_items)";
    let group = writer_group.map(|group| i32::try_from(group).unwrap_or(i32::MAX));
    let rows = client
        .query(
            // Every column it answers, as [`now`].
            "SELECT * FROM ownership_list_items($1, $2)",
            &[&store, &group],
        )
        .map_err(|failed| format!("{READ}: {}", said(&failed)))?;
    let read = || -> Result<Listed, postgres::Error> {
        let unsigned = |value: i32| u32::try_from(value).unwrap_or_default();
        let mut listed = Listed {
            watermark: 0,
            seat_epoch: None,
            items: Vec::new(),
        };
        for row in &rows {
            listed.watermark = u64::try_from(row.try_get::<_, i64>(0)?).unwrap_or_default();
            listed.seat_epoch = row
                .try_get::<_, Option<i64>>(1)?
                .map(|epoch| u64::try_from(epoch).unwrap_or_default());
            let Some(item) = row.try_get::<_, Option<String>>(2)? else {
                continue;
            };
            let state: Option<String> = row.try_get(5)?;
            let target_group: Option<i32> = row.try_get(6)?;
            let target_database: Option<i32> = row.try_get(7)?;
            listed.items.push(ItemToken {
                item,
                assigned: Assigned {
                    writer_group: unsigned(row.try_get(3)?),
                    database: row.try_get::<_, Option<i32>>(4)?.map(unsigned),
                    moving_to: match (state.as_deref(), target_group, target_database) {
                        (Some("moving"), Some(group), Some(database)) => {
                            Some((unsigned(group), unsigned(database)))
                        }
                        _ => None,
                    },
                    token: Token {
                        generation: unsigned(row.try_get(8)?),
                        epoch: u64::try_from(row.try_get::<_, i64>(9)?).unwrap_or_default(),
                    },
                    closed_sequence: row
                        .try_get::<_, Option<i64>>(10)?
                        .map(|closed| u64::try_from(closed).unwrap_or_default()),
                    item_epoch: item_epoch(row)?,
                },
            });
        }
        Ok(listed)
    };
    read().map_err(|failed| format!("{READ}: {}", said(&failed)))
}

/// Every refusal of a move's compare-and-set begins with this.
pub const MOVE_REFUSED: &str = "item move refused:";

/// Every refusal of an item's assignment begins with this.
pub const ASSIGN_REFUSED: &str = "item assignment refused:";

/// Every refusal of an item's split begins with this.
pub const SPLIT_REFUSED: &str = "item split refused:";

/// A seat's holder and the token it holds the seat under, as its take
/// answered it: the mover (M2 4.2), the member holding its store's group-0
/// seat, for a move; the writer of the group a new item's row names, at
/// its own seat, for the insert (10.7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mover {
    pub holder: String,
    pub seat: Token,
}

/// The mover as its member holds its seat at each ask (M2 4.2): its
/// holder, and the token it last took the seat at -- a re-take's for a new
/// database timeline (4.6) -- so each compare-and-set of a move is made at
/// the seat's token as held then. None before its first take.
pub type Seated = dyn Fn() -> Option<Mover> + Send + Sync;

/// What a move's switch records (M2 4.2 step 4): a partition's move. An
/// account's (`MoveAccount`, 4.2's last paragraph) is a compare-and-set on
/// its own row ([`crate::account::move_to`]), never a switch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Moved {
    Partition,
}

impl Moved {
    /// The record's kind, as the switch's change row names it.
    pub fn kind(self) -> &'static str {
        match self {
            Self::Partition => "PartitionMoved",
        }
    }
}

/// One compare-and-set on an item's row: of a move, from the row as the
/// mover read it ([`now`]); or the insert that assigns a new item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// 4.2 step 1: `open` under its group -> `moving`, naming the target
    /// writer group and database (`to`). No epoch is minted.
    Intent {
        read: Assigned,
        to: (u32, u32),
        why: String,
    },
    /// 4.2 step 4: `moving` -> `open` under the target, with a new epoch,
    /// and the sequence the source closed at.
    Switch {
        read: Assigned,
        kind: Moved,
        closed_sequence: u64,
    },
    /// 4.2, Abort: `moving` -> `open` under its group, its token unchanged.
    Abort { read: Assigned },
    /// 10.7: the item's row inserted, refused where it exists; won only by
    /// the holder of `writer_group`'s seat.
    Assign { writer_group: u32, database: u32 },
    /// The item, split by its store already, split in the record: its row
    /// deleted and one made for each of its `children`, at its epoch; won
    /// only by the holder of its group's seat. No epoch is minted.
    Split {
        read: Assigned,
        children: [String; 2],
    },
}

impl Change {
    /// The function it calls.
    pub fn function(&self) -> &'static str {
        match self {
            Self::Intent { .. } => "ownership_move_intent",
            Self::Switch { .. } => "ownership_move_switch",
            Self::Abort { .. } => "ownership_move_abort",
            Self::Assign { .. } => "ownership_assign_item",
            Self::Split { .. } => "ownership_split_item",
        }
    }

    /// The configuration migration that made it.
    fn migration(&self) -> &'static str {
        match self {
            Self::Split { .. } => "0047",
            _ => "0043",
        }
    }

    /// The words every refusal of it begins with.
    fn refused(&self) -> &'static str {
        match self {
            Self::Assign { .. } => ASSIGN_REFUSED,
            Self::Split { .. } => SPLIT_REFUSED,
            _ => MOVE_REFUSED,
        }
    }
}

/// How a compare-and-set came back (M2 2.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Set {
    /// Won: the item's token after.
    Won(Token),
    /// Refused, and nothing written: its words.
    Refused(String),
    /// Not made, and known not made: the login lacks a right the call
    /// needs, or the record has no such function (its configuration
    /// migration not applied). Nothing written.
    NotMade(String),
    /// Not known whether it landed: read back before anything else.
    NotKnown(String),
}

/// Why a compare-and-set changed nothing, with its words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotSet {
    /// The record answered, and refused it: the seat it is made from is not
    /// its caller's at its token, or the row is not as its caller read it
    /// (an insert's: it exists); or its answer was lost and the row is read
    /// back unchanged, under its caller's seat still.
    Refused(String),
    /// Not known: nothing the record said of the row, or an answer lost and
    /// the row changed since, so that it may have landed. Or nothing was
    /// sent, its caller having given up by then: its words say so.
    Failed(String),
}

impl NotSet {
    /// Whether the record refused it.
    pub fn refused(&self) -> bool {
        matches!(self, Self::Refused(_))
    }
}

impl std::fmt::Display for NotSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(words) | Self::Failed(words) => f.write_str(words),
        }
    }
}

/// Call `change` on `item` for `mover`.
pub fn call(
    client: &mut impl postgres::GenericClient,
    item: &Item,
    change: &Change,
    mover: &Mover,
) -> Set {
    let called = format!("the compare-and-set (SELECT {})", change.function());
    let (mover_generation, mover_epoch) = match mover.seat.stored() {
        Ok(stored) => stored,
        Err(odd) => return Set::Refused(format!("{} the mover's token {odd}", change.refused())),
    };
    let signed = |value: u32| i32::try_from(value).unwrap_or(i32::MAX);
    let expected = |read: &Assigned| {
        (
            signed(read.writer_group),
            read.database.map(signed),
            i64::try_from(read.token.epoch).unwrap_or(i64::MAX),
            read.moving_to.map(|(group, _)| signed(group)),
            read.moving_to.map(|(_, database)| signed(database)),
        )
    };
    let answered = match change {
        Change::Intent { read, to, why } => {
            let (group, database, epoch, ..) = expected(read);
            client.query_one(
                "SELECT generation, epoch
                   FROM ownership_move_intent($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
                &[
                    &item.store,
                    &item.item,
                    &group,
                    &database,
                    &epoch,
                    &signed(to.0),
                    &signed(to.1),
                    &mover.holder,
                    &mover_generation,
                    &mover_epoch,
                    why,
                ],
            )
        }
        Change::Switch {
            read,
            kind,
            closed_sequence,
        } => {
            let (group, database, epoch, to_group, to_database) = expected(read);
            client.query_one(
                "SELECT generation, epoch
                   FROM ownership_move_switch($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                                              $12)",
                &[
                    &item.store,
                    &item.item,
                    &group,
                    &database,
                    &epoch,
                    &to_group,
                    &to_database,
                    &kind.kind(),
                    &mover.holder,
                    &mover_generation,
                    &mover_epoch,
                    &i64::try_from(*closed_sequence).unwrap_or(i64::MAX),
                ],
            )
        }
        Change::Abort { read } => {
            let (group, database, epoch, to_group, to_database) = expected(read);
            client.query_one(
                "SELECT generation, epoch
                   FROM ownership_move_abort($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                &[
                    &item.store,
                    &item.item,
                    &group,
                    &database,
                    &epoch,
                    &to_group,
                    &to_database,
                    &mover.holder,
                    &mover_generation,
                    &mover_epoch,
                ],
            )
        }
        Change::Assign {
            writer_group,
            database,
        } => client.query_one(
            "SELECT generation, epoch FROM ownership_assign_item($1, $2, $3, $4, $5, $6, $7)",
            &[
                &item.store,
                &item.item,
                &signed(*writer_group),
                &signed(*database),
                &mover.holder,
                &mover_generation,
                &mover_epoch,
            ],
        ),
        Change::Split { read, children } => {
            let (group, database, epoch, ..) = expected(read);
            client.query_one(
                "SELECT generation, epoch
                   FROM ownership_split_item($1, $2, $3, $4, $5, $6, $7, $8, $9)",
                &[
                    &item.store,
                    &item.item,
                    &group,
                    &database,
                    &epoch,
                    &children.as_slice(),
                    &mover.holder,
                    &mover_generation,
                    &mover_epoch,
                ],
            )
        }
    };
    match answered {
        Ok(row) => match row
            .try_get::<_, i32>(0)
            .and_then(|generation| Ok((generation, row.try_get::<_, i64>(1)?)))
        {
            Ok((generation, epoch)) => match Token::from_stored(generation, epoch) {
                Ok(token) => Set::Won(token),
                Err(odd) => Set::NotKnown(format!("{called} answered {odd}")),
            },
            Err(failed) => Set::NotKnown(format!("{called}: {}", said(&failed))),
        },
        Err(failed) => match failed.as_db_error() {
            Some(db)
                if db.code() == &postgres::error::SqlState::RAISE_EXCEPTION
                    && db.message().starts_with(change.refused()) =>
            {
                Set::Refused(db.message().to_string())
            }
            // Refused before the function ran: nothing written, known.
            Some(db) if db.code() == &postgres::error::SqlState::INSUFFICIENT_PRIVILEGE => {
                Set::NotMade(format!(
                    "{called}: {} {}: {}",
                    crate::serving::NO_EXECUTE,
                    change.function(),
                    db.message()
                ))
            }
            // A record without the function: nothing ran, known.
            Some(db) if db.code() == &postgres::error::SqlState::UNDEFINED_FUNCTION => {
                Set::NotMade(format!(
                    "{called}: the record has no {} (configuration migration {}): {}",
                    change.function(),
                    change.migration(),
                    db.message()
                ))
            }
            _ => Set::NotKnown(format!("{called}: {}", said(&failed))),
        },
    }
}

/// Whether `change` on `item` landed, for one whose answer is not known:
/// the item's token where the row reads as the change left it, none where
/// it does not. `lost`, the session it was sent on, is ended first, so a
/// call sent and not yet run never lands after this answers; the row is
/// read FOR SHARE ([`now`]), so a change in flight settles first. Only the
/// holder of the seat a change is made from changes the row (0043), so a
/// row as this change leaves it is this change's. None is not "not made":
/// a row changed since may have had it ([`not_made`]).
pub fn landed(
    client: &mut postgres::Client,
    item: &Item,
    change: &Change,
    lost: Option<&Session>,
) -> Result<Option<Token>, String> {
    if let Some(lost) = lost {
        end(client, lost)?;
    }
    let after = now(client, item)?;
    if let Change::Split { children, .. } = change {
        // Only a split deletes an item's row.
        if after.is_some() {
            return Ok(None);
        }
        let mut token = None;
        for child in children {
            let child = Item {
                store: item.store.clone(),
                item: child.clone(),
            };
            match now(client, &child)? {
                Some(held) => token = Some(held.token),
                None => return Ok(None),
            }
        }
        return Ok(token);
    }
    let Some(after) = after else {
        return Ok(None);
    };
    let landed = match change {
        Change::Intent { read, to, .. } => {
            after.writer_group == read.writer_group
                && after.database == read.database
                && after.moving_to == Some(*to)
        }
        Change::Switch {
            read,
            closed_sequence,
            ..
        } => read.moving_to.is_some_and(|(group, database)| {
            after.writer_group == group
                && after.database == Some(database)
                && after.moving_to.is_none()
                && after.token.epoch > read.token.epoch
                && after.closed_sequence == Some(*closed_sequence)
        }),
        Change::Abort { read } => {
            read.moving_to.is_some()
                && after.writer_group == read.writer_group
                && after.database == read.database
                && after.moving_to.is_none()
        }
        Change::Assign {
            writer_group,
            database,
        } => {
            after.writer_group == *writer_group
                && after.database == Some(*database)
                && after.moving_to.is_none()
        }
        Change::Split { .. } => false,
    };
    Ok(landed.then_some(after.token))
}

/// Whether `change` on `item`, not found landed, is known not to have been
/// made: the row exactly as `mover` read it, its token included -- a first
/// row's, none; a split's, its parent's -- and, read after it, the seat the
/// change is made from still `mover`'s at its token (M2 2.3). Without the
/// seat a row as read may be one changed and changed back by the seat's
/// next holder.
fn not_made(
    client: &mut postgres::Client,
    item: &Item,
    change: &Change,
    mover: &Mover,
) -> Result<bool, String> {
    let (as_read, writer_group) = match change {
        // The store's group-0 writer moves its items (4.2).
        Change::Intent { read, .. } | Change::Switch { read, .. } | Change::Abort { read } => {
            (Some(read), 0)
        }
        Change::Split { read, .. } => (Some(read), read.writer_group),
        Change::Assign { writer_group, .. } => (None, *writer_group),
    };
    if now(client, item)?.as_ref() != as_read {
        return Ok(false);
    }
    seated_still(client, &item.store, writer_group, mover)
}

/// Whether the seat of `store`'s `writer_group` is `mover`'s at its token.
pub(crate) fn seated_still(
    client: &mut postgres::Client,
    store: &str,
    writer_group: u32,
    mover: &Mover,
) -> Result<bool, String> {
    let seat = crate::seat::Seat {
        store: store.into(),
        writer_group,
        // Not asked by: the read is of the seat's row.
        writer_groups: 0,
    };
    let held = crate::seat::now(client, &seat)?;
    Ok(held.holder.as_deref() == Some(mover.holder.as_str())
        && (held.generation, held.epoch) == (mover.seat.generation, mover.seat.epoch))
}

/// `change` on `item` for `mover`, on a session `open` makes, in the time a
/// change has ([`crate::changed`]), counted by `asks`; on an answer not
/// known, read back on another, the lost one ended first (M2 2.3). It
/// has three ends: made, the row as the change leaves it ([`landed`]), with
/// the item's token; [`NotSet::Refused`], known not made ([`not_made`]); and
/// [`NotSet::Failed`], not known, of any other row or none read. The mover
/// holds nothing new but at the first.
pub fn set(
    asks: &Asks,
    open: &Arc<OpenRecord>,
    item: &Item,
    change: &Change,
    mover: &Mover,
) -> Result<Token, NotSet> {
    let (item, change, mover) = (item.clone(), change.clone(), mover.clone());
    let asked = (item.clone(), change.clone(), mover.clone());
    let calls = move |client: &mut postgres::Client| {
        let (item, change, mover) = asked;
        match call(client, &item, &change, &mover) {
            Set::Won(token) => Ok(Came::To(token)),
            Set::Refused(words) => Err(NotSet::Refused(words)),
            Set::NotMade(words) => Err(NotSet::Failed(words)),
            Set::NotKnown(words) => Ok(Came::NotKnown(words)),
        }
    };
    changed(asks, open, calls, move |client, words| {
        if let Some(token) = landed(client, &item, &change, None)? {
            return Ok(Ok(token));
        }
        let Item { store, item: name } = &item;
        if !not_made(client, &item, &change, &mover)? {
            return Ok(Err(NotSet::Failed(format!(
                "{words}; not known whether it landed: {store}'s item {name} has changed since \
                 it was read, or the seat it was changed by"
            ))));
        }
        Ok(Err(NotSet::Refused(format!(
            "{} not made: its answer was lost ({words}), and the read-back finds {store}'s item \
             {name} as it was read",
            change.refused(),
        ))))
    })
}
