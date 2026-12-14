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

use crate::generation::said;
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
}

/// The item now, from its function, in one call: none where the record
/// holds no row for it.
pub fn now(client: &mut postgres::Client, item: &Item) -> Result<Option<Assigned>, String> {
    const READ: &str = "the read of the item (SELECT ownership_item_now)";
    let row = client
        .query_one(
            "SELECT writer_group, database, state, target_group, target_database, generation, epoch
               FROM ownership_item_now($1, $2)",
            &[&item.store, &item.item],
        )
        .map_err(|failed| format!("{READ}: {}", said(&failed)))?;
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
