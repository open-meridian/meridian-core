//! The owner map as the record holds it (M5 5.1, 4.3; M2 2.3): the calls of
//! `ownership_map_position`, `ownership_map_shapes`, `ownership_map_items`
//! and `ownership_map_seats`, as the contract's entries, for the conductor to answer an asker with no login to the
//! control database.
//!
//! Read in one repeatable-read transaction, so the entries, the stores'
//! shapes and the position are of one snapshot, and bounded: a page of
//! [`ENTRIES_MOST`] entries, inside the bytes the broker carries, cut between
//! two of the record's changes, or inside the first where it alone is more
//! ([`Inside`]). The position answered is how far the answer is complete, so
//! an asker reads on after it until an answer holds no entry.
//!
//! A position is a sequence under the generation it was read in ([`Position`]).
//! One the record has not reached, or of another generation, was answered by a
//! record that has since gone back, and is answered from the first, as is an
//! asker that names none. One that is the record's own is answered nothing,
//! before anything else is read. A control database the generation was not
//! raised for answers nothing at all (M2 6.4), nor does one an asker names a
//! generation above: a generation only rises, so that record was left behind.

use std::time::{Duration, Instant};

use meridian_bus::routing::{readers, writer};
use meridian_domain::v1::{OwnerMapEntry, OwnerMapEntryState, StoreShape};
use postgres::types::Type;
use prost::Message;

use crate::generation::said;

pub mod request;

/// Where the record announces a change a map entry can show, once it
/// commits.
const CHANGES_CHANNEL: &str = "ownership_changes";

/// The entries a page holds at most, but for those one change touched
/// together and those read on inside one: the bytes alone bound these.
pub const ENTRIES_MOST: usize = 2048;

/// What of the broker's payload is left for an answer's envelope and shapes.
pub const HEADROOM: usize = 16 * 1024;

/// Fewer bytes than any entry takes: how many entries are read at most, so
/// that what is read is bounded and the bytes alone decide what is answered.
const ENTRY_LEAST: usize = 16;

/// The store whose accounts the record places.
pub const BOOK: &str = "bor";

/// Where the record stood when it was read: its newest change an answer can
/// show, and its generation. How far an answer is complete, and good only
/// together: a record that lost its last changes gives their numbers out
/// again, under a generation of its own. Compared for equality, never order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Position {
    pub sequence: u64,
    pub generation: u32,
}

/// The last entry told of a change an answer stopped inside: the change's
/// sequence, and the entry's store and item, by which one change's entries
/// are told in order, byte by byte. Good only with the [`Position`] of that
/// answer, which it is after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Inside {
    pub at: u64,
    pub store: String,
    pub item: String,
}

/// How far an asker has read: every change up to `position`, and of the next
/// told to it, the entries up to `inside`'s.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct After {
    pub position: Position,
    pub inside: Option<Inside>,
}

impl From<Position> for After {
    fn from(position: Position) -> Self {
        Self {
            position,
            inside: None,
        }
    }
}

/// What an asker asks of the map, inside what it may see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// The stores whose entries are answered.
    pub stores: Vec<String>,
    /// The lake's datasets whose entries are answered; every one where none.
    pub datasets: Option<Vec<String>>,
    /// One entry looked up alone, or none. It is answered whenever it last
    /// changed, so such a read names no position.
    pub alone: Option<Alone>,
    /// The bytes of entries an answer holds at most: what the broker
    /// carries less [`HEADROOM`].
    pub bytes_most: usize,
}

impl Default for Asked {
    fn default() -> Self {
        Self {
            stores: Vec::new(),
            datasets: None,
            alone: None,
            bytes_most: 1024 * 1024 - HEADROOM,
        }
    }
}

/// One entry looked up alone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Alone {
    /// An item, by its name in its store.
    Item(String),
    /// The partition that holds this account of the book.
    Account(String),
}

/// The map as answered: what changed after the position asked, in the
/// record's order, and how far that is complete. The shapes are left out
/// where nothing changed: a shape's change moves the position.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Page {
    pub entries: Vec<OwnerMapEntry>,
    pub position: Position,
    /// Where the answer stopped inside the change after `position`: more of
    /// it is there to read.
    pub inside: Option<Inside>,
    pub shapes: Vec<StoreShape>,
}

/// Why the map was not answered: never an empty page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotRead {
    /// The record could not be read.
    Silent(String),
    /// The control database is on a timeline the record's generation was not
    /// raised for, or in recovery (M2 6.4): its last mints may be missing.
    NotRaised,
    /// The asker names a generation above the record's own: this record was
    /// left behind the one that answered the asker before.
    Behind { named: u32, own: u32 },
    /// The asker read inside a change above the record's newest, under the
    /// record's own generation: this record lost that change.
    Lost { inside: u64, newest: u64 },
    /// The record holds no passed seed for the store (M2 2.5): its items
    /// are not all here yet.
    NotSeeded(String),
    /// Not one entry fits in an answer. Names the first.
    TooLong {
        store: String,
        item: String,
        bytes_most: usize,
    },
}

impl std::fmt::Display for NotRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotRead::Silent(why) => write!(f, "the owner map was not read: {why}"),
            NotRead::NotRaised => write!(
                f,
                "the owner map was not read: the ownership record's generation has not been \
                 raised for the control database it is read on, so its tokens may be behind \
                 those minted"
            ),
            NotRead::Behind { named, own } => write!(
                f,
                "the owner map was not read: its asker names generation {named}, above the \
                 ownership record's own, {own}, so the control database it is read on was left \
                 behind"
            ),
            NotRead::Lost { inside, newest } => write!(
                f,
                "the owner map was not read: its asker has read inside the change at position \
                 {inside}, past the ownership record's newest, {newest}, so the control database \
                 it is read on was left behind"
            ),
            NotRead::NotSeeded(store) => write!(
                f,
                "the owner map was not read: the ownership record's seed for {store} has not \
                 passed, so it does not hold every item of it yet"
            ),
            NotRead::TooLong {
                store,
                item,
                bytes_most,
            } => write!(
                f,
                "the owner map was not read: {store}'s entry for {item} is longer than one \
                 answer holds ({bytes_most} bytes)"
            ),
        }
    }
}

/// When an answer is given up: each of its statements is given what is left
/// until then. None for a reader nobody waits on, whose session's own
/// timeout bounds each.
///
/// The server keeps this bound, so it holds a lock waited for and a slow
/// statement, and not a server that has stopped answering: there the
/// connection's own limits do ([`crate::DATABASE_GIVE_UP`]), or, where the
/// server's machine still acknowledges what it is sent, none does. Each
/// statement is sent whole, in one round trip (`query_typed`), and spends
/// the bound once: prepared first, it would be given it twice.
#[derive(Debug, Clone, Copy, Default)]
pub struct Deadline(Option<Instant>);

impl Deadline {
    pub fn within(bound: Duration) -> Self {
        Self(Some(meridian_clock::steady_moment() + bound))
    }

    /// Give `tx`'s next statement what is left, and refuse where nothing is.
    pub fn bounds(self, tx: &mut crate::transaction::Tx<'_>) -> Result<(), NotRead> {
        let Some(by) = self.0 else {
            return Ok(());
        };
        let left = by
            .saturating_duration_since(meridian_clock::steady_moment())
            .as_millis();
        if left == 0 {
            return Err(NotRead::Silent(crate::seat::silent(
                "its answer took longer than its asker waits",
            )));
        }
        tx.batch_execute(&format!("SET LOCAL statement_timeout = {left}"))
            .map_err(silent)
    }
}

/// The map's entries `asked` for that changed after the position `after`,
/// every one where none is named, with the shapes and the position. An entry
/// looked up alone is read after none: it is answered whenever it last
/// changed, and never told that nothing changed.
pub fn read(
    client: &mut postgres::Client,
    after: Option<Position>,
    asked: &Asked,
) -> Result<Page, NotRead> {
    let by = Deadline::default();
    let after = after.filter(|_| asked.alone.is_none()).map(After::from);
    read_as(client, by, after, |unread| unread, |_| Ok(asked.clone()))
}

/// As [`read`], `by` its deadline, for what `asks` says is asked: from what
/// it reads in the same snapshot, each of its statements bounded by the same
/// deadline, or a refusal of its own.
///
/// Where the record stands at `after`, nothing changed and `asks` is not
/// asked: what the asker may see is not read, nor is it refused what it may
/// not. It is told that nothing changed, and nothing of what there is; what
/// it has gained since changed before `after`, and is read from the first.
pub fn read_as<E>(
    client: &mut postgres::Client,
    by: Deadline,
    after: Option<After>,
    refused: impl Fn(NotRead) -> E,
    asks: impl FnOnce(&mut crate::transaction::Tx<'_>) -> Result<Asked, E>,
) -> Result<Page, E> {
    let (newest, changed) = crate::transaction::read(
        client,
        |failed| refused(silent(failed)),
        |tx| {
            let newest = stands(tx, by).map_err(&refused)?;
            let after = held(after, newest).map_err(&refused)?;
            if after == Some(newest.into()) {
                return Ok((newest, None));
            }
            let asked = asks(tx)?;
            let read = read_in(tx, after.as_ref(), &asked, by).map_err(&refused)?;
            let from = after.map_or(0, |after| after.position.sequence);
            Ok((newest, Some((read, from, asked))))
        },
    )?;
    match changed {
        None => Ok(Page {
            position: newest,
            ..Default::default()
        }),
        Some((read, from, asked)) => paged(read, from, newest, &asked).map_err(refused),
    }
}

/// `after`, where the record that stands at `newest` still holds it; none
/// where it is of a record that went back, read again from the first entry.
/// Refused where this record is the one left behind.
fn held(after: Option<After>, newest: Position) -> Result<Option<After>, NotRead> {
    let Some(after) = after else {
        return Ok(None);
    };
    let (named, own) = (after.position.generation, newest.generation);
    if named > own {
        return Err(NotRead::Behind { named, own });
    }
    if named < own || after.position.sequence > newest.sequence {
        return Ok(None);
    }
    match &after.inside {
        Some(inside) if inside.at > newest.sequence => Err(NotRead::Lost {
            inside: inside.at,
            newest: newest.sequence,
        }),
        _ => Ok(Some(after)),
    }
}

/// What the calls answered: each store's shape, the items' rows, and the
/// stores' seats where a row names a group past its store's count.
type Read = (Vec<StoreShape>, Vec<postgres::Row>, Seats);

/// A store's seats and their epochs: its name, the writer group, the epoch.
type Seats = Vec<(String, u32, u64)>;

fn paged(
    (shapes, rows, seats): Read,
    from: u64,
    newest: Position,
    asked: &Asked,
) -> Result<Page, NotRead> {
    let mut total = 0;
    let mut entries = Vec::with_capacity(rows.len());
    for row in &rows {
        if entries.is_empty() {
            total = unsigned(row.try_get(8).map_err(silent)?);
        }
        entries.push(entry(row, &seats).map_err(silent)?);
    }
    let (sequence, inside) = cut(&mut entries, total, from, newest.sequence, asked.bytes_most)?;
    Ok(Page {
        entries,
        position: Position { sequence, ..newest },
        inside,
        shapes,
    })
}

fn silent(failed: postgres::Error) -> NotRead {
    unread("SELECT ownership_map_items", &failed)
}

/// `statement`, of an answer's transaction, `failed`. One cancelled ran past
/// what was left of the answer's bound: the record's silence, in words of
/// its own, and never the mark the bus answers a component's load by.
pub fn unread(statement: &str, failed: &postgres::Error) -> NotRead {
    let said = said(failed);
    NotRead::Silent(if said.contains(crate::serving::CANCELLED) {
        crate::seat::silent(&format!(
            "the read of the owner map ({statement}) did not end while its asker waits"
        ))
    } else {
        format!("the read of the owner map ({statement}): {said}")
    })
}

const POSITION: &str = "SELECT answered, sequence, generation FROM ownership_map_position()";

/// Whether the record's generation was raised for the control database it is
/// on, and where it stands.
fn position(row: &postgres::Row) -> Result<(bool, Position), postgres::Error> {
    Ok((
        row.try_get(0)?,
        Position {
            sequence: unsigned(row.try_get(1)?),
            generation: counted(row.try_get(2)?),
        },
    ))
}

/// Where the record stands, on a control database its generation was raised
/// for.
fn stands(tx: &mut crate::transaction::Tx<'_>, by: Deadline) -> Result<Position, NotRead> {
    by.bounds(tx)?;
    match tx
        .query_typed_one(POSITION, &[])
        .and_then(|row| position(&row))
    {
        Ok((true, position)) => Ok(position),
        Ok((false, _)) => Err(NotRead::NotRaised),
        Err(failed) => Err(silent(failed)),
    }
}

/// The calls, in the one snapshot `tx` reads: the seats only where a row
/// names a group at or past its store's count ([`past`]).
///
/// The entries of one change are put in the order [`Inside`] is of, whatever
/// the database's collation, and those told already left out by that order,
/// never by finding the last told, which may have changed since. The call
/// orders and bounds by the collation, so it is given no bound where what it
/// answers is put in order again here.
fn read_in(
    tx: &mut crate::transaction::Tx<'_>,
    after: Option<&After>,
    asked: &Asked,
    by: Deadline,
) -> Result<Read, NotRead> {
    by.bounds(tx)?;
    let mut shapes = Vec::new();
    for row in tx
        .query_typed(
            "SELECT store, shape_number FROM ownership_map_shapes($1)",
            &[(&asked.stores, Type::TEXT_ARRAY)],
        )
        .map_err(silent)?
    {
        let store: String = row.try_get(0).map_err(silent)?;
        let Some(number) = row.try_get::<_, Option<i64>>(1).map_err(silent)? else {
            return Err(NotRead::NotSeeded(store));
        };
        shapes.push(StoreShape {
            store,
            shape_number: unsigned(number),
        });
    }
    let signed = |sequence| i64::try_from(sequence).unwrap_or(i64::MAX);
    let sequence = after.map_or(0, |after| signed(after.position.sequence));
    let generation =
        after.map(|after| i32::try_from(after.position.generation).unwrap_or(i32::MAX));
    let inside = after.and_then(|after| after.inside.as_ref());
    let told_at = inside.map(|told| signed(told.at));
    let told_store = inside.map(|told| &told.store);
    let told_item = inside.map(|told| &told.item);
    // Every entry there is where some were told: a page counted with those
    // could hold them alone, and nothing of what comes after.
    let entries_most = inside.map_or(ENTRIES_MOST as i32, |_| i32::MAX);
    let (item, account) = match &asked.alone {
        None => (None, None),
        Some(Alone::Item(item)) => (Some(item), None),
        Some(Alone::Account(account)) => (None, Some(account)),
    };
    let read_most = i64::try_from(asked.bytes_most / ENTRY_LEAST).unwrap_or(i64::MAX);
    by.bounds(tx)?;
    let rows = tx
        .query_typed(
            "SELECT store, item, writer_group, state, target_group, generation, epoch,
                    changed_at, untold, writer_groups
               FROM (SELECT m.*, t.told,
                            m.items - count(*) FILTER (WHERE t.told) OVER () AS untold
                       FROM ownership_map_items($1, $2, $3, $4, $5, $6, $7, 2147483647) m
                      CROSS JOIN LATERAL
                            (SELECT m.changed_at IS NOT DISTINCT FROM $8
                                    AND (m.store COLLATE \"C\", m.item COLLATE \"C\")
                                        <= ($9, $10) AS told) t) listed
              WHERE NOT told
              ORDER BY changed_at, store COLLATE \"C\", item COLLATE \"C\"
              LIMIT $11",
            &[
                (&sequence, Type::INT8),
                (&generation, Type::INT4),
                (&asked.stores, Type::TEXT_ARRAY),
                (&asked.datasets, Type::TEXT_ARRAY),
                (&item, Type::TEXT),
                (&account, Type::TEXT),
                (&entries_most, Type::INT4),
                (&told_at, Type::INT8),
                (&told_store, Type::TEXT),
                (&told_item, Type::TEXT),
                (&read_most, Type::INT8),
            ],
        )
        .map_err(silent)?;
    let mut seats = Seats::new();
    if rows.iter().any(|row| !matches!(past(row), Ok(None))) {
        by.bounds(tx)?;
        for row in tx
            .query_typed(
                "SELECT store, writer_group, epoch FROM ownership_map_seats($1)",
                &[(&asked.stores, Type::TEXT_ARRAY)],
            )
            .map_err(silent)?
        {
            let seat = |row: &postgres::Row| -> Result<_, postgres::Error> {
                let (group, epoch) = (row.try_get(1)?, row.try_get(2)?);
                Ok((row.try_get(0)?, counted(group), unsigned(epoch)))
            };
            seats.push(seat(&row).map_err(silent)?);
        }
    }
    Ok((shapes, rows, seats))
}

/// The count of writer groups of `row`'s store, where the row names a group
/// at or past it: the count was lowered, and the row keeps the going group's
/// name. None for every other row, and where the record holds no count.
fn past(row: &postgres::Row) -> Result<Option<u32>, postgres::Error> {
    let named = counted(row.try_get(2)?);
    let count: Option<i32> = row.try_get(9)?;
    Ok(count.map(counted).filter(|count| named >= *count))
}

/// Cut `entries`, of the `total` there are after `from`, to what one answer
/// holds, and say how far it is complete: `watermark` where they are every
/// one there is, the last one's change otherwise. Where they are more bytes
/// than an answer holds, those of whole changes that fit; where the first
/// change alone is more, those of it that fit, complete to `from` still and
/// to the last of them [`Inside`] it.
fn cut(
    entries: &mut Vec<OwnerMapEntry>,
    total: u64,
    from: u64,
    watermark: u64,
    bytes_most: usize,
) -> Result<(u64, Option<Inside>), NotRead> {
    let mut bytes = 0;
    let mut whole = 0;
    let mut past = None;
    for (at, entry) in entries.iter().enumerate() {
        if at > 0 && entries[at - 1].map_position != entry.map_position {
            whole = at;
        }
        // The entry with its field's tag and length.
        let long = entry.encoded_len();
        bytes += 1 + prost::length_delimiter_len(long) + long;
        if bytes > bytes_most {
            past = Some(at);
            break;
        }
    }
    match past {
        Some(0) => {
            let first = entries.swap_remove(0);
            return Err(NotRead::TooLong {
                store: first.store,
                item: first.item,
                bytes_most,
            });
        }
        Some(fits) if whole == 0 => {
            entries.truncate(fits);
            let last = &entries[fits - 1];
            let inside = Inside {
                at: last.map_position,
                store: last.store.clone(),
                item: last.item.clone(),
            };
            return Ok((from, Some(inside)));
        }
        Some(_) => entries.truncate(whole),
        None => {}
    }
    let position = match entries.last() {
        Some(last) if (entries.len() as u64) < total => last.map_position,
        _ => watermark,
    };
    Ok((position, None))
}

fn entry(row: &postgres::Row, seats: &Seats) -> Result<OwnerMapEntry, postgres::Error> {
    let store: String = row.try_get(0)?;
    let item: String = row.try_get(1)?;
    let mut owner = counted(row.try_get(2)?);
    let mut epoch = unsigned(row.try_get(6)?);
    // INTERIM(v32): a row whose writer group is at or past its store's lowered count is answered in the owner map for the group the count places it in, under the greater of the item's epoch and that group's seat's, while the record's row keeps the going group's name; ended by rows part 6, a lowering refused while a going group holds an item
    if let Some(count) = past(row)? {
        // The group that writes it (`groups.rs`, the members' own rule),
        // and the token that group holds for it (M2 2.3): the row's epoch
        // came unjoined, the seat it names being the going group's.
        owner = crate::groups::placed(&store, &item, count);
        let seat = seats
            .iter()
            .find(|(of, group, _)| (of, *group) == (&store, owner))
            .map_or(0, |(_, _, epoch)| *epoch);
        epoch = epoch.max(seat);
    }
    let moving = row.try_get::<_, String>(3)? == "moving";
    let target: Option<i32> = row.try_get(4)?;
    Ok(OwnerMapEntry {
        store,
        item,
        owner_segment: writer(owner),
        generation: counted(row.try_get(5)?),
        epoch,
        state: if moving {
            OwnerMapEntryState::Moving
        } else {
            OwnerMapEntryState::Open
        } as i32,
        target_owner_segment: target
            .filter(|_| moving)
            .map(|target| writer(counted(target)))
            .unwrap_or_default(),
        map_position: unsigned(row.try_get(7)?),
        read_segment: readers(owner),
    })
}

/// The record's numbers, held at 0 or more by its columns' CHECKs.
fn unsigned(value: i64) -> u64 {
    u64::try_from(value).unwrap_or_default()
}

fn counted(value: i32) -> u32 {
    u32::try_from(value).unwrap_or_default()
}

/// Where the record stands, whatever control database it is on: where the
/// tail starts.
fn newest(client: &mut postgres::Client) -> Result<Position, String> {
    client
        .query_one(POSITION, &[])
        .and_then(|row| position(&row))
        .map(|(_, position)| position)
        .map_err(|failed| said(&failed))
}

/// The tail of the owner map: each entry a committed change touched, told
/// once, in the record's order. It starts at the record's newest change; an
/// asker that wants what came before, or missed one, reads. A record that went
/// back is told from the first, since what the tail keeps is a [`Position`].
pub struct Tail;

impl Tail {
    /// Run the tail over `stores` on a thread of its own, for as long as the
    /// process, telling `tell` each entry. Where `tell` fails, the change is
    /// told again whole.
    pub fn spawn(
        url: String,
        stores: Vec<String>,
        tell: impl Fn(&OwnerMapEntry) -> Result<(), String> + Send + 'static,
    ) -> std::thread::JoinHandle<()> {
        std::thread::Builder::new()
            .name("owner-map-tail".into())
            .spawn(move || {
                // Kept across a lost connection: what committed meanwhile is
                // told late, not missed.
                let mut after = None;
                loop {
                    if let Err(failed) = Self::run(&url, &stores, &tell, &mut after) {
                        tracing::warn!(%failed, "the owner map's tail stopped; starting it again");
                    }
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "the tail's thread, before it starts again: its connection is closed"
                    )]
                    meridian_clock::wait_on_own_thread(Duration::from_secs(1));
                }
            })
            .expect("a thread for the owner map's tail")
    }

    fn run(
        url: &str,
        stores: &[String],
        tell: &impl Fn(&OwnerMapEntry) -> Result<(), String>,
        held: &mut Option<Position>,
    ) -> Result<(), String> {
        use postgres::fallible_iterator::FallibleIterator;
        let config = crate::database_config(url).map_err(|e| e.to_string())?;
        let tls = crate::tls::database_tls().map_err(|e| e.to_string())?;
        let mut client = config.connect(tls).map_err(|e| e.to_string())?;
        client
            .batch_execute(&format!("LISTEN {CHANGES_CHANNEL}"))
            .map_err(|e| e.to_string())?;
        let mut after = match *held {
            Some(after) => after,
            None => newest(&mut client)?,
        };
        *held = Some(after);
        let asked = Asked {
            stores: stores.to_vec(),
            // Told one by one: no answer's size bounds a page of it.
            bytes_most: usize::MAX,
            ..Default::default()
        };
        loop {
            // Read before the first wait, for what committed while no
            // connection listened, and after each one.
            loop {
                let page = read(&mut client, Some(after), &asked).map_err(|e| e.to_string())?;
                for entry in &page.entries {
                    tell(entry)?;
                }
                after = page.position;
                *held = Some(after);
                if page.entries.is_empty() {
                    break;
                }
            }
            // Woken by a commit, or every few seconds whatever: a
            // notification lost is a change told late, never missed.
            let mut heard = client.notifications();
            heard
                .timeout_iter(std::time::Duration::from_secs(5))
                .next()
                .map_err(|e| e.to_string())?;
            while let Ok(Some(_)) = heard.iter().next() {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(position: u64, item: &str) -> OwnerMapEntry {
        OwnerMapEntry {
            store: "lake".into(),
            item: item.into(),
            owner_segment: "g0".into(),
            map_position: position,
            ..Default::default()
        }
    }

    type Cut = (Vec<OwnerMapEntry>, u64, Option<Inside>);

    /// `held` cut, of `total` after position 2, the record's newest 9.
    fn cut_to(mut held: Vec<OwnerMapEntry>, total: u64, bytes_most: usize) -> Result<Cut, NotRead> {
        let (position, inside) = cut(&mut held, total, 2, 9, bytes_most)?;
        Ok((held, position, inside))
    }

    /// An answer holding every entry there is, is complete to the record's
    /// newest change; one holding a page of them, to its last entry's.
    #[test]
    fn a_page_is_complete_to_the_last_change_it_holds() {
        let both = vec![at(3, "a"), at(5, "b")];
        let page = |entries, total| cut_to(entries, total, 1024).unwrap();
        assert_eq!(page(both.clone(), 2), (both.clone(), 9, None));
        assert_eq!(page(both.clone(), 7), (both, 5, None));
        assert_eq!(page(Vec::new(), 0), (Vec::new(), 9, None));
    }

    /// An answer past the payload is cut back to the whole changes that fit.
    #[test]
    fn an_answer_past_the_payload_is_cut_between_two_changes() {
        let long = "x".repeat(300);
        let held = vec![at(3, &long), at(4, &long), at(5, &long), at(5, "b")];
        let (entries, position, inside) = cut_to(held, 4, 900).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!((position, inside), (4, None));
    }

    /// The payload is measured, never a count of entries: what an answer
    /// holds is inside the bytes asked, to the byte.
    #[test]
    fn an_answer_is_measured_in_the_bytes_it_is_sent_as() {
        let held: Vec<OwnerMapEntry> = (1..=40).map(|n| at(n, &"y".repeat(n as usize))).collect();
        let sent = |entries: &[OwnerMapEntry]| {
            meridian_domain::v1::ReadOwnerMapReply {
                entries: entries.to_vec(),
                ..Default::default()
            }
            .encoded_len()
        };
        let exactly = sent(&held);
        assert_eq!(cut_to(held.clone(), 40, exactly).unwrap().0.len(), 40);
        assert_eq!(cut_to(held, 40, exactly - 1).unwrap().0.len(), 39);
    }

    /// One change that touched more than an answer holds is cut inside it:
    /// complete no further than it was read on from, and to its last entry
    /// told. One entry that no answer holds is refused by name.
    #[test]
    fn one_change_past_the_payload_is_cut_inside_it() {
        let long = "x".repeat(600);
        let held = vec![at(5, "a"), at(5, "b"), at(5, &long), at(6, "c")];
        let (entries, position, inside) = cut_to(held, 8, 500).unwrap();
        assert_eq!(entries.len(), 2);
        let last = Inside {
            at: 5,
            store: "lake".into(),
            item: "b".into(),
        };
        assert_eq!((position, inside), (2, Some(last)));

        let refused = cut_to(vec![at(5, &long), at(5, "b")], 2, 500).unwrap_err();
        let refused = refused.to_string();
        for named in ["lake's entry for xxx", "500 bytes"] {
            assert!(refused.contains(named), "{named}: {refused}");
        }
    }
}
