//! The owner map as the record holds it (M5 5.1, 4.3; M2 2.3): the calls of
//! `ownership_map_items` and `ownership_map_shapes`, as the contract's
//! entries, for the conductor to answer an asker with no login to the
//! control database.
//!
//! Read in one repeatable-read transaction, so the entries, the stores'
//! shapes and the position are of one snapshot, and bounded: a page of
//! [`ENTRIES_MOST`] entries, inside the bytes the broker carries, cut only
//! between two of the record's changes. The position answered is how far the answer is
//! complete, so an asker reads on after it until an answer holds no entry.
//!
//! A position the record has not reached, or answered in another generation,
//! was answered by a record that has since gone back, and is answered from
//! the first. A control database the
//! generation was not raised for answers nothing (M2 6.4).

use std::time::{Duration, Instant};

use meridian_bus::routing::{readers, writer};
use meridian_domain::v1::{OwnerMapEntry, OwnerMapEntryState, StoreShape};
use postgres::types::Type;
use prost::Message;

use crate::generation::said;

/// Where the record announces a change a map entry can show, once it
/// commits.
const CHANGES_CHANNEL: &str = "ownership_changes";

/// The entries a page holds at most, but for those one change touched
/// together.
pub const ENTRIES_MOST: usize = 2048;

/// What of the broker's payload is left for an answer's envelope and shapes.
pub const HEADROOM: usize = 16 * 1024;

/// Fewer bytes than any entry takes: how many entries are read at most, so
/// that what is read is bounded and the bytes alone decide what is answered.
const ENTRY_LEAST: usize = 16;

/// The store whose accounts the record places.
pub const BOOK: &str = "bor";

/// What an asker asks of the map, inside what it may see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Asked {
    /// The entries changed after this sequence; 0 from the first.
    pub after: u64,
    /// The generation that sequence was answered in; none where the asker
    /// can't say it, and a record that went back and has caught up to the
    /// sequence is then not seen.
    pub generation: Option<u32>,
    /// The stores whose entries are answered.
    pub stores: Vec<String>,
    /// The lake's datasets whose entries are answered; every one where none.
    pub datasets: Option<Vec<String>>,
    /// One entry looked up alone, or none.
    pub alone: Option<Alone>,
    /// The bytes of entries an answer holds at most: what the broker
    /// carries less [`HEADROOM`].
    pub bytes_most: usize,
}

impl Default for Asked {
    fn default() -> Self {
        Self {
            after: 0,
            generation: None,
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
/// record's order, and how far that is complete: a sequence, in a
/// generation.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Page {
    pub entries: Vec<OwnerMapEntry>,
    pub position: u64,
    pub generation: u32,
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
    /// The record holds no passed seed for the store (M2 2.5): its items
    /// are not all here yet.
    NotSeeded(String),
    /// One change touched more entries than an answer can hold, and a page
    /// is cut only between two changes. Names the first of them.
    TooMany {
        store: String,
        owner_segment: String,
        position: u64,
        entries: u64,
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
            NotRead::NotSeeded(store) => write!(
                f,
                "the owner map was not read: the ownership record's seed for {store} has not \
                 passed, so it does not hold every item of it yet"
            ),
            NotRead::TooMany {
                store,
                owner_segment,
                position,
                entries,
                bytes_most,
            } => write!(
                f,
                "the owner map was not read: the change at position {position} touched {entries} \
                 entries, {store}'s in {owner_segment} among them, more than one answer holds \
                 ({bytes_most} bytes), and an answer is never cut inside a change"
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
        Self(Some(Instant::now() + bound))
    }

    /// Give `tx`'s next statement what is left, and refuse where nothing is.
    pub fn bounds(self, tx: &mut crate::transaction::Tx<'_>) -> Result<(), NotRead> {
        let Some(by) = self.0 else {
            return Ok(());
        };
        let left = by.saturating_duration_since(Instant::now()).as_millis();
        if left == 0 {
            return Err(NotRead::Silent(crate::seat::silent(
                "its answer took longer than its asker waits",
            )));
        }
        tx.batch_execute(&format!("SET LOCAL statement_timeout = {left}"))
            .map_err(silent)
    }
}

/// The map's entries `asked` for, with the shapes and the position.
pub fn read(client: &mut postgres::Client, asked: &Asked) -> Result<Page, NotRead> {
    let by = Deadline::default();
    read_as(client, by, |unread| unread, |_| Ok(asked.clone()))
}

/// As [`read`], `by` its deadline, for what `asks` says is asked: from what
/// it reads in the same snapshot, each of its statements bounded by the same
/// deadline, or a refusal of its own.
pub fn read_as<E>(
    client: &mut postgres::Client,
    by: Deadline,
    refused: impl Fn(NotRead) -> E,
    asks: impl FnOnce(&mut crate::transaction::Tx<'_>) -> Result<Asked, E>,
) -> Result<Page, E> {
    let (read, bytes_most) = crate::transaction::read(
        client,
        |failed| refused(silent(failed)),
        |tx| {
            let asked = asks(tx)?;
            let read = read_in(tx, &asked, by).map_err(&refused)?;
            Ok((read, asked.bytes_most))
        },
    )?;
    paged(read, bytes_most).map_err(refused)
}

/// Where the record stood: its newest change, and its generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Newest {
    sequence: u64,
    generation: u32,
}

/// What the two calls answered: each store's shape, where the record stood,
/// and the items' rows.
type Read = (Vec<StoreShape>, Newest, Vec<postgres::Row>);

fn paged((shapes, newest, rows): Read, bytes_most: usize) -> Result<Page, NotRead> {
    let (mut total, mut together) = (0, 0);
    let mut entries = Vec::with_capacity(rows.len());
    for row in &rows {
        if entries.is_empty() {
            total = unsigned(row.try_get(8).map_err(silent)?);
            together = unsigned(row.try_get(9).map_err(silent)?);
        }
        entries.push(entry(row).map_err(silent)?);
    }
    let (entries, position) = cut(entries, total, together, newest.sequence, bytes_most)?;
    Ok(Page {
        entries,
        position,
        generation: newest.generation,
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

/// The two calls, in the one snapshot `tx` reads, on a control database the
/// record's generation was raised for.
fn read_in(
    tx: &mut crate::transaction::Tx<'_>,
    asked: &Asked,
    by: Deadline,
) -> Result<Read, NotRead> {
    by.bounds(tx)?;
    let raised = tx
        .query_typed_one("SELECT ownership_identity_answered()", &[])
        .and_then(|row| row.try_get::<_, Option<bool>>(0))
        .map_err(silent)?;
    if raised != Some(true) {
        return Err(NotRead::NotRaised);
    }
    by.bounds(tx)?;
    let mut shapes = Vec::new();
    let mut newest = Newest::default();
    for row in tx
        .query_typed(
            "SELECT store, shape_number, watermark, generation FROM ownership_map_shapes($1)",
            &[(&asked.stores, Type::TEXT_ARRAY)],
        )
        .map_err(silent)?
    {
        let store: String = row.try_get(0).map_err(silent)?;
        let Some(number) = row.try_get::<_, Option<i64>>(1).map_err(silent)? else {
            return Err(NotRead::NotSeeded(store));
        };
        newest = Newest {
            sequence: unsigned(row.try_get(2).map_err(silent)?),
            generation: counted(row.try_get(3).map_err(silent)?),
        };
        shapes.push(StoreShape {
            store,
            shape_number: unsigned(number),
        });
    }
    let (item, account) = match &asked.alone {
        None => (None, None),
        Some(Alone::Item(item)) => (Some(item), None),
        Some(Alone::Account(account)) => (None, Some(account)),
    };
    by.bounds(tx)?;
    let rows = tx
        .query_typed(
            "SELECT store, item, writer_group, state, target_group, generation, epoch,
                    changed_at, items, together
               FROM ownership_map_items($1, $2, $3, $4, $5, $6, $7, $8)",
            &[
                (&i64::try_from(asked.after).unwrap_or(i64::MAX), Type::INT8),
                (
                    &asked
                        .generation
                        .map(|held| i32::try_from(held).unwrap_or(i32::MAX)),
                    Type::INT4,
                ),
                (&asked.stores, Type::TEXT_ARRAY),
                (&asked.datasets, Type::TEXT_ARRAY),
                (&item, Type::TEXT),
                (&account, Type::TEXT),
                (&(ENTRIES_MOST as i32), Type::INT4),
                (
                    &i32::try_from(asked.bytes_most / ENTRY_LEAST).unwrap_or(i32::MAX),
                    Type::INT4,
                ),
            ],
        )
        .map_err(silent)?;
    Ok((shapes, newest, rows))
}

/// The entries one answer holds, and how far it is complete: `watermark`
/// where they are every one there is, the last one's change otherwise.
/// Where they are more bytes than an answer holds, those of whole changes
/// that fit; where the first change alone, `together` entries, is more,
/// refused by name.
// INTERIM(v32): a change past one answer is refused by name until bundle 32.1's cursor inside a position
fn cut(
    mut entries: Vec<OwnerMapEntry>,
    total: u64,
    together: u64,
    watermark: u64,
    bytes_most: usize,
) -> Result<(Vec<OwnerMapEntry>, u64), NotRead> {
    let mut bytes = 0;
    let mut whole = 0;
    let mut fits = true;
    for (at, entry) in entries.iter().enumerate() {
        if at > 0 && entries[at - 1].map_position != entry.map_position {
            whole = at;
        }
        // The entry with its field's tag and length.
        let long = entry.encoded_len();
        bytes += 1 + prost::length_delimiter_len(long) + long;
        if bytes > bytes_most {
            fits = false;
            break;
        }
    }
    if !fits {
        if whole == 0 {
            let first = entries.swap_remove(0);
            return Err(NotRead::TooMany {
                store: first.store,
                owner_segment: first.owner_segment,
                position: first.map_position,
                entries: together,
                bytes_most,
            });
        }
        entries.truncate(whole);
    }
    let position = match entries.last() {
        Some(last) if (entries.len() as u64) < total => last.map_position,
        _ => watermark,
    };
    Ok((entries, position))
}

fn entry(row: &postgres::Row) -> Result<OwnerMapEntry, postgres::Error> {
    let owner = counted(row.try_get(2)?);
    let moving = row.try_get::<_, String>(3)? == "moving";
    let target: Option<i32> = row.try_get(4)?;
    Ok(OwnerMapEntry {
        store: row.try_get(0)?,
        item: row.try_get(1)?,
        owner_segment: writer(owner),
        generation: counted(row.try_get(5)?),
        epoch: unsigned(row.try_get(6)?),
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

/// Where the record stands: where the tail starts.
fn newest(client: &mut postgres::Client) -> Result<Newest, String> {
    client
        .query_one(
            "SELECT watermark, generation FROM ownership_map_shapes(ARRAY[$1])",
            &[&BOOK],
        )
        .and_then(|row| {
            Ok(Newest {
                sequence: unsigned(row.try_get(0)?),
                generation: counted(row.try_get(1)?),
            })
        })
        .map_err(|failed| said(&failed))
}

/// The tail of the owner map: each entry a committed change touched, told
/// once, in the record's order. It starts at the record's newest change; an
/// asker that wants what came before, or missed one, reads. The generation is
/// kept beside the position, so a record that went back is told from the
/// first, one that has caught up to the position too.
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
                    std::thread::sleep(std::time::Duration::from_secs(1));
                }
            })
            .expect("a thread for the owner map's tail")
    }

    fn run(
        url: &str,
        stores: &[String],
        tell: &impl Fn(&OwnerMapEntry) -> Result<(), String>,
        held: &mut Option<Newest>,
    ) -> Result<(), String> {
        use postgres::fallible_iterator::FallibleIterator;
        let config = crate::database_config(url).map_err(|e| e.to_string())?;
        let tls = crate::tls::database_tls().map_err(|e| e.to_string())?;
        let mut client = config.connect(tls).map_err(|e| e.to_string())?;
        client
            .batch_execute(&format!("LISTEN {CHANGES_CHANNEL}"))
            .map_err(|e| e.to_string())?;
        let from = match *held {
            Some(from) => from,
            None => newest(&mut client)?,
        };
        *held = Some(from);
        let mut asked = Asked {
            after: from.sequence,
            generation: Some(from.generation),
            stores: stores.to_vec(),
            // Told one by one: no answer's size bounds a page of it.
            bytes_most: usize::MAX,
            ..Default::default()
        };
        loop {
            // Read before the first wait, for what committed while no
            // connection listened, and after each one.
            loop {
                let page = read(&mut client, &asked).map_err(|e| e.to_string())?;
                for entry in &page.entries {
                    tell(entry)?;
                }
                asked.after = page.position;
                asked.generation = Some(page.generation);
                *held = Some(Newest {
                    sequence: page.position,
                    generation: page.generation,
                });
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

    /// An answer holding every entry there is, is complete to the record's
    /// newest change; one holding a page of them, to its last entry's.
    #[test]
    fn a_page_is_complete_to_the_last_change_it_holds() {
        let both = vec![at(3, "a"), at(5, "b")];
        let page = |entries, total| cut(entries, total, 1, 9, 1024).unwrap();
        assert_eq!(page(both.clone(), 2), (both.clone(), 9));
        assert_eq!(page(both.clone(), 7), (both, 5));
        assert_eq!(page(Vec::new(), 0), (Vec::new(), 9));
    }

    /// An answer past the payload is cut back to the whole changes that fit.
    #[test]
    fn an_answer_past_the_payload_is_cut_between_two_changes() {
        let long = "x".repeat(300);
        let held = vec![at(3, &long), at(4, &long), at(5, &long), at(5, "b")];
        let (entries, position) = cut(held, 4, 1, 9, 900).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(position, 4);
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
        assert_eq!(cut(held.clone(), 40, 1, 99, exactly).unwrap().0.len(), 40);
        assert_eq!(cut(held, 40, 1, 99, exactly - 1).unwrap().0.len(), 39);
    }

    /// One change that touched more than an answer holds is refused by
    /// name: cut inside it, the asker would read on past the rest of it.
    #[test]
    fn one_change_past_the_payload_is_refused_by_name() {
        let long = "x".repeat(600);
        let held = vec![at(5, &long), at(5, &long), at(5, "b")];
        let refused = cut(held, 8, 3, 9, 1000).unwrap_err().to_string();
        for named in [
            "position 5",
            "3 entries",
            "lake's in g0",
            "1000 bytes",
            "never cut",
        ] {
            assert!(refused.contains(named), "{named}: {refused}");
        }
    }
}
