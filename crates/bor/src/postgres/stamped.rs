//! A partition's head as a mark names it, and the heads a read replica's
//! record read says it was answered at, from the snapshots it read (contract v30, stage C2; the resilience spec's section
//! 5): each under its owner's token (M2 section 5, rules 1, 3 and 4).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use meridian_bus::read_after::Head;
use postgres::{GenericClient, Row, Transaction};

use super::{unavailable, PostgresStore};
use crate::store::{Mark, Result};

/// Every partition's head here, as a mark names it.
pub(super) fn heads_of(client: &mut impl GenericClient) -> Result<Mark> {
    Ok(client
        .query(&format!("SELECT {HEAD} FROM book_partition_head"), &[])
        .map_err(unavailable)?
        .iter()
        .map(head_of)
        .collect())
}

/// A partition's head as a mark names it: its sequence and the token it is
/// under, of one row, so never one owner's sequence beside another's token.
const HEAD: &str = "partition, sequence, generation, epoch";

/// A row of [`HEAD`]. One that names no epoch, as a head pointed to another
/// database can, says no token.
fn head_of(row: &Row) -> (String, Head) {
    let head = Head {
        sequence: row.get::<_, i64>(1).max(0) as u64,
        generation: row.get::<_, i32>(2).max(0) as u32,
        epoch: row.get::<_, i64>(3).max(0) as u64,
    };
    (row.get(0), head)
}

/// [`heads_of`], of `partitions` alone.
pub(super) fn heads_among(client: &mut impl GenericClient, partitions: &[String]) -> Result<Mark> {
    Ok(client
        .query(
            &format!("SELECT {HEAD} FROM book_partition_head WHERE partition = ANY($1)"),
            &[&partitions],
        )
        .map_err(unavailable)?
        .iter()
        .map(head_of)
        .collect())
}

thread_local! {
    /// Whether a read on this thread is to say the heads of its own
    /// snapshots: a record read on a read replica.
    static STAMPING: Cell<bool> = const { Cell::new(false) };
    /// The heads its snapshots read; none where none read any.
    static SNAPSHOT_HEADS: RefCell<Option<Noted>> = const { RefCell::new(None) };
}

/// The heads of the snapshots one read answered from: each partition's, no
/// higher than any of them had it.
#[derive(Default)]
struct Noted {
    heads: BTreeMap<String, Head>,
}

impl Noted {
    /// `head` of `partition`, in another snapshot of the read's: the lower
    /// sequence, under the token both say, or none.
    fn note(&mut self, partition: String, head: Head) {
        let at = self.heads.entry(partition).or_insert(head);
        let lower = at.sequence.min(head.sequence);
        if (at.generation, at.epoch) == (head.generation, head.epoch) {
            at.sequence = lower;
            return;
        }
        *at = lower.into();
    }
}

/// The next reads on this thread each answer from one repeatable-read
/// snapshot and say its partitions' head rows ([`snapshot_heads`]): a read
/// replica's record read. Its watermark is then exact, with no write position
/// mapped: the head rows replicate with the entries, as the lake's do.
pub fn stamp_from_snapshot() {
    STAMPING.with(|stamping| stamping.set(true));
    SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take());
}

/// The heads the reads since [`stamp_from_snapshot`] answered from, each the
/// lowest any of them read; none where none read any. Stops the stamping.
pub fn snapshot_heads() -> Option<Mark> {
    STAMPING.with(|stamping| stamping.set(false));
    let noted = SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take());
    noted.map(|noted| noted.heads)
}

pub(super) fn stamping() -> bool {
    STAMPING.with(Cell::get)
}

impl PostgresStore {
    /// In a read's repeatable-read transaction: the head rows from the same
    /// snapshot the read answers from, kept for [`snapshot_heads`]. Held to
    /// a share of several databases, those of its partitions alone: another's
    /// row here is a copy, and no head of what is answered.
    pub(super) fn note_snapshot(&self, tx: &mut Transaction<'_>) -> Result<()> {
        let heads = heads_of(tx)?;
        SNAPSHOT_HEADS.with(|noted| {
            let mut noted = noted.borrow_mut();
            let noted = noted.get_or_insert_with(Noted::default);
            for (partition, head) in heads {
                if super::shares::answers_for(&partition) {
                    noted.note(partition, head);
                }
            }
        });
        Ok(())
    }
}
