//! A partition's head as a mark names it, and the heads a read replica's
//! record read says it was answered at, from the snapshots it read (contract v30, stage C2; the resilience spec's section
//! 5): each under its owner's token (M2 section 5, rules 1, 3 and 4).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use meridian_bus::read_after::Head;
use postgres::{GenericClient, Row, Transaction};

use super::{unavailable, PostgresStore};
use crate::store::{Mark, Result, StoreError};

/// Every partition's head here, as a mark names it: a let-go row's too.
// INTERIM(v33): a head does not say that its row is let go, so one a move left at (0,0,90) stands before its owner's (1,7,85) once a failover there lost the tail: a follower keeps 86 to 90 and says it is ready until it hears a page of the owner's epoch of what it applied, or the writer's epoch risen, and reads back what it holds, then under the old token until a look past 90, its reads naming the owner's answered from the primary; and a caller's mark is past what its page was read at, its next read refused until the owner passes 90 (the caller's by reading, no test); the row cannot be left out alone, since from a move's close to its open every database's row of the partition is let go, and a partition not named is behind every mark, read from 0 by a listing's look for moves, and passed over by a reconcile that then calls itself whole; ended by a head that says it is let go, an owner's taken before it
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
/// higher than any of them had it, and the database it is of.
#[derive(Default)]
struct Noted {
    heads: BTreeMap<String, (u32, Head)>,
    /// A partition its database had under two tokens.
    raised: Option<String>,
}

impl Noted {
    /// `head` of `partition`, in another snapshot of the read's, of the
    /// database numbered `database`. Under the token noted before, or where
    /// either says none, the lower sequence. Under another in the same
    /// database, the partition changed owner between the two and one mark
    /// names neither: (5, 100) then (6, 85) is at no head of its history
    /// that both were read at. A copy in another database is no change of
    /// owner: the lower sequence there, with no token.
    fn note(&mut self, partition: String, database: u32, head: Head) {
        let Some((of, at)) = self.heads.get_mut(&partition) else {
            self.heads.insert(partition, (database, head));
            return;
        };
        let lower = at.sequence.min(head.sequence);
        if (at.generation, at.epoch) == (head.generation, head.epoch) {
            at.sequence = lower;
            return;
        }
        // Each past the other but by its sequence: both say a token.
        let said = |head: &Head| head.generation != 0 && head.epoch != 0;
        if *of == database && said(at) && said(&head) {
            self.raised.get_or_insert(partition);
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
/// Refused where a partition was read under two tokens: what those reads
/// answered is no answer, and is read again (M2 section 5, rule 4).
pub fn snapshot_heads() -> Result<Option<Mark>> {
    STAMPING.with(|stamping| stamping.set(false));
    let Some(noted) = SNAPSHOT_HEADS.with(|heads| heads.borrow_mut().take()) else {
        return Ok(None);
    };
    if let Some(partition) = noted.raised {
        return Err(StoreError::Unavailable(format!(
            "partition {partition} was taken over, or restored, while the read was answered: ask \
             again"
        )));
    }
    let heads = noted.heads.into_iter();
    Ok(Some(heads.map(|(p, (_, head))| (p, head)).collect()))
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
        // What a test arms to raise a partition between two snapshots.
        meridian_changes::moves::points::reached("book.read.stamped", "book")
            .map_err(StoreError::Unavailable)?;
        let heads = heads_of(tx)?;
        let database = self.database_number();
        SNAPSHOT_HEADS.with(|noted| {
            let mut noted = noted.borrow_mut();
            let noted = noted.get_or_insert_with(Noted::default);
            for (partition, head) in heads {
                if super::shares::answers_for(&partition) {
                    noted.note(partition, database, head);
                }
            }
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(generation: u32, epoch: u64, sequence: u64) -> Head {
        Head {
            generation,
            epoch,
            sequence,
        }
    }

    fn noted(snapshots: &[(u32, Head)]) -> (Option<Head>, bool) {
        let mut noted = Noted::default();
        for (database, head) in snapshots {
            noted.note("P0".into(), *database, *head);
        }
        let is = noted.heads.get("P0").map(|(_, head)| *head);
        (is, noted.raised.is_some())
    }

    /// Two snapshots of one read: the lower sequence under one token; no
    /// answer under two; the sequence alone where either says none, or the
    /// other is another database's copy.
    #[test]
    fn two_snapshots_of_one_read_are_marked_at_the_lower_or_not_at_all() {
        let one = noted(&[(0, at(1, 5, 100)), (0, at(1, 5, 85))]);
        assert_eq!(one, (Some(at(1, 5, 85)), false));
        assert!(noted(&[(0, at(1, 5, 100)), (0, at(1, 6, 85))]).1);
        assert!(noted(&[(0, at(1, 5, 100)), (0, at(2, 5, 100))]).1);
        let unsaid = noted(&[(0, at(1, 5, 100)), (0, at(1, 0, 120))]);
        assert_eq!(unsaid, (Some(at(0, 0, 100)), false));
        let copied = noted(&[(0, at(1, 5, 100)), (1, at(1, 6, 105))]);
        assert_eq!(copied, (Some(at(0, 0, 100)), false));
    }
}
