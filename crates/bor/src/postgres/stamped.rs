//! A partition's head as a mark names it, and the heads a read replica's
//! record read says it was answered at, from the snapshots it read (contract v30, stage C2; the resilience spec's section
//! 5): each under its owner's token (M2 section 5, rules 1, 3 and 4).

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;

use meridian_bus::read_after::Head;
use postgres::{GenericClient, Row, Transaction};

use super::{unavailable, PostgresStore};
use crate::store::{Mark, Result, StoreError};

/// Every partition's head here, as a mark names it: a let-go row's too, said
/// to be one ([`Head::let_go`]), since one not named is behind every mark.
// INTERIM(v33): from a move's close to its open every row of a partition is let go and decides nothing: a reader that heard neither the raise nor a page of an owner whose failover lost a tail just before the close keeps what was lost until its first look after the open, and answers from it a read naming no mark; and over several databases with no record to name the source's row, a mark made meanwhile is compared by its sequence alone (by reading, no test); ended by a ruling on whether the let-go row the record names holds a reader that stands under a lower token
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
/// And whether it is let go.
const HEAD: &str = "partition, sequence, generation, epoch, state";

/// A row of [`HEAD`]. One that names no epoch, as a head pointed to another
/// database can, says no token.
fn head_of(row: &Row) -> (String, Head) {
    let head = Head {
        sequence: row.get::<_, i64>(1).max(0) as u64,
        generation: row.get::<_, i32>(2).max(0) as u32,
        epoch: row.get::<_, i64>(3).max(0) as u64,
        let_go: row.get::<_, &str>(4) == meridian_changes::moves::LET_GO,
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
    /// owner: the lower sequence there, with no token. One let go there
    /// neither lowers the owner's nor takes its token from it. One let go
    /// here since the snapshot before is the row that was open, and is noted
    /// as any is: what was read of it while open stays its owner's.
    fn note(&mut self, partition: String, database: u32, head: Head) {
        let Some((of, at)) = self.heads.get_mut(&partition) else {
            self.heads.insert(partition, (database, head));
            return;
        };
        match (at.let_go, head.let_go) {
            (false, true) if *of != database => return,
            (true, false) if *of != database => {
                (*of, *at) = (database, head);
                return;
            }
            _ => {}
        }
        let lower = at.sequence.min(head.sequence);
        let let_go = at.let_go && head.let_go;
        if (at.generation, at.epoch) == (head.generation, head.epoch) {
            (at.sequence, at.let_go) = (lower, let_go);
            return;
        }
        // Each past the other but by its sequence: both say a token.
        let said = |head: &Head| head.generation != 0 && head.epoch != 0;
        if *of == database && said(at) && said(&head) {
            self.raised.get_or_insert(partition);
        }
        *at = match (at.let_go, head.let_go) {
            // Opened here since: the owner's token, no further on than the
            // snapshot before had it.
            (true, false) => Head {
                sequence: lower,
                ..head
            },
            _ => Head {
                let_go,
                ..lower.into()
            },
        };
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
            ..Head::default()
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

    /// A row let go neither lowers its owner's mark nor takes its token from
    /// it, whichever is read first; two let go are marked as any two copies.
    #[test]
    fn a_let_go_row_never_lowers_or_strips_an_owners_mark() {
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        let owner = at(1, 7, 85);
        for copy in [at(0, 0, 90), at(1, 0, 60), at(1, 6, 90)].map(let_go) {
            for snapshots in [[(0, owner), (1, copy)], [(1, copy), (0, owner)]] {
                assert_eq!(noted(&snapshots), (Some(owner), false), "{copy:?}");
            }
        }
        // The one row, let go since the snapshot before and opened again.
        let closed = let_go(at(1, 5, 100));
        let reopened = noted(&[(0, closed), (0, at(1, 5, 101))]);
        assert_eq!(reopened, (Some(at(1, 5, 100)), false));
        assert!(noted(&[(0, closed), (0, at(1, 6, 101))]).1);
        let opened = noted(&[(0, let_go(at(0, 1, 100))), (0, at(1, 6, 101))]);
        assert_eq!(opened, (Some(at(1, 6, 100)), false));
        let both = noted(&[(0, closed), (1, let_go(at(1, 0, 90)))]);
        assert_eq!(both, (Some(let_go(at(0, 0, 90))), false));
    }

    /// A row let go since the snapshot before, in its own database, is that
    /// one row still: the lower sequence, and no answer under two tokens.
    /// Before, the higher was kept, and a raise between the two went unsaid.
    #[test]
    fn a_row_let_go_since_the_snapshot_before_is_marked_as_any_other() {
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        let open = at(1, 5, 100);
        assert!(noted(&[(0, open), (0, let_go(at(1, 6, 85)))]).1);
        let lower = noted(&[(0, open), (0, let_go(at(1, 5, 85)))]);
        assert_eq!(lower, (Some(at(1, 5, 85)), false));
        let unsaid = noted(&[(0, open), (0, let_go(at(0, 0, 90)))]);
        assert_eq!(unsaid, (Some(at(0, 0, 90)), false));
        // Read while it was its owner's, so never above that: the target's,
        // opened further on, is another database's copy to it.
        let closed = let_go(at(1, 5, 101));
        let moved = noted(&[(0, open), (0, closed), (1, at(1, 7, 110))]);
        assert_eq!(moved, (Some(at(0, 0, 100)), false));
    }

    /// Every row let go, from a move's close to its open: the source's, read
    /// alone, is marked under the token it was closed under. Beside another
    /// database's copy of it, whichever is read first, the lower sequence
    /// under none: which of the two is the source's is not known here.
    #[test]
    fn a_closed_partitions_row_read_alone_is_marked_under_its_token() {
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        let source = let_go(at(1, 6, 90));
        let alone = noted(&[(0, source), (0, let_go(at(1, 6, 90)))]);
        assert_eq!(alone, (Some(source), false));
        for copy in [at(0, 0, 90), at(1, 0, 90), at(1, 5, 95)].map(let_go) {
            for snapshots in [[(0, source), (1, copy)], [(1, copy), (0, source)]] {
                let marked = (Some(let_go(90.into())), false);
                assert_eq!(noted(&snapshots), marked, "{copy:?}");
            }
        }
    }
}
