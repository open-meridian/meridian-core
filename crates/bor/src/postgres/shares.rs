//! A database's share of a read of every account, over several databases
//! (step 3d; section 6.4; M2 section 5, rules 3 and 4): which accounts it
//! answers for, and whether what it answered for was still written there.

use std::collections::{BTreeMap, BTreeSet};

use meridian_changes::token::Token;
use postgres::Transaction;

use super::{
    entry_of, keep_snapshot, mark_params, stamping, unavailable, PostgresStore, Replayed,
    ENTRY_COLUMNS,
};
use crate::book::Book;
use crate::store::{Mark, Result, StoreError};

thread_local! {
    /// This database's share of a read of every account that fans out over
    /// several databases ([`answering_for`]), or of one naming an account
    /// ([`answering_naming`]), and what its snapshots showed so far.
    static WRITTEN_HERE: std::cell::RefCell<Option<Answering>> =
        const { std::cell::RefCell::new(None) };
}

/// A read answering a database's share, and what [`look`] noted of it.
struct Answering {
    share: Share,
    /// The partitions of the share found crossed.
    crossed: BTreeSet<String>,
    /// The account the read names; none where it is of every account.
    naming: Option<String>,
    /// The partition that account's row here names, in each snapshot; none
    /// in one that holds no row of it.
    rows: Vec<Option<String>>,
}

/// A database's share of a read of every account over several databases
/// (step 3d; the review's C5): the accounts placed in the partitions it
/// writes, but those it is told to leave to another, and the accounts it
/// is told to answer for besides -- an account between its move's close and
/// its open, whose close here names a target that has not opened it yet,
/// read here at its source and left out at its target (m9).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Share {
    /// The partitions this database writes.
    pub partitions: Vec<String>,
    /// Accounts answered here besides: closed here toward a database that
    /// has not opened them.
    pub also: Vec<String>,
    /// Accounts placed in a partition written here left out: another
    /// database answers for them.
    pub not: Vec<String>,
    /// Each of those partitions with the token the member's map routed it
    /// here by (M2 section 5, rule 2). Empty over one database.
    pub routed: BTreeMap<String, Routed>,
}

/// What a partition's head must stand at, open, for a read routed to its
/// database to have found all of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Routed {
    /// The token the map holds.
    At(Token),
    /// That token or a later one: found here by the heads, the map's read
    /// before. One behind it is a replica's that has not reached the map.
    From(Token),
    /// Any: the map holds no token of it. Its owner's home answers for it
    /// with an open head there alone: none there is no word that the book
    /// holds nothing of it (DL 2026-12-25).
    Open,
}

impl Routed {
    /// Whether `head`, a partition's -- open or not, and its token; none
    /// where the database holds none of it -- is what the read was routed by.
    fn stands(self, head: Option<(bool, Token)>) -> bool {
        match (self, head) {
            (_, None | Some((false, _))) => false,
            (Routed::At(token), Some((true, at))) => at == token,
            (Routed::From(token), Some((true, at))) => at >= token,
            (Routed::Open, Some((true, _))) => true,
        }
    }
}

/// What a database answered of its share.
pub enum Answered<T> {
    /// Every partition of the share was written there, under the token it
    /// was routed by, in each snapshot the answer was read from.
    Whole(T),
    /// These were not: the answer is no answer (M2 section 5, rule 4).
    Crossed(Vec<String>),
}

/// `read` on this thread answering only the accounts of `share` -- those
/// placed in the partitions this database writes -- in a read of every
/// account over several databases (step 3d; the review's C5): each
/// partition's accounts from the database writing it, so none is read
/// twice, a move's copy in another database included, even for the moment
/// of a switch; and an account between its close and its open from its
/// source, so none is missed (m9).
///
/// Each snapshot it reads from ends with a look at the share's heads in that
/// snapshot ([`look`]): one let go here, or held under another token than it
/// was routed by, was crossed by a move or a takeover, and its accounts may
/// be missing from the answer.
pub fn answering_for<T>(share: &Share, read: impl FnOnce() -> Result<T>) -> Result<Answered<T>> {
    Ok(answering(share, None, read)?.0)
}

/// [`answering_for`], of a read naming `account_id`: with the partition the
/// account's row here names in each snapshot it was answered from, none
/// where there is no row.
pub fn answering_naming<T>(
    share: &Share,
    account_id: &str,
    read: impl FnOnce() -> Result<T>,
) -> Result<(Answered<T>, Vec<Option<String>>)> {
    answering(share, Some(account_id.to_string()), read)
}

fn answering<T>(
    share: &Share,
    naming: Option<String>,
    read: impl FnOnce() -> Result<T>,
) -> Result<(Answered<T>, Vec<Option<String>>)> {
    /// What stood before, put back however the read ends.
    struct Restore(Option<Answering>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let before = self.0.take();
            WRITTEN_HERE.with(|written| *written.borrow_mut() = before);
        }
    }
    let restore = Restore(WRITTEN_HERE.with(|written| {
        written.replace(Some(Answering {
            share: share.clone(),
            crossed: BTreeSet::new(),
            naming,
            rows: Vec::new(),
        }))
    }));
    let answer = read()?;
    let noted = WRITTEN_HERE.with(|written| written.take());
    drop(restore);
    let (crossed, rows) = noted.map_or_else(Default::default, |noted| (noted.crossed, noted.rows));
    Ok(if crossed.is_empty() {
        (Answered::Whole(answer), rows)
    } else {
        (Answered::Crossed(crossed.into_iter().collect()), rows)
    })
}

/// Whether this thread answers a database's share whose heads each snapshot
/// is to be held against.
pub(super) fn sharing() -> bool {
    WRITTEN_HERE.with(|written| {
        written
            .borrow()
            .as_ref()
            .is_some_and(|answering| !answering.share.routed.is_empty())
    })
}

/// Whether this thread's read answers for `partition` at the database it
/// asks: one held to no share answers for them all.
pub(super) fn answers_for(partition: &String) -> bool {
    WRITTEN_HERE.with(|written| {
        let written = written.borrow();
        let share = written.as_ref().map(|answering| &answering.share);
        share.is_none_or(|share| share.partitions.contains(partition))
    })
}

/// Whether a snapshot this thread's share was answered from was crossed.
fn crossed_here() -> bool {
    WRITTEN_HERE.with(|written| {
        written
            .borrow()
            .as_ref()
            .is_some_and(|answering| !answering.crossed.is_empty())
    })
}

/// In a read's repeatable-read transaction, under [`answering_for`]: each
/// partition of the share whose head, in this snapshot, is not open under
/// the token it was routed by, noted as crossed (M2 section 5, rules
/// 3 and 4). A partition outside the share is another database's to answer
/// for, and is not looked at. The row of the account the read names is noted
/// beside them.
pub(super) fn look(tx: &mut Transaction<'_>) -> Result<()> {
    if !sharing() {
        return Ok(());
    }
    let mut heads: BTreeMap<String, (bool, Token)> = tx
        .query(
            "SELECT partition, state = 'open', generation, epoch FROM book_partition_head",
            &[],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| {
            let token = meridian_changes::captured::stored(row.get(2), row.get(3));
            (row.get(0), (row.get(1), token))
        })
        .collect();
    let naming = WRITTEN_HERE.with(|written| {
        let mut written = written.borrow_mut();
        let answering = written.as_mut()?;
        for (partition, routed) in &answering.share.routed {
            // What confirms the partition to a writer that holds the answer.
            let open = heads.get(partition).filter(|(open, _)| *open);
            meridian_changes::held::items::note_head(partition, open.map(|(_, token)| *token));
            if !routed.stands(heads.remove(partition)) {
                answering.crossed.insert(partition.clone());
            }
        }
        answering.naming.clone()
    });
    if let Some(account) = naming {
        let row = tx
            .query_opt(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&account],
            )
            .map_err(unavailable)?
            .map(|row| row.get(0));
        WRITTEN_HERE.with(|written| {
            if let Some(answering) = written.borrow_mut().as_mut() {
                answering.rows.push(row);
            }
        });
    }
    Ok(())
}

impl PostgresStore {
    /// Each account's move closed or opened here past the sequence `since`
    /// names for its partition; a partition it does not name is not asked.
    pub(crate) fn accounts_moved_since(
        &self,
        since: &Mark,
    ) -> Result<Vec<meridian_domain::v1::AccountMoved>> {
        let (partitions, sequences) = mark_params(since);
        self.conn()?
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                       JOIN unnest($1::text[], $2::bigint[]) AS since (held, read)
                         ON partition = held AND first_sequence > read
                      WHERE kind = $3"
                ),
                &[&partitions, &sequences, &crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| {
                let entry = entry_of(row)?;
                crate::journal::moved_of(&entry).ok_or_else(|| {
                    StoreError::Unavailable(format!(
                        "entry {} is a move's, and says none",
                        entry.entry_id
                    ))
                })
            })
            .collect()
    }

    /// Those of `placed`, each with the partition its row here names, that
    /// closed here toward it and are not open in `elsewhere`, the database
    /// that writes it: that one holds no open of a close made here. Never by
    /// a row there, which one that never let go of the account has too, nor
    /// by its row here, which stays so after its open. One with no close here
    /// toward its partition is between no close and open of this database's,
    /// wherever it is by now: its partition moved out from under its row (DL
    /// 2026-12-25 05:02, 2, and 05:30, 4). Each with the partitions those
    /// closes were made in: its source writes one, and a database it was
    /// only copied into holds the same close.
    pub(crate) fn not_opened(
        &self,
        placed: &BTreeMap<String, String>,
        elsewhere: &PostgresStore,
    ) -> Result<BTreeMap<String, Vec<String>>> {
        let accounts: Vec<&String> = placed.keys().collect();
        let moves = self
            .conn()?
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS} FROM book_entry
                      WHERE kind = $2 AND account_id = ANY($1)"
                ),
                &[&accounts, &crate::journal::ACCOUNT_MOVED],
            )
            .map_err(unavailable)?;
        let mut opens = Vec::new();
        for row in &moves {
            let entry = entry_of(row)?;
            if let Some(open) = Self::opens_toward(&entry, &placed[&entry.account_id]) {
                opens.push((open, entry));
            }
        }
        let keys: Vec<&String> = opens.iter().map(|(open, _)| open).collect();
        let opened: BTreeSet<String> = elsewhere
            .conn()?
            .query(
                "SELECT idempotency_key FROM book_entry
                  WHERE account_id = ANY($1) AND idempotency_key = ANY($2)
                    AND sender IN ('book', '')",
                &[&accounts, &keys],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        opens.retain(|(open, _)| !opened.contains(open));
        let mut closed: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (_, close) in opens {
            let made_in = closed.entry(close.account_id).or_default();
            made_in.push(close.partition);
        }
        Ok(closed)
    }

    /// Whether this database's head of `partition` stands open at what a
    /// read is `routed` here by, as [`look`] holds it.
    pub(crate) fn stands(&self, partition: &str, routed: Routed) -> Result<bool> {
        let head = self
            .conn()?
            .query_opt(
                "SELECT state = 'open', generation, epoch FROM book_partition_head
                  WHERE partition = $1",
                &[&partition],
            )
            .map_err(unavailable)?
            .map(|row| {
                let token = meridian_changes::captured::stored(row.get(1), row.get(2));
                (row.get(0), token)
            });
        Ok(routed.stands(head))
    }

    /// A read's snapshot (v26's core; W9.10's note "when a snapshot is
    /// taken", decided 2026-10-18): a book a read built by replaying past the
    /// interval is kept as at its latest entry, so a quiet account -- one no
    /// command writes to -- is not replayed whole on every read. A failure
    /// to keep it is logged and the read answered: a snapshot is derived,
    /// never the record.
    ///
    /// Kept after the read, so its transaction writes nothing: never from a
    /// replica's, which takes no write, nor where the answer was crossed,
    /// which is no answer.
    pub(super) fn keep_read(&self, book: &Book, replayed: Replayed) {
        if (replayed.entries as u64) < self.snapshot_interval || stamping() || crossed_here() {
            return;
        }
        let kept = self
            .conn()
            .and_then(|mut conn| keep_snapshot(&mut *conn, book, replayed.last_committed_at_ns));
        if let Err(failed) = kept {
            tracing::warn!(account = book.account_id, %failed, "a read's snapshot was not kept");
        }
    }
}

/// `values` as a SQL text array's literal.
pub(super) fn text_array(values: &[String]) -> String {
    format!(
        "ARRAY[{}]::text[]",
        values
            .iter()
            .map(|value| format!("'{}'", value.replace('\'', "''")))
            .collect::<Vec<_>>()
            .join(",")
    )
}

/// A read's condition on `column`, an account: in this database's share,
/// under [`answering_for`]; nothing otherwise. In the read's own statement,
/// so its rows and their placements are one snapshot.
pub(super) fn written_here(column: &str) -> String {
    WRITTEN_HERE.with(|written| match &*written.borrow() {
        None => String::new(),
        Some(Answering { share, .. }) => {
            let mut placed = format!(
                "{column} IN (SELECT account_id FROM book_account WHERE partition = ANY({}))",
                text_array(&share.partitions)
            );
            if !share.not.is_empty() {
                placed = format!("({placed} AND {column} <> ALL({}))", text_array(&share.not));
            }
            if !share.also.is_empty() {
                placed = format!("({placed} OR {column} = ANY({}))", text_array(&share.also));
            }
            format!("AND {placed}")
        }
    })
}
