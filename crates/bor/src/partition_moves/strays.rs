//! A head the record does not name, open beside the open one it does (M2
//! 4.2, Crashes; I8): a move's source whose let-go a failover lost, let go
//! again by the sweep, or a mismatch, held and named. The rule is the
//! stores' one ([`back_open::stray_of`]); no such head is ever opened.

use std::collections::BTreeSet;

use meridian_changes::back_open::Stray;

use super::owed::held_in;
use super::*;

/// The heads each of the book's databases was listed with, none for one that
/// did not answer.
pub(super) type Listed = [Option<BTreeMap<String, Head>>];

/// What the database the record names holds of a partition, as a stray's is
/// compared with it: its head, its chain's digest at the stray's sequence,
/// and why its accounts are not the stray's, where they are not.
type Named = (Option<back_open::Held>, Option<Vec<u8>>, Option<String>);

impl Mover {
    /// Each head of `partition` open in another database than its `row`
    /// names, as `listed`, let go there or held as a mismatch. Whether
    /// nothing is left against the partition: not so where a database was
    /// not listed, or the one the row names is not open under it yet.
    // INTERIM(v32): a partition is served at a new generation before its row is compared with every database, so a restore's lost change is found only by this look, once it is open; ended by the restore reconciling each item before it is served
    pub(super) fn strays(&self, partition: &str, row: &Assigned, listed: &Listed) -> Result<bool> {
        let here = row.database.unwrap_or(0) as usize;
        let (mut clear, mut mismatch) = (true, None);
        for (there, heads) in listed.iter().enumerate().filter(|(d, _)| *d != here) {
            let Some(heads) = heads else {
                clear = false;
                continue;
            };
            let Some(head) = heads.get(partition).filter(|head| !head.let_go) else {
                continue;
            };
            // Every database is made with an open head of each partition,
            // no one's until it is written or places an account.
            if head.sequence == 0 && self.stores[there].accounts_in(partition)?.is_empty() {
                continue;
            }
            match self.stray(partition, row, here, there)? {
                Some(Stray::LetGo) => tracing::warn!(
                    partition,
                    database = there,
                    "a move's source open again, its let-go lost, is let go: the partition is open \
                     where the record names it"
                ),
                Some(Stray::Mismatch(words)) => mismatch = Some(words),
                None => clear = false,
            }
        }
        match mismatch {
            Some(words) => Err(StoreError::Unavailable(words)),
            None => Ok(clear),
        }
    }

    /// What becomes of `partition`'s head in database `there`, decided and
    /// done under that head's lock, the record asked again first.
    fn stray(
        &self,
        partition: &str,
        row: &Assigned,
        here: usize,
        there: usize,
    ) -> Result<Option<Stray>> {
        let named = Arc::clone(self.named(partition, here)?);
        let reading = self.reading(partition, row)?.expect("through the record");
        let (record, _) = self.record.as_ref().expect("moves through the record");
        let stray = &self.stores[there];
        stray.settle_stray(
            partition,
            &reading,
            |head, digest| {
                let (of, at, record) = (partition.to_string(), head.head, Arc::clone(record));
                let read = self.elsewhere(move |stores| -> Result<Named> {
                    let (to, from) = (&stores[here], &stores[there]);
                    let placed = unplaced_there(from, to, &of, &*record)?;
                    Ok((held_in(to, &of)?, to.digest_at(&of, at)?, placed))
                })?;
                let (Some(open), its, unplaced) = read else {
                    return Ok(None);
                };
                let both = |_| Ok::<_, StoreError>((Some(digest), its));
                Ok(match back_open::stray_of(row, &open, &head, both)? {
                    Some(Stray::LetGo) => Some(unplaced.map_or(Stray::LetGo, |why| {
                        Stray::Mismatch(in_words(partition, here, &why))
                    })),
                    Some(Stray::Mismatch(why)) => {
                        Some(Stray::Mismatch(in_words(partition, here, &why)))
                    }
                    None => None,
                })
            },
            |words| {
                stray.hold_owed(partition, words.to_string(), true);
                named.hold_owed(partition, words.to_string(), true);
            },
        )
    }
}

/// Why `from`'s accounts of `partition` are not all `to`'s: one placed there
/// writes no entry, so no digest says so. One the record places in another
/// partition by now has left this one since. None where they are.
fn unplaced_there(
    from: &PostgresStore,
    to: &PostgresStore,
    partition: &str,
    record: &OpenRecord,
) -> Result<Option<String>> {
    let placed: BTreeSet<String> = to.accounts_in(partition)?.into_iter().collect();
    let mut lacking = from.accounts_in(partition)?;
    lacking.retain(|account| !placed.contains(account));
    if lacking.is_empty() {
        return Ok(None);
    }
    let mut client = record()
        .map_err(|failed| StoreError::Unavailable(meridian_changes::seat::silent(&failed)))?;
    for account in lacking {
        let now = meridian_changes::account::now(&mut client, &account)
            .map_err(StoreError::Unavailable)?;
        if now.is_none_or(|now| now == partition) {
            return Ok(Some(format!(
                "{} places account {account} in it, and {} does not",
                from.named_here(),
                to.named_here()
            )));
        }
    }
    Ok(None)
}

/// The words `partition` is held unserved with, open in the database `here`
/// the record names and, not settled for `why`, in another.
fn in_words(partition: &str, here: usize, why: &str) -> String {
    meridian_changes::not_served(
        partition,
        &format!(
            "the record names book database {here}, where its head is open, and it is open in \
             another: unserved until it is reconciled ({why})"
        ),
    )
}
