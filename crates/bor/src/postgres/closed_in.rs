//! What keeps a partition in its database: an account closed in it and not
//! opened (CTO batch 1226c, Q2). The account's rows stay where its close
//! was made, and its open copies them from the database that partition is
//! in ([`PostgresStore::brought_from`]).

use postgres::Transaction;

use super::{entry_of, placing, unavailable, PostgresStore, ENTRY_COLUMNS};
use crate::journal::{closes, ACCOUNT_MOVED};
use crate::store::{Result, StoreError};

impl PostgresStore {
    /// Refused where an account closed in `partition` after sequence
    /// `after`, by the entries `tx` sees of this database, is not opened
    /// yet: naming each. One whose row here names another partition than its
    /// close did, or that has no row here, is not waited for: its open copies
    /// nothing from here. `opens_in` answers the database that holds a
    /// partition's entries, asked only for an account not opened here; one
    /// that does not answer is refused, never taken for one that opened it.
    pub(super) fn none_closed_in<'a>(
        &self,
        tx: &mut Transaction<'_>,
        partition: &str,
        after: u64,
        opens_in: &dyn Fn(&str) -> Result<&'a PostgresStore>,
    ) -> Result<()> {
        let closed = tx
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS},
                            (SELECT b.partition FROM book_account b
                              WHERE b.account_id = c.account_id) AS placed
                       FROM book_entry c
                      WHERE c.partition = $1 AND c.last_sequence > $2 AND c.kind = $3
                        AND EXISTS (SELECT 1 FROM book_account b
                                     WHERE b.account_id = c.account_id AND b.partition <> $1)
                        AND NOT EXISTS (
                            SELECT 1 FROM book_entry o
                             WHERE o.account_id = c.account_id AND o.sender IN ('book', '')
                               AND o.idempotency_key = 'account-open:' || c.account_id || ':'
                                                       || c.partition || ':' || c.first_sequence)
                      ORDER BY c.first_sequence"
                ),
                &[&partition, &(after as i64), &ACCOUNT_MOVED],
            )
            .map_err(unavailable)?;
        let mut waiting = Vec::new();
        for row in &closed {
            let (entry, placed) = (entry_of(row)?, row.get::<_, String>("placed"));
            if closes(&entry).as_deref() != Some(&placed) {
                continue;
            }
            let there = opens_in(&placed)?;
            let open = crate::moves::open_key(&entry.account_id, partition, entry.first_sequence);
            if std::ptr::eq(there, self) || placing::opened(there, &entry.account_id, &[open])? == 0
            {
                waiting.push(format!("{} (toward {placed})", entry.account_id));
            }
        }
        if waiting.is_empty() {
            return Ok(());
        }
        Err(StoreError::Precondition {
            field: "partition",
            words: format!(
                "{partition} is not moved to another database: closed in it and not opened yet \
                 where they go: {}; ask again once they are open",
                waiting.join(", ")
            ),
        })
    }
}
