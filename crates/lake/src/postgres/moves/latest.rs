//! A range's latest versions let go in a database it is not written in (M2
//! 4.2 step 5 and Abort; DL 2026-12-23, "The lake's latest rows",
//! amended): a finished move's source keeps them until its target has
//! opened, and a move that did not switch leaves a copy of them in its
//! target. The guard is the book's (DL 2026-12-22, "PR 1b session 5's
//! questions", 1), its lock the range's own row here.

use super::*;

/// How long a let-go waits for a move's copy to end: past it, the next
/// sweep's.
const LET_GO_WAITS: std::time::Duration = std::time::Duration::from_secs(1);

/// `partition`'s row of `lake_partition` in `tx`'s database held to the end
/// of `tx`: its state, or none where it has no row here -- its key then
/// taken by a row made for that alone, which `tx` deletes before it ends
/// ([`release_row`]) and nobody else sees. It orders one database's let-go
/// of a range's latest versions against one database's copy of them, and
/// says nothing of where the range is: the ownership record alone says that.
pub(super) fn hold_row(tx: &mut Transaction<'_>, partition: &str) -> Result<Option<String>> {
    // A row replaced while it was waited for (`moved_in`) is looked for
    // again.
    for _ in 0..3 {
        let made = tx
            .execute(
                "INSERT INTO lake_partition (dataset, head) VALUES ($1, 0) ON CONFLICT DO NOTHING",
                &[&partition],
            )
            .map_err(unavailable)?;
        if made == 1 {
            return Ok(None);
        }
        let held = tx
            .query_opt(
                "SELECT state FROM lake_partition WHERE dataset = $1 FOR UPDATE",
                &[&partition],
            )
            .map_err(unavailable)?;
        if let Some(row) = held {
            return Ok(Some(row.get(0)));
        }
    }
    Err(StoreError::Unavailable(format!(
        "{partition}'s row changes as it is held: ask again in a moment"
    )))
}

/// What [`hold_row`] made of a range with no row here, deleted: its answer
/// was `held`.
pub(super) fn release_row(
    tx: &mut Transaction<'_>,
    partition: &str,
    held: &Option<String>,
) -> Result<()> {
    if held.is_none() {
        tx.execute(
            "DELETE FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .map_err(unavailable)?;
    }
    Ok(())
}

/// Whether `partition`'s latest versions were let go here, told by the last
/// of its own rows that says so either way. One whose key has no latest
/// version here, or an older one, had it let go: each commit keeps both, and
/// a removal takes both. One whose key's latest version and version in force
/// are both in the range has what a let-go takes. One in force in a range it
/// was split from, or whose latest version is in another, says neither, and
/// the row before it is asked: a split's child whose every key is so let
/// none go, nor did a range with no row of its own.
///
/// Its cost is the rows it looks at before one says, each one probe by its
/// key, and never the dataset's: `lake_latest` has no index on the range. So
/// sorts are set aside: with no statistics, or few, the planner sorted every
/// row to find the last.
// INTERIM(v33): a range of a rate dataset that a split made, let go by a move and not opened, is held by name while the look for its own latest versions passes 750 ms: past some 70,000 rows, the last it was written, whose every key is in force in the range it was split from; what an operator can do while it is held: none before v33; ended by a range's latest versions made again from its rows
fn gone(tx: &mut Transaction<'_>, partition: &str) -> Result<bool> {
    tx.batch_execute("SET LOCAL enable_sort = off; SET LOCAL jit = off")
        .map_err(unavailable)?;
    tx.query_opt(
        "SELECT l.version IS NULL
           FROM lake_row r
           LEFT JOIN LATERAL (
                SELECT version, partition, force_partition FROM lake_latest
                 WHERE dataset = r.dataset AND data_type = r.data_type
                   AND row_key = r.row_key AND version >= r.version
                OFFSET 0) l ON true
          WHERE r.dataset = $1 AND r.partition = $2
            AND (l.version IS NULL OR (l.partition = $2 AND l.force_partition = $2))
          ORDER BY r.sequence DESC LIMIT 1",
        &[&crate::range::dataset_of(partition), &partition],
    )
    .map(|row| row.is_some_and(|row| row.get(0)))
    .map_err(unavailable)
}

impl PostgresStore {
    /// Whether this database holds a latest version of `partition`'s own
    /// that [`Self::let_latest_go`] would take.
    pub(crate) fn holds_latest(&self, partition: &str) -> Result<bool> {
        self.listed(|conn| {
            conn.query_one(
                "SELECT EXISTS (SELECT 1 FROM lake_latest
                                 WHERE dataset = $1 AND partition = $2 AND force_partition = $2)",
                &[&crate::range::dataset_of(partition), &partition],
            )
            .map(|row| row.get(0))
            .map_err(unavailable)
        })
    }

    /// Whether this database let `partition`'s latest versions go
    /// ([`Self::let_latest_go`], one transaction), read within a serving
    /// session's bound: [`gone`].
    pub(crate) fn let_its_latest_go(&self, partition: &str) -> Result<bool> {
        self.listed(|conn| transaction::read(conn, unavailable, |tx| gone(tx, partition)))
    }

    /// [`Self::let_its_latest_go`], however long the look takes: never asked
    /// under a row's lock.
    pub(crate) fn let_its_latest_go_unbounded(&self, partition: &str) -> Result<bool> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            gone(tx, partition)
        })
    }

    /// Whether this database holds the latest version of every key it holds
    /// a row of `partition`'s own of, none older than that row: each commit
    /// keeps both, and a removal takes both. So where it has no row of it.
    /// Every row is looked at where each has its own, however many.
    pub(crate) fn latest_whole(&self, partition: &str) -> Result<bool> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            tx.query_one(
                "SELECT NOT EXISTS (
                        SELECT 1 FROM lake_row r
                         WHERE r.dataset = $1 AND r.partition = $2
                           AND NOT EXISTS (
                               SELECT 1 FROM lake_latest l
                                WHERE l.dataset = r.dataset AND l.data_type = r.data_type
                                  AND l.row_key = r.row_key AND l.version >= r.version))",
                &[&crate::range::dataset_of(partition), &partition],
            )
            .map(|row| row.get(0))
            .map_err(unavailable)
        })
    }

    /// `partition`'s latest versions here let go where the version in force
    /// is in the range itself too, in one transaction: its row held, the
    /// lock a move's copy into this database takes before it places any;
    /// then `elsewhere`, read under it: whether the range is open in
    /// another database now. A move is `moving` in the record before it
    /// copies anything, so a copy committed before the row was held is seen
    /// by that read, and one that asks after waits for this to end. One
    /// whose version in force is in a range it was split from stays: that
    /// version is read where its own range is served. Its rows of
    /// `lake_row` stay too. None let go where the range's row is open here,
    /// or not had within [`LET_GO_WAITS`]: the next sweep's. Says how many
    /// went; none where it was not to be done now.
    pub(crate) fn let_latest_go(
        &self,
        partition: &str,
        elsewhere: impl Fn() -> Result<bool>,
    ) -> Result<Option<u64>> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            tx.batch_execute(&format!(
                "SET LOCAL lock_timeout = {}",
                LET_GO_WAITS.as_millis()
            ))
            .and_then(|_| meridian_changes::serving::unbounded(tx))
            .map_err(unavailable)?;
            let held = hold_row(tx, partition)?;
            let open_here = held
                .as_deref()
                .is_some_and(|state| state != meridian_changes::moves::LET_GO);
            if open_here || !elsewhere()? {
                tx.undo();
                return Ok(None);
            }
            // A test begins a move of the range back here: read, and
            // nothing let go yet.
            meridian_changes::moves::points::reached("lake.let-go.read", partition)
                .map_err(StoreError::Unavailable)?;
            let gone = tx
                .execute(
                    "DELETE FROM lake_latest
                      WHERE dataset = $1 AND partition = $2 AND force_partition = $2",
                    &[&crate::range::dataset_of(partition), &partition],
                )
                .map_err(unavailable)?;
            release_row(tx, partition, &held)?;
            Ok(Some(gone))
        })
    }

    /// The ranges whose row this database holds let go by a move (M2 3.3),
    /// read at once.
    pub fn let_go_ranges(&self) -> Result<std::collections::BTreeSet<String>> {
        let let_go = self.listed(|conn| {
            conn.query(
                "SELECT dataset FROM lake_partition WHERE state = 'let-go'",
                &[],
            )
            .map_err(unavailable)
        })?;
        Ok(let_go.iter().map(|row| row.get(0)).collect())
    }
}
