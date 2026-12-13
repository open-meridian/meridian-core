//! The conservation check's Postgres half (M8 4.3): a finding kept beside
//! the journal, in `book_integrity_finding`, for the control journal to
//! record as `INTEGRITY_CHECK_CONSERVATION`; and rule 3's read and run,
//! where the scrub runs.

use std::collections::BTreeSet;
use std::sync::Arc;

use meridian_changes::integrity::Finding;

use super::{entry_of, transaction, unavailable, PostgresStore, ENTRY_COLUMNS};
use crate::conservation::{read_takes, Read};
use crate::store::Result;

impl PostgresStore {
    /// [`crate::store::Store::keep_finding`]: once by its partition and
    /// words, whatever sequence it names (M8 4.3: a rule-1 finding is keyed
    /// by its act, which a retry decides at a later sequence).
    pub(super) fn keep_conservation_finding(
        &self,
        finding: &Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO book_integrity_finding
                     (partition, sequence, committed_at_ns, what, member, origin, found_at_ns)
                 SELECT $1::text, $2::bigint, $3::bigint, $4::text, $5::text, $6::text, $7::bigint
                  WHERE NOT EXISTS (SELECT 1 FROM book_integrity_finding
                                     WHERE partition = $1::text AND what = $4::text)
                 ON CONFLICT (partition, sequence, what) DO NOTHING",
                &[
                    &finding.partition,
                    &(finding.sequence as i64),
                    &finding.committed_at_ns,
                    &finding.what,
                    &meridian_changes::member(),
                    &meridian_changes::origin(),
                    &found_at_ns,
                ],
            )
            .map_err(unavailable)?;
        Ok(())
    }

    /// Rule 3's read of this database: every entry it takes ([`read_takes`]:
    /// a booking's legs, and any entry carrying clearing lines, as the
    /// memory read) at or below its partition's head here, the heads and
    /// the rows in one read-only snapshot, holding no lock. An entry an
    /// account moved in from another database brings is of a partition this
    /// one's heads do not name, and is read where its partition is written.
    pub fn conservation_read(&self) -> Result<Vec<Read>> {
        let mut conn = self.conn()?;
        transaction::read(&mut conn, unavailable, |tx| {
            meridian_changes::serving::unbounded(tx).map_err(unavailable)?;
            let rows = tx
                .query(
                    &format!(
                        "SELECT {ENTRY_COLUMNS}, committed_at_ns FROM book_entry
                          WHERE first_sequence <= (SELECT h.sequence FROM book_partition_head h
                                                    WHERE h.partition = book_entry.partition)
                          ORDER BY partition, first_sequence"
                    ),
                    &[],
                )
                .map_err(unavailable)?;
            let mut reads = Vec::new();
            for row in &rows {
                let entry = entry_of(row)?;
                if read_takes(&entry) {
                    reads.push(Read {
                        entry,
                        committed_at_ns: row.get(12),
                    });
                }
            }
            Ok(reads)
        })
    }

    /// One run of rule 3 over `stores`, the book's databases, database 0
    /// first: each read in its own snapshot (the vector of their heads),
    /// an entry read in two databases taken once, the fold applied at
    /// `now_ns`, and each finding kept in database 0's
    /// `book_integrity_finding` -- so the control journal records it, and
    /// `status` counts it -- and said loudly in the log. Says the findings.
    pub fn conservation_run(stores: &[Arc<PostgresStore>], now_ns: i64) -> Result<Vec<Finding>> {
        let mut seen = BTreeSet::new();
        let mut reads = Vec::new();
        for store in stores {
            for read in store.conservation_read()? {
                if seen.insert(read.entry.entry_id.clone()) {
                    reads.push(read);
                }
            }
        }
        let found = crate::conservation::check(&reads, now_ns)?;
        if let Some(first) = stores.first() {
            for finding in &found {
                tracing::error!(
                    partition = finding.partition,
                    sequence = finding.sequence,
                    "integrity finding: {}",
                    finding.what
                );
                first.keep_conservation_finding(finding, now_ns)?;
            }
        }
        Ok(found)
    }
}

/// Whether rule 3 runs on its schedule: where the scrub runs, so not where
/// the scrub is off (M8 4.3).
pub fn conservation_is_on() -> bool {
    let on = meridian_changes::integrity::scrub_every().is_some();
    if !on {
        tracing::info!("the conservation check is off with the scrub (scrub.intervalDays 0)");
    }
    on
}

/// One run of rule 3 over `urls`, the book's databases, database 0 first,
/// at `clock`'s time (the deployment's), off the runtime's workers: it reads
/// every booking's legs. Bor-bin runs it every
/// [`crate::conservation::CHECK_EVERY_NS`] while it writes the control
/// partition, where the scrub runs (never a new holder); a run that could
/// not read is tried again.
pub async fn conservation_once(
    urls: Vec<String>,
    clock: Arc<dyn meridian_clock::Clock>,
) -> std::result::Result<(), String> {
    let found = tokio::task::spawn_blocking(move || {
        let stores = urls
            .iter()
            .map(|url| PostgresStore::connect(url, 1).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        PostgresStore::conservation_run(&stores, clock.now_ns())
    })
    .await
    .map_err(|failed| failed.to_string())?
    .map_err(|failed| failed.to_string())?;
    tracing::info!(findings = found.len(), "checked the clearing accounts");
    Ok(())
}
