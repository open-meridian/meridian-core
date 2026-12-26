//! The conservation check's Postgres half (M8 4.3): a finding kept beside
//! the journal, in `book_integrity_finding`, for the control journal to
//! record as `INTEGRITY_CHECK_CONSERVATION`; and rule 3's read and run,
//! where the scrub runs.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use meridian_changes::integrity::Finding;

use super::{entry_of, unavailable, PostgresStore, ENTRY_COLUMNS};
use crate::conservation::{read_takes, Read, Running};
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

    /// This database's partitions and their heads.
    fn partition_heads(&self) -> Result<Vec<(String, u64)>> {
        let rows = self
            .conn()?
            .query(
                "SELECT partition, sequence FROM book_partition_head ORDER BY partition",
                &[],
            )
            .map_err(unavailable)?;
        Ok(rows
            .iter()
            .map(|row| (row.get::<_, String>(0), row.get::<_, i64>(1).max(0) as u64))
            .collect())
    }

    /// One page of rule 3's read: this database's entries of `partition`
    /// numbered after `after` and at or below `head`, at most `page`, in
    /// order, on the partition's own unique index; one statement, under the
    /// serving session's statement timeout.
    fn entries_after(
        &self,
        partition: &str,
        after: u64,
        head: u64,
        page: i64,
    ) -> Result<Vec<Read>> {
        let rows = self
            .conn()?
            .query(
                &format!(
                    "SELECT {ENTRY_COLUMNS}, committed_at_ns FROM book_entry
                      WHERE partition = $1 AND first_sequence > $2 AND first_sequence <= $3
                      ORDER BY first_sequence LIMIT $4"
                ),
                &[&partition, &(after as i64), &(head as i64), &page],
            )
            .map_err(unavailable)?;
        rows.iter()
            .map(|row| {
                Ok(Read {
                    entry: entry_of(row)?,
                    committed_at_ns: row.get(12),
                })
            })
            .collect()
    }

    /// Rule 3's read of this database into `running` (review F5): per
    /// partition whose head is here, the entries past the sequence
    /// `running` last folded through, up to the head read first, in pages
    /// of at most `page`, each entry it takes ([`read_takes`]: a booking's
    /// legs, and any entry carrying clearing lines, as the memory read)
    /// folded as it is read. No snapshot is held: entries are never changed,
    /// and every entry at or below a head read is committed. An entry an
    /// account moved in from another database brings is of a partition this
    /// one's heads do not name, and is read where its partition is written;
    /// an entry read in two databases in one run is folded once. Its place
    /// is kept per database (`database`, its index) and partition.
    pub fn conservation_read(
        &self,
        database: usize,
        running: &mut Running,
        page: i64,
        seen: &mut BTreeSet<String>,
    ) -> Result<()> {
        let page = page.max(1);
        for (partition, head) in self.partition_heads()? {
            let place = format!("{database}/{partition}");
            loop {
                let after = running.head(&place);
                if after >= head {
                    break;
                }
                let reads = self.entries_after(&partition, after, head, page)?;
                running.read += reads.len();
                running.largest_page = running.largest_page.max(reads.len());
                let short = (reads.len() as i64) < page;
                for read in &reads {
                    if read_takes(&read.entry) && seen.insert(read.entry.entry_id.clone()) {
                        running.fold(read)?;
                    }
                    running.folded_through(&place, read.entry.first_sequence);
                }
                if short {
                    running.folded_through(&place, head);
                }
            }
        }
        Ok(())
    }

    /// One run of rule 3 over `stores`, the book's databases, database 0
    /// first, into `running` (the fold kept between runs): each read past
    /// the heads it last folded through, in pages of at most `page`, the
    /// findings taken at `now_ns`, and each kept in database 0's
    /// `book_integrity_finding` -- so the control journal records it, and
    /// `status` counts it -- and said loudly in the log. Says the findings.
    pub fn conservation_run(
        stores: &[Arc<PostgresStore>],
        running: &mut Running,
        now_ns: i64,
        page: i64,
    ) -> Result<Vec<Finding>> {
        running.read = 0;
        running.largest_page = 0;
        let mut seen = BTreeSet::new();
        for (database, store) in stores.iter().enumerate() {
            store.conservation_read(database, running, page, &mut seen)?;
        }
        let found = running.found(now_ns);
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
        running.kept();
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

/// How many entries one page of rule 3's read takes (review F5).
pub const CONSERVATION_PAGE: i64 = 500;

/// One run of rule 3 over `urls`, the book's databases, database 0 first,
/// at `clock`'s time (the deployment's), off the runtime's workers, into
/// `running`, the fold bor-bin keeps between runs: the first run reads
/// every partition in pages, each after it only what was committed since.
/// Bor-bin runs it every [`crate::conservation::CHECK_EVERY_NS`] while it
/// writes the control partition, where the scrub runs (never a new
/// holder); a run that could not read is tried again, from where the fold
/// stands. A fold a panic left is dropped, and read in full again. Refused
/// where `member`, the book's own, does not reach every account: what is
/// out of its reach would be called lost.
pub async fn conservation_once(
    member: Arc<PostgresStore>,
    urls: Vec<String>,
    clock: Arc<dyn meridian_clock::Clock>,
    running: Arc<Mutex<Running>>,
) -> std::result::Result<(), String> {
    let found = tokio::task::spawn_blocking(move || {
        member.reaches_every_account()?;
        let stores = urls
            .iter()
            .map(|url| PostgresStore::connect(url, 1).map(Arc::new))
            .collect::<Result<Vec<_>>>()?;
        let mut held = running.lock().unwrap_or_else(|poisoned| {
            let mut held = poisoned.into_inner();
            *held = Running::default();
            held
        });
        PostgresStore::conservation_run(&stores, &mut held, clock.now_ns(), CONSERVATION_PAGE)
    })
    .await
    .map_err(|failed| failed.to_string())?
    .map_err(|failed| failed.to_string())?;
    tracing::info!(findings = found.len(), "checked the clearing accounts");
    Ok(())
}
