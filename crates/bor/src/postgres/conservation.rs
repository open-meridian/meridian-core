//! The conservation check's Postgres half (M8 4.3): a finding kept beside
//! the journal, in `book_integrity_finding`, for the control journal to
//! record as `INTEGRITY_CHECK_CONSERVATION`.

use meridian_changes::integrity::Finding;

use super::{unavailable, PostgresStore};
use crate::store::Result;

impl PostgresStore {
    /// [`crate::store::Store::keep_finding`]: once by its (partition,
    /// sequence, words), as the scrub keeps its findings.
    pub(super) fn keep_conservation_finding(
        &self,
        finding: &Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        self.conn()?
            .execute(
                "INSERT INTO book_integrity_finding
                     (partition, sequence, committed_at_ns, what, member, origin, found_at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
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
}
