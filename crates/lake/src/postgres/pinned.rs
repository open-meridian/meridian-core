//! Each range no row names a writer group for, named one (step 3d; ruled
//! 2026-11-14), by the ownership record where one is wired (M2 4.3 steps 4
//! and 5: assignments are rows, and no member computes an owner from its
//! own count; CTO 2026-12-22, "a lake range the record and the lake give
//! to different groups"): what the control partition's group does at its
//! start, so a later change of the count moves nothing until a move moves
//! it.

use super::*;

impl PostgresStore {
    /// Each range whose `writer_group` is NULL named: the group the
    /// record's row for it names, a split's child -- the record holds no
    /// row of one -- its nearest ancestor's; its dataset's rendezvous owner
    /// at the lake's count only where the record holds no row of it or its
    /// ancestors, or none is wired. The record is read only where a range
    /// is unnamed, once, with no lake transaction open; where it does not
    /// answer, nothing is pinned and the refusal names its silence: the
    /// start waits, as for its seat. Says how many.
    pub fn pin_owners(&self) -> Result<u64> {
        let unnamed: Vec<String> = self
            .conn()?
            .query(
                "SELECT dataset FROM lake_partition WHERE writer_group IS NULL",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| row.get(0))
            .collect();
        let record = if unnamed.is_empty() {
            None
        } else {
            self.named_by_record()?
        };
        let mut conn = self.conn()?;
        let mut pinned = 0;
        for partition in unnamed {
            let by_record = match &record {
                Some(named) => lineage(&mut *conn, &partition)?
                    .iter()
                    .find_map(|range| named.get(range).copied()),
                None => None,
            };
            let group = by_record.unwrap_or_else(|| {
                meridian_changes::groups::owner(
                    crate::range::dataset_of(&partition),
                    self.groups.count(),
                )
            }) as i32;
            pinned += conn
                .execute(
                    "UPDATE lake_partition SET writer_group = $2
                      WHERE dataset = $1 AND writer_group IS NULL",
                    &[&partition, &group],
                )
                .map_err(unavailable)?;
        }
        drop(conn);
        self.read_owners()?;
        Ok(pinned)
    }
}
