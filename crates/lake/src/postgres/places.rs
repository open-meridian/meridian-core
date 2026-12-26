//! The rows at their places ([`Store::rows_at`]): the statement, and its
//! plan for a test.
//!
//! [`Store::rows_at`]: crate::store::Store::rows_at

use super::*;

/// The rows at the places of datasets `$1` and sequences `$2`, of data type
/// `$3`, in the partitions `$4`.
///
/// Each place is looked up alone, by the unique (dataset, sequence) index of
/// each month: `OFFSET 0` keeps the planner from joining the places to the
/// months any other way. Joined, the partitions named made a month never
/// analysed look all but empty: it was read whole once a place, and a page's
/// 500 places took 13 s of four months of 60,000 rows (2026-12-26).
///
/// Its data type is named so that no index leads with it. A month not yet
/// analysed otherwise took the subject index, whose sequence follows the
/// subject, and scanned the dataset's every row of the type for each place
/// -- a page's 500 places in seconds, its burst past the pool's wait (CI run
/// 43560029609; base fd50b1b0 the same, half its runs).
///
/// Each call prepares it anew, and must: `$4` keeps the other ranges'
/// months unlocked only where the plan is made for its value. Prepared once
/// and run again, it may be given one plan for any ranges, as Postgres
/// chooses from the sixth run on; a server set to `force_generic_plan` gives
/// it that from the first. That plan locks every month the lake keeps, more
/// than its member's gate counted it at ([`crate::gate`]).
pub(super) const ROWS_AT: &str = "
SELECT r.body, p.n
  FROM unnest($1::text[], $2::bigint[]) WITH ORDINALITY AS p(dataset, sequence, n)
 CROSS JOIN LATERAL (
       SELECT r.body FROM lake_row r
        WHERE r.dataset = p.dataset AND r.sequence = p.sequence
          AND r.data_type + 0::smallint = $3
          AND (r.partition = ANY($4) OR r.partition IS NULL)
       OFFSET 0) r
 ORDER BY p.n";

impl PostgresStore {
    /// The plan one of this store's sessions gives [`ROWS_AT`] for `places`,
    /// a line each: for the test that each is looked up by its sequence.
    #[doc(hidden)]
    pub fn rows_at_planned(
        &self,
        data_type: DataType,
        places: &[(String, i64)],
    ) -> Result<Vec<String>> {
        let (datasets, sequences): (Vec<String>, Vec<i64>) = places.iter().cloned().unzip();
        let mut named = datasets.clone();
        named.sort();
        named.dedup();
        let (mut place, mut conn) = self.conn_to_read(&named)?;
        let partitions = self.kept_partitions(&mut *conn, &named, &mut place)?;
        let plan = conn
            .query(
                &format!("EXPLAIN {ROWS_AT}"),
                &[&datasets, &sequences, &data_type.code(), &partitions],
            )
            .map_err(unavailable)?;
        Ok(plan.iter().map(|line| line.get(0)).collect())
    }
}
