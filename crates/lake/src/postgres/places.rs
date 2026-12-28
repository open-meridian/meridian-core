//! The rows at their places ([`Store::rows_at`]): the statement, and its
//! plan for a test.
//!
//! [`Store::rows_at`]: crate::store::Store::rows_at

use std::cell::Cell;

use super::reads::{begun, Before};
use super::*;
use crate::gate::Place;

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
    /// [`Store::rows_at`], in as many transactions as the member's share
    /// asks for: a run reads the places of its own datasets, and the rows of
    /// every run are put back in the places' order.
    pub(super) fn rows_in_runs(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>> {
        if places.is_empty() {
            return Ok(Vec::new());
        }
        let mut named: Vec<String> = places.iter().map(|(of, _, _)| of.clone()).collect();
        named.sort();
        named.dedup();
        self.reaches_all_of(&named)?;
        let mut found: Vec<(usize, Observation)> = Vec::new();
        // None is handed on before the last run is read.
        self.in_runs(
            &named,
            room::EVERY_MONTH_KEPT,
            &Cell::new(false),
            |datasets, before, at| {
                let its = places.iter().enumerate();
                let its: Vec<_> = its
                    .filter(|(_, (of, _, _))| datasets.contains(of))
                    .collect();
                found.extend(self.rows_of_run(data_type, &its, as_of_ns, datasets, before, at)?);
                Ok(())
            },
        )?;
        found.sort_by_key(|(at, _)| *at);
        Ok(found.into_iter().map(|(_, row)| row).collect())
    }

    /// The rows at `places`, all of `named`'s, each with its number among
    /// the whole read's, in one transaction on the session given.
    fn rows_of_run(
        &self,
        data_type: DataType,
        places: &[(usize, &(String, u64, u32))],
        as_of_ns: i64,
        named: &[String],
        before: Before<'_>,
        (mut place, mut conn): (Place, Connection),
    ) -> Result<Vec<(usize, Observation)>> {
        let (datasets, sequences): (Vec<&str>, Vec<i64>) = places
            .iter()
            .map(|(_, (dataset, sequence, _))| (dataset.as_str(), *sequence as i64))
            .unzip();
        let mut tx = begun(&mut conn, named, before)?;
        // Every range kept in this database, open or closed, and not those
        // `served_partitions` answers here: a row was chosen where its range
        // was read then, and one that is moving, read in neither database
        // or in the other by now, still has it here.
        let partitions = self.kept_partitions(&mut tx, named, &mut place)?;
        let code = data_type.code();
        let found = tx
            .query(ROWS_AT, &[&datasets, &sequences, &code, &partitions])
            .map_err(unavailable)?;
        // Two ranges split from one number on from the same sequence: each
        // place's own row by its key's hash. `ROWS_AT` numbers the places it
        // was given, which are this run's.
        let (mut numbers, mut out) = (Vec::new(), Vec::with_capacity(found.len()));
        for row in found {
            let (number, (_, _, key)) = places[row.get::<_, i64>(1) as usize - 1];
            let body: &[u8] = row.get(0);
            let found = Observation::decode(data_type, body).map_err(unreadable)?;
            if crate::range::key_hash(&found.meta().row_key) == *key {
                numbers.push(number);
                out.push(found);
            }
        }
        let amendments = amendments_for(&mut tx, &out)?;
        let assessments = assessments_of(&mut tx, &out)?;
        tx.commit().map_err(unavailable)?;
        as_flagged(&mut out, &amendments, as_of_ns);
        as_assessed(&mut out, &assessments, as_of_ns);
        Ok(numbers.into_iter().zip(out).collect())
    }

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
