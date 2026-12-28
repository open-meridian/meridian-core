//! The listing's counts over several databases (step 3d; section 6.4): each
//! row in force counted where its range is read, as `served_everywhere` has
//! it for the rows in force of `lake_partition`. A move copies a range, and
//! the lineage it reads, beside what stays: counted by its dataset alone, a
//! copied row was counted in both databases.

use super::*;

/// What a count names each row `r` of `lake_row` by: its dataset, or, with
/// several databases, the range it is in, for [`by_dataset`] to keep where
/// this database reads it. One recorded before its range had a name is its
/// dataset's own.
pub(super) fn of_row(several: bool) -> &'static str {
    if several {
        "coalesce(r.partition, r.dataset)"
    } else {
        "r.dataset"
    }
}

/// [`of_row`] by a key's row `l` of `lake_latest`: the range of its version
/// in force.
pub(super) fn of_latest(several: bool) -> &'static str {
    if several {
        "l.force_partition"
    } else {
        "l.dataset"
    }
}

/// The counts of `rows`, each a name and `N` figures, by dataset: those
/// `served` has answered here, a dataset's ranges summed.
pub(super) fn by_dataset<const N: usize>(
    rows: &[postgres::Row],
    served: Option<impl Fn(&str) -> bool>,
) -> BTreeMap<String, [u64; N]> {
    let mut counts: BTreeMap<String, [u64; N]> = BTreeMap::new();
    for row in rows {
        let partition: &str = row.get(0);
        if served.as_ref().is_some_and(|served| !served(partition)) {
            continue;
        }
        let count = counts
            .entry(crate::range::dataset_of(partition).to_string())
            .or_insert([0; N]);
        for (n, figure) in count.iter_mut().enumerate() {
            *figure += row.get::<_, i64>(n + 1) as u64;
        }
    }
    counts
}

impl PostgresStore {
    /// [`Self::counted_on`] a session of a statement of `lake_row`, which
    /// names no range of it.
    pub(super) fn counted<const N: usize>(
        &self,
        statement: impl Fn(&str, bool) -> String,
    ) -> Result<BTreeMap<String, [u64; N]>> {
        let (_place, conn) = self.conn_to_read_every_month()?;
        self.counted_on(conn, statement)
    }

    /// `statement`'s counts by dataset, each row's range tested in the one
    /// snapshot it is counted in.
    pub(super) fn counted_on<const N: usize>(
        &self,
        mut conn: Connection,
        statement: impl Fn(&str, bool) -> String,
    ) -> Result<BTreeMap<String, [u64; N]>> {
        transaction::read(&mut conn, unavailable, |tx| {
            let superseded = self.superseded(&mut **tx)?;
            let served = self.served_everywhere(&mut **tx)?;
            let rows = tx
                .query(&statement(superseded, served.is_some()), &[])
                .map_err(unavailable)?;
            Ok(by_dataset(&rows, served))
        })
    }
}
