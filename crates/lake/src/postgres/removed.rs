//! Whether retention removed rows since a time (`lake_removal`).

use super::*;

/// Whether a removal of rows of any of `datasets` is recorded at `since_ns`
/// or after. `lake_removal` has no key by dataset or time: every removal
/// recorded is looked at where none is found.
pub(super) fn since(
    client: &mut impl postgres::GenericClient,
    datasets: &[String],
    since_ns: i64,
) -> Result<bool> {
    let found = client.query_one(
        "SELECT EXISTS (SELECT 1 FROM lake_removal
                         WHERE dataset = ANY($1) AND at_ns >= $2)",
        &[&datasets, &since_ns],
    );
    Ok(found.map_err(unavailable)?.get(0))
}
