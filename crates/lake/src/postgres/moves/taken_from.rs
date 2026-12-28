//! Where a moved range's source stood in the write-ahead stream, as its row
//! says it.

use super::*;

/// Each of `ranges` that last moved to its group from another, with the
/// stream sequence its source had committed through then
/// (`lake_partition.taken_from`), where that is a place in the write-ahead
/// stream `stream`, the one the lake's writer takes from
/// (`lake_partition.taken_in`; item 202): a place in another stream, or
/// with none (`tolerant`), leaves nothing uncounted.
pub(crate) fn taken_from_of(
    client: &mut impl GenericClient,
    ranges: &[String],
    stream: Option<i64>,
) -> Result<BTreeMap<String, u64>> {
    let Some(stream) = stream else {
        return Ok(BTreeMap::new());
    };
    Ok(client
        .query(
            "SELECT dataset, taken_from FROM lake_partition
              WHERE dataset = ANY($1) AND taken_from IS NOT NULL AND taken_in = $2",
            &[&ranges, &stream],
        )
        .map_err(unavailable)?
        .iter()
        .map(|row| (row.get(0), row.get::<_, i64>(1) as u64))
        .collect())
}

/// Each part of `answered` with rows found unchanged told where its ranges'
/// sources stood ([`taken_from_of`]), in the transaction that found them:
/// refused by `database`'s name where it does not say.
pub(crate) fn say_taken_from(
    client: &mut impl GenericClient,
    answered: &mut [Result<Recorded>],
    (database, stream): (u32, Option<i64>),
) -> Result<()> {
    let unchanged = (answered.iter().flatten()).flat_map(|part| &part.unchanged_in);
    let ranges: std::collections::BTreeSet<String> =
        unchanged.map(|(range, _)| range.clone()).collect();
    if ranges.is_empty() {
        return Ok(());
    }
    let taken = taken_from_of(client, &Vec::from_iter(ranges), stream).map_err(|failed| {
        StoreError::Unavailable(format!(
            "lake database {database} did not say where the sources of this write's ranges \
             stood in the stream ({failed}): ask again"
        ))
    })?;
    for part in answered.iter_mut().flatten() {
        part.taken_from = (part.unchanged_in.iter())
            .filter_map(|(range, _)| Some((range.clone(), *taken.get(range)?)))
            .collect();
    }
    Ok(())
}
