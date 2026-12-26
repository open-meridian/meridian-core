//! Rows served and not kept, of a dataset split into ranges: each is
//! numbered in the range its key's anchor is in, as a kept one is.

use super::*;

/// A key first recorded, while its dataset was kept, under one record of a
/// replacement, then sent under the other with the dataset no longer kept.
/// One writer group's member knows no ranges, so the store asks the
/// database's.
#[test]
fn a_restated_key_is_served_in_its_own_range_by_a_member_that_knows_no_ranges() {
    let store = store();
    let dataset = unique("coinbase-1:live");
    let (low, high) = halves_of(&unique("LCL-SERVED"));
    let row = |subject: &str, at| vec![trade(&dataset, "k", subject, at)];
    store.record(&dataset, row(&low, 10), 1_000).unwrap();
    store
        .split_partition(&dataset, "admin-1", "a busy dataset", 1_500)
        .unwrap();
    store.keep_alias(&low, &high, 1_600).unwrap();

    let readers = ["reader".to_string()];
    let served = store
        .serve_unkept(&dataset, row(&high, 20), &readers, None, 2_000)
        .unwrap();
    assert_eq!(
        served.partition_of(&dataset, 0),
        format!("{dataset}/0000-7fff"),
        "its key's range, not its new subject's"
    );
    // A key first recorded under it goes by it.
    let new = vec![trade(&dataset, "new", &high, 21)];
    let served = store
        .serve_unkept(&dataset, new, &readers, None, 2_100)
        .unwrap();
    assert_eq!(
        served.partition_of(&dataset, 0),
        format!("{dataset}/8000-ffff")
    );
}
