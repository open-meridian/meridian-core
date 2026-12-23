//! M2 4.2 step 5: a range the record holds a close for, whose row a failover
//! lost, is copied again, never begun again at 1 by its own writer.

use super::*;

/// Group 1's member of database 1, its seat taken and raised there.
fn member(a: &Across, record: &Scratch) -> Arc<PostgresStore> {
    let by = take_items_of(record, 1, "lake-1");
    let seated = assignment::Mover {
        holder: by.member.clone(),
        seat: by.token.expect("a token"),
    };
    let store = Arc::clone(&a.ones[1]);
    store.places_through_record(opener(record), Arc::new(move || Some(seated.clone())));
    store.take_over(&by).expect("raised");
    store
}

fn write(store: &PostgresStore, dataset: &str, key: &str, symbol: &str) -> Result<(), String> {
    store
        .record(dataset, vec![trade(dataset, key, symbol, 41)], 5_000)
        .map(drop)
        .map_err(|failed| failed.to_string())
}

/// The rows of `dataset` and of its halves that `url` holds.
fn rows_held(url: &str, dataset: &str) -> Vec<(String, i64)> {
    session(url)
        .query(
            "SELECT dataset, head FROM lake_partition
              WHERE dataset = $1 OR starts_with(dataset, $1 || '/') ORDER BY dataset",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Refused at every ask, by name, with no row made; then copied again whole
/// by the sweep, and written on from its close.
fn copied_never_begun(a: &Across, record: &Scratch, one: &PostgresStore, of: &str, closed: i64) {
    for ask in 0..3 {
        let refused = write(one, of, "early", "BTC-USD").expect_err("begun again at 1");
        assert_eq!(rows_held(&a.urls[1], of), [], "ask {ask}: {refused}");
        if ask > 0 {
            both_said(&refused, closed, 0);
        }
    }
    both_said(&one.item_served(of).expect_err("held"), closed, 0);
    served_again(a, record, of, closed);
}

/// The row lost, and its group's member taking its seat again and writing
/// before the sweep. Before, no take or write held it, so nothing named it.
#[test]
fn a_moved_range_whose_row_was_lost_is_not_begun_again_after_a_take() {
    let (a, record, partition, closed) =
        moved_across_then("lake-begun-take", |url, of, _| row_gone(url, of));
    let one = member(&a, &record);
    let words = one.item_served(&partition).expect_err("held by the take");
    both_said(&words, closed, 0);
    copied_never_begun(&a, &record, &one, &partition, closed);
}

/// The row lost under a member that had written it, with no take since.
/// Before, its writes were refused and the range was not held.
#[test]
fn a_moved_range_whose_row_was_lost_under_its_writer_is_not_begun_again() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-live", |_, _, _| {});
    no_stream(&a);
    sweep(&a, &record);
    let one = member(&a, &record);
    write(&one, &partition, "first", "BTC-USD").expect("written");
    row_gone(&a.urls[1], &partition);
    copied_never_begun(&a, &record, &one, &partition, closed);
}

/// The range split since it was opened, and its row and its halves' lost
/// with the split: a write finds neither, and the whole is refused.
#[test]
fn a_half_whose_split_was_lost_is_not_begun_by_its_writer() {
    let (a, record, partition, closed) = moved_across_then("lake-begun-half", |_, _, _| {});
    no_stream(&a);
    sweep(&a, &record);
    let one = member(&a, &record);
    one.split_partition(&partition, "admin-1", "two halves", 1_100)
        .expect("split");
    write(&one, &partition, "first", &a.low).expect("written to its half");
    for (range, _) in rows_held(&a.urls[1], &partition) {
        row_gone(&a.urls[1], &range);
    }
    for ask in 0..3 {
        let refused = write(&one, &partition, "early", &a.low).expect_err("a half begun again");
        assert_eq!(
            rows_held(&a.urls[1], &partition),
            [],
            "ask {ask}: {refused}"
        );
    }
    sweep(&a, &record);
    assert_eq!(
        rows_held(&a.urls[1], &partition),
        [(partition.clone(), closed)],
        "copied again, whole"
    );
}
