//! A read of several datasets past its member's share of the lock table,
//! made in runs of whole datasets (`postgres/reads.rs`): the same rows in the
//! same order at one cut-off, each run counted alone, and a refusal that
//! never leaves it answered in part.

use super::*;

/// Datasets named in this order by a server of the en_US collation, and in
/// another by their bytes, `B` before `a`.
const NAMED: [&str; 4] = ["a", "B", "c", "D"];

/// A lake of [`NAMED`] datasets, in its server's own order, each of [`MONTHS`] months and the rows m0
/// and m1, recorded at 1 and 2.
pub(super) fn named() -> Lake {
    clocked();
    let mut lake = Lake {
        url: databases(1).remove(0),
        datasets: NAMED.map(unique).to_vec(),
    };
    let ordered = "SELECT array_agg(d ORDER BY d) FROM unnest($1::text[]) AS d";
    let ordered = lake.raw().query_one(ordered, &[&lake.datasets]).unwrap();
    lake.datasets = ordered.get(0);
    let store = lake.member(1);
    for dataset in &lake.datasets {
        for (n, row_key) in ["m0", "m1"].into_iter().enumerate() {
            let row = trade(dataset, row_key, "INS-1", FROM_NS);
            store.record(dataset, vec![row], 1 + n as i64).unwrap();
        }
        lake.made(dataset, 1..MONTHS);
    }
    lake
}

/// Every one of `lake`'s datasets, the last named first and one named twice.
pub(super) fn of_all(lake: &Lake, latest_only: bool) -> Query {
    let mut query = latest_query(&lake.datasets[0], "INS-1", latest_only);
    query.datasets.extend(lake.datasets.iter().rev().cloned());
    query
}

/// What each row of `query` was of, its dataset and key, and its price; and
/// the most locks counted as one was handed on.
pub(super) fn answered(store: &PostgresStore, query: &Query) -> (Vec<(String, String, i64)>, u64) {
    let (mut found, mut most) = (Vec::new(), 0);
    store
        .read_each(query, &mut |row| {
            most = most.max(store.locks_in_flight().1);
            found.push(said_of(&row));
            Ok(())
        })
        .unwrap();
    (found, most)
}

fn said_of(row: &Observation) -> (String, String, i64) {
    let Observation::Trade(of) = row else {
        panic!("{row:?}")
    };
    let price = of.price.as_ref().and_then(|price| price.amount.as_ref());
    let key = row.meta().row_key.clone();
    (row.dataset().to_string(), key, price.unwrap().low as i64)
}

/// The price of every row, and of one [`restated`].
const PRICE: i64 = 62_000;
const RESTATED: i64 = 1;

/// `row_key` of `dataset` restated at another price.
fn restated(lake: &Lake, dataset: &str, row_key: &str, now_ns: i64) {
    let mut row = trade(dataset, row_key, "INS-1", FROM_NS);
    if let Observation::Trade(of) = &mut row {
        let amount = of.price.as_mut().and_then(|price| price.amount.as_mut());
        amount.unwrap().low = RESTATED as _;
    }
    let recorded = lake.member(1).record(dataset, vec![row], now_ns);
    recorded.expect("a restatement");
}

/// Whatever the read asks, its runs answer the rows one transaction does, in
/// its order: the database's own of the names, not their bytes'. No dataset
/// is in two, and none is begun past the share.
#[test]
fn a_read_past_the_share_answers_in_runs_what_one_transaction_does() {
    let lake = named();
    let mut by_bytes = lake.datasets.clone();
    by_bytes.sort();
    let cased = "SELECT 'a' < 'B'";
    let cased: bool = lake.raw().query_one(cased, &[]).unwrap().get(0);
    assert_eq!(by_bytes != lake.datasets, cased, "the server's own order");
    let after = lake.datasets.iter().map(|of| (of.clone(), 0)).collect();
    for (when, latest_only, published) in [
        (When::Latest { at_ns: 0 }, true, 0),
        (When::Latest { at_ns: 0 }, false, 0),
        (When::Latest { at_ns: 0 }, false, i64::MAX),
        (
            When::Range {
                from_ns: 1,
                until_ns: 0,
            },
            false,
            0,
        ),
        (When::After(after), false, 0),
    ] {
        let mut query = of_all(&lake, latest_only);
        (query.when, query.published_as_of_ns) = (when, published);
        let store = lake.member(2).with_lock_budget(0);
        let (whole, _) = answered(&store, &query);
        for share in [1, 2, 3] {
            let store = store_of(&lake, share * A_READ);
            let (found, most) = answered(&store, &query);
            assert_eq!(found, whole, "{:?} at {share}", query.when);
            assert!(most <= share * A_READ, "{most} past a share of {share}");
            assert_eq!(store.locks_in_flight().1, 0);
        }
        // One that fits stays one transaction.
        let rows = if latest_only { 4 } else { 8 };
        assert_eq!(whole.len(), rows, "{whole:?}");
        let (_, most) = answered(&store_of(&lake, 4 * A_READ), &query);
        assert_eq!(most, 4 * A_READ);
    }
}

pub(super) fn store_of(lake: &Lake, share: u64) -> PostgresStore {
    lake.member(2).with_lock_budget(share)
}

/// A row stamped past the cut-off as an earlier run is answered is in no
/// later one, which finds the version before it; the heads the read says it
/// answers from, every dataset's, are of before its first run.
#[test]
fn a_row_stamped_past_the_cut_off_between_two_runs_is_in_neither() {
    let lake = named();
    let store = store_of(&lake, A_READ);
    let last = &lake.datasets[3];
    let mut query = of_all(&lake, true);
    query.as_of_ns = 10;
    let (before, _) = answered(&store, &query);
    let mut found = Vec::new();
    meridian_lake::postgres::stamp_from_snapshot();
    let read = store.read_each(&query, &mut |row| {
        if found.is_empty() {
            restated(&lake, last, "m1", i64::MAX - 1);
        }
        found.push(said_of(&row));
        Ok(())
    });
    let heads = meridian_lake::postgres::snapshot_heads().expect("the read's heads");
    read.unwrap();
    assert_eq!(found, before);
    let each = lake.datasets.iter().map(|of| (of.clone(), 2)).collect();
    assert_eq!(heads, each);
}

/// A read given no cut-off is given none by its runs: a row another member
/// stamped ahead of this one's clock, at or below the heads the read says,
/// is in the answer, or a follower would pass it and never be given it.
#[test]
fn a_row_stamped_ahead_of_the_members_clock_is_in_a_read_given_no_cut_off() {
    let lake = named();
    let last = &lake.datasets[3];
    restated(&lake, last, "m1", i64::MAX - 1);
    meridian_lake::postgres::stamp_from_snapshot();
    let (found, _) = answered(&store_of(&lake, A_READ), &of_all(&lake, true));
    let heads = meridian_lake::postgres::snapshot_heads().expect("the read's heads");
    assert_eq!(heads[last], 3);
    let its: Vec<_> = found.iter().filter(|(of, _, _)| of == last).collect();
    assert_eq!(its, [&(last.clone(), "m1".to_string(), RESTATED)]);
}

// INTERIM(v32): a row stamped before a read's cut-off and committed between two of its runs, or an assessment or a closed day's amendment recorded between two runs of a page's rows, is in the later one, since the cut-off is a time and not a sequence, until a read is cut by sequence (ruling 1226b C)
/// Such a row is past the heads the read says, so a follower is given it
/// again and loses nothing.
#[test]
fn a_row_stamped_before_the_cut_off_and_committed_between_two_runs_is_in_the_later() {
    let lake = named();
    let store = store_of(&lake, A_READ);
    let (first, last) = (&lake.datasets[0], &lake.datasets[3]);
    let mut query = of_all(&lake, true);
    query.as_of_ns = 10;
    let mut found = Vec::new();
    meridian_lake::postgres::stamp_from_snapshot();
    let read = store.read_each(&query, &mut |row| {
        if found.is_empty() {
            restated(&lake, first, "m1", 5);
            restated(&lake, last, "m1", 5);
        }
        found.push(said_of(&row));
        Ok(())
    });
    let heads = meridian_lake::postgres::snapshot_heads().expect("the read's heads");
    read.unwrap();
    let of = |dataset: &str| -> Vec<i64> {
        let its = found.iter().filter(|(of, _, _)| of == dataset);
        its.map(|(_, _, price)| *price).collect()
    };
    assert_eq!(of(first), [PRICE], "its run had begun");
    assert_eq!(of(last), [RESTATED]);
    assert_eq!((heads[first], heads[last]), (2, 2));
}

/// A run lets go of its locks before the next is begun: a write asked as the
/// first is read is recorded before the second.
#[test]
fn a_write_asked_during_a_run_is_recorded_before_the_next() {
    let lake = named();
    let store = Arc::new(lake.member_of(2 * A_READ));
    let mut writing = None;
    let mut query = of_all(&lake, true);
    query.as_of_ns = 10;
    store
        .read_each(&query, &mut |row| {
            if writing.is_none() {
                let (writes, dataset) = (Arc::clone(&store), row.dataset().to_string());
                writing = Some(std::thread::spawn(move || {
                    let row = trade(&dataset, "w", "INS-1", FROM_NS);
                    writes.record(&dataset, vec![row], 20).unwrap()
                }));
                assert!(one_waits(&store), "the write never waited");
            }
            if row.dataset() == lake.datasets[2] {
                let writing = writing.as_ref().unwrap();
                assert!(soon(|| writing.is_finished()), "it waited on");
            }
            Ok(())
        })
        .unwrap();
    writing.unwrap().join().unwrap();
}

pub(super) fn one_waits(store: &PostgresStore) -> bool {
    soon(|| store.locks_in_flight().2 == 1)
}

/// The words a read in runs ends in once rows were handed on: to be asked
/// again, never refused for good.
pub(super) fn asks_again(refused: Result<(), StoreError>) -> String {
    let said = refused.unwrap_err().to_string();
    assert!(said.contains("ask again"), "{said}");
    assert!(meridian_bus::refusal_facts(&said).is_none(), "{said}");
    said
}

/// A dataset another read finds past the whole budget as an earlier run is
/// answered is refused for load by this one, which handed rows on, and
/// TOO_WIDE by the next.
#[test]
fn a_run_found_too_wide_after_rows_were_handed_on_is_overloaded() {
    let lake = named();
    // A share of three, half the budget: a run of two, which leaves another
    // read room for one, and one of each after.
    lake.made(&lake.datasets[2], MONTHS..3 * MONTHS);
    let store = store_of(&lake, 6 * A_READ).among(4);
    let last = &lake.datasets[3];
    let mut handed = 0;
    let refused = store.read_each(&of_all(&lake, true), &mut |_| {
        if handed == 0 {
            lake.made(last, MONTHS..7 * MONTHS);
            // Found so by another read, and known to every one from here on.
            asks_again(read(&store, last).map(drop));
        }
        handed += 1;
        Ok(())
    });
    let said = asks_again(refused);
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert_eq!((handed, store.locks_in_flight().1), (3, 0));

    let refused = store.read_each(&of_all(&lake, true), &mut |_| panic!("a row"));
    let said = refused.unwrap_err().to_string();
    assert!(meridian_bus::refusal_facts(&said).is_some(), "{said}");
}

/// No run is begun once the read's caller has gone, though there is room for
/// it: its answer would reach nobody. Where no deadline is known, none is
/// refused for one.
#[test]
fn a_run_is_not_begun_past_the_whole_reads_deadline() {
    let lake = named();
    let store = store_of(&lake, A_READ);
    let took = Duration::from_millis(500);
    for (deadline, begun) in [(Some(std::time::Instant::now() + took), 1), (None, 4)] {
        let mut handed = 0;
        let read = meridian_bus::read_after::within_deadline(deadline, || {
            store.read_each(&of_all(&lake, true), &mut |_| {
                handed += 1;
                std::thread::sleep(took / handed);
                Ok(())
            })
        });
        match deadline {
            Some(_) => {
                let said = asks_again(read);
                assert!(said.contains("the caller's deadline"), "{said}");
            }
            None => read.unwrap(),
        }
        assert_eq!((handed, store.locks_in_flight().1), (begun, 0));
    }
}

/// A run answered short of what its read's first part was -- another read
/// replica, behind it -- ends the read: its watermark would pass rows it
/// never held.
#[test]
fn a_run_read_short_of_the_reads_own_heads_is_refused() {
    let lake = named();
    let store = store_of(&lake, A_READ);
    let mut handed = 0;
    meridian_lake::postgres::stamp_from_snapshot();
    let refused = store.read_each(&of_all(&lake, true), &mut |_| {
        if handed == 0 {
            let behind = "UPDATE lake_partition SET head = 1 WHERE dataset = $1";
            let last = &lake.datasets[3];
            assert_eq!(lake.raw().execute(behind, &[last]).unwrap(), 1);
        }
        handed += 1;
        Ok(())
    });
    let _ = meridian_lake::postgres::snapshot_heads();
    let said = asks_again(refused);
    assert!(said.contains(lake.datasets[3].as_str()), "{said}");
    assert_eq!(handed, 3);
}
