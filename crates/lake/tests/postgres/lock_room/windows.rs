//! A read by its window: what its transaction locks, and where it is counted
//! (`postgres/reads.rs`).

use super::*;

/// The first nanosecond of a month from 1990 on, the first being 0: [`FROM_NS`],
/// and each year's days counted with its leap day.
fn month_ns(m: u64) -> i64 {
    let (year, month) = (m / 12, (m % 12) as usize);
    let leap = |year: u64| i64::from(year % 4 == 2);
    let before: i64 = (0..year).map(|of| 365 + leap(of)).sum();
    let its = [31, 28 + leap(year), 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    FROM_NS + (before + its[..month].iter().sum::<i64>()) * 86_400 * 1_000_000_000
}

/// The months `from` up to `until`, not in it.
fn window(from: u64, until: u64) -> When {
    When::Range {
        from_ns: month_ns(from),
        until_ns: month_ns(until),
    }
}

/// A rate's row of a month.
fn rate_in(dataset: &str, m: u64) -> Observation {
    let state = meridian_domain::v1::QualityState::Valid;
    let mut row = rate_row(dataset, &format!("r{m}"), "INS-1", 430, 1, state);
    if let Observation::Rate(of) = &mut row {
        of.meta.as_mut().unwrap().valid_from_ns = month_ns(m);
    }
    row
}

/// The relations of `lake_row`'s months the member's sessions hold locked:
/// each table and its indexes.
fn relations_locked(lake: &Lake) -> i64 {
    lake.raw()
        .query_one(
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
               JOIN pg_class c ON c.oid = l.relation
              WHERE a.application_name = 'lake_room'
                AND a.datname = current_database() AND l.locktype = 'relation'
                AND c.relname ~ '^lake_row_[0-9a-f]{16}_'",
            &[],
        )
        .unwrap()
        .get(0)
}

/// A read by its window locks the window's months of its own datasets and no
/// other: 14 relations a month of each, however its rows are chosen, and
/// each time it is run again on one session.
#[test]
fn a_read_by_its_window_locks_the_windows_months_alone() {
    let lake = Lake::of(3);
    let store = lake.member(1);
    for dataset in &lake.datasets {
        let rows = (3..6).map(|m| trade(dataset, &format!("m{m}"), "INS-1", month_ns(m)));
        store.record(dataset, rows.collect(), 2).unwrap();
        let rates = (3..6).map(|m| rate_in(dataset, m));
        store.record(dataset, rates.collect(), 3).unwrap();
    }
    for time in 1..=7 {
        for (data_type, published) in [
            (DataType::Trade, 0),
            (DataType::Trade, i64::MAX),
            (DataType::Rate, i64::MAX),
        ] {
            let mut query = latest_query(&lake.datasets[0], "INS-1", false);
            query.datasets.push(lake.datasets[1].clone());
            query.data_type = data_type;
            query.when = window(3, 6);
            query.published_as_of_ns = published;
            let mut found = 0;
            store
                .read_each(&query, &mut |_| {
                    found += 1;
                    if found == 1 {
                        let said = format!("{data_type:?} published {published}, time {time}");
                        assert_eq!(relations_locked(&lake), 14 * 3 * 2, "{said}");
                        for dataset in &lake.datasets[..2] {
                            assert_eq!(months_locked(&lake, dataset, true), 3, "{said}");
                        }
                        assert_eq!(months_locked(&lake, &lake.datasets[2], true), 0, "{said}");
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(found, 6, "{data_type:?} published {published}");
        }
    }
}

/// A lake of datasets each of twenty months from [`FROM_NS`] on.
fn of_twenty_months(datasets: usize) -> Lake {
    let lake = Lake::of(datasets);
    for dataset in &lake.datasets {
        lake.made(dataset, MONTHS..2 * MONTHS);
    }
    lake
}

/// The locks `store` counts a read of `datasets` by `when` at, once begun.
fn counted(store: &PostgresStore, datasets: &[String], when: When) -> u64 {
    let mut query = latest_query(&datasets[0], "INS-1", false);
    (query.datasets, query.when) = (datasets.to_vec(), when);
    let (rows, most) = runs::answered(store, &query);
    assert_eq!(rows.len(), datasets.len(), "{rows:?}");
    assert_eq!(store.locks_in_flight().1, 0);
    most
}

/// What a read by its window may lock is counted once that passes thirteen
/// months of one range, a year's most: at the window's months of each range,
/// or those it keeps where they are fewer.
#[test]
fn a_read_by_its_window_is_counted_past_thirteen_months_of_one_range() {
    let lake = of_twenty_months(3);
    let split = &lake.datasets[2..];
    let store = lake.member(2).with_lock_budget(1_000_000);
    let one = &lake.datasets[..1];
    assert_eq!(counted(&store, one, window(0, 13)), 0, "not known yet");
    assert_eq!(counted(&store, one, window(0, 14)), 14 * 14);
    assert_eq!(counted(&store, one, window(0, 13)), 0, "known");
    let year = When::Range {
        from_ns: FROM_NS,
        until_ns: FROM_NS + 366 * 86_400 * 1_000_000_000,
    };
    assert_eq!(counted(&store, one, year), 0, "a year, of 13 months");
    assert_eq!(counted(&store, one, window(0, 60)), 14 * 20, "those kept");

    // Two datasets, one of them not known; and a day of as many as pass it.
    let two = &lake.datasets[..2];
    assert_eq!(counted(&store, two, window(0, 13)), 2 * 14 * 13);
    assert_eq!(counted(&store, two, window(0, 6)), 0, "168 in all");
    let twice = [two, two].concat();
    let mut query = latest_query(&two[0], "INS-1", false);
    (query.datasets, query.when) = (twice, window(0, 6));
    assert_eq!(runs::answered(&store, &query).1, 0, "each named twice");

    // Two ranges of one dataset, once they are known.
    lake.member(2)
        .split_partition(&split[0], "test", "its size", 3)
        .unwrap();
    let children = "SELECT dataset FROM lake_partition
                     WHERE closed_at IS NULL AND starts_with(dataset, $1 || '/')";
    let children = lake.raw().query(children, &[&split[0]]).unwrap();
    lake.made(children[0].get(0), 0..2 * MONTHS);
    assert_eq!(counted(&store, split, window(0, 13)), 0, "not known yet");
    assert_eq!(read(&store, &split[0]).unwrap(), ["m0"]);
    assert_eq!(counted(&store, split, window(0, 13)), 2 * 14 * 13);

    // Its window is what is held to the budget, not all its dataset keeps.
    let narrow = lake.member(2).with_lock_budget(14 * 14);
    assert_eq!(counted(&narrow, one, window(0, 14)), 14 * 14);
}

/// One counted that fits the member's share asks the server nothing, though
/// its other sessions hold more than the budget; one past it does.
#[test]
fn a_read_by_its_window_that_fits_the_share_asks_the_server_nothing() {
    let lake = of_twenty_months(1);
    let mut member = Narrowed::at(&lake, 2 * 14 * 14);
    let held = "SELECT pg_advisory_xact_lock(n) FROM generate_series(2, 1000) AS n";
    member.other.batch_execute(held).unwrap();
    let (store, dataset) = (&member.store, &lake.datasets);
    assert_eq!(counted(store, dataset, window(0, 14)), 14 * 14);
    let mut wider = latest_query(&dataset[0], "INS-1", false);
    wider.when = window(0, 15);
    member.refuses(|| store.read(&wider).map(drop));
}

/// One past the member's share is made in runs of as many datasets as the
/// share holds the window's months of: each of its rows is there once, in
/// the order one transaction answers them, and none outside the window.
#[test]
fn a_read_by_its_window_past_the_share_is_made_in_runs_of_the_windows_months() {
    const A_WINDOW: u64 = 14 * 7;
    let lake = runs::named();
    for dataset in &lake.datasets {
        let rows = [2, 6, 7, 8].map(|m| trade(dataset, &format!("in{m}"), "INS-1", month_ns(m)));
        lake.member(1).record(dataset, rows.to_vec(), 5).unwrap();
    }
    for published in [0, i64::MAX] {
        let mut query = runs::of_all(&lake, false);
        (query.when, query.published_as_of_ns) = (window(0, 7), published);
        let (whole, uncounted) = runs::answered(&lake.member(2).with_lock_budget(0), &query);
        assert_eq!((whole.len(), uncounted), (4 * 4, 0), "{whole:?}");
        for datasets in [1, 2, 3, 4] {
            let share = datasets * A_WINDOW;
            let (found, most) = runs::answered(&runs::store_of(&lake, share), &query);
            assert_eq!(found, whole, "in runs of {datasets}");
            assert_eq!(most, share, "the window's months, not its datasets'");
        }
    }
}
