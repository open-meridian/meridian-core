//! The rows read again at their places (`Store::rows_at`): each looked up
//! alone by its month's (dataset, sequence) index, in every range kept in
//! the database, and told from another of its sequence by its key.

use super::lock_room::place_of;
use super::*;

/// Two ranges split from one number on give two rows one sequence: each
/// place is its own row's, in the order asked, one whose row is gone left
/// out.
#[test]
fn two_ranges_rows_of_one_sequence_are_each_read_at_their_own_place() {
    let store = store();
    let dataset = unique("coinbase-1:places");
    let of_half = |low: bool| {
        (0..)
            .map(|n| format!("INS-{n}"))
            .find(|subject| (meridian_lake::range::hash(subject) < 0x8000) == low)
            .unwrap()
    };
    let (low, high) = (of_half(true), of_half(false));
    let row = |key: &str, subject: &str, at: i64| trade(&dataset, key, subject, at);
    store
        .record(&dataset, vec![row("before", &low, 100)], 1)
        .unwrap();
    store
        .split_partition(&dataset, "admin-1", "two halves", 2)
        .unwrap();
    let after = vec![row("l", &low, 200), row("h", &high, 300)];
    store.record(&dataset, after, 3).unwrap();

    let mut query = latest_query(&dataset, &low, false);
    query.subjects = vec![low, high];
    let mut places: Vec<_> = store.read(&query).unwrap().iter().map(place_of).collect();
    places.sort();
    assert_eq!(places.len(), 3);
    assert_eq!(
        places[1].1, places[2].1,
        "one sequence, two rows: {places:?}"
    );
    let gone = (dataset.clone(), places[2].1 + 1, places[2].2);
    let no_ones = (dataset.clone(), places[2].1, places[0].2);
    let [a, b, c] = [0, 1, 2].map(|at| places[at].clone());
    for (asked, answered) in [
        (vec![&a, &b, &c], vec![&a, &b, &c]),
        (vec![&c, &gone, &a, &b], vec![&c, &a, &b]),
        (vec![&b, &no_ones, &c, &a], vec![&b, &c, &a]),
        (vec![&c], vec![&c]),
        (vec![&gone], vec![]),
    ] {
        let asked: Vec<_> = asked.into_iter().cloned().collect();
        let rows = store.rows_at(DataType::Trade, &asked, 0).unwrap();
        let found: Vec<_> = rows.iter().map(place_of).collect();
        assert_eq!(found.iter().collect::<Vec<_>>(), answered, "{asked:?}");
    }
}

/// On months never analysed too, where the planner has no figure of theirs,
/// every place of a page is looked up by its dataset and sequence, those two
/// first in the index: no month is read whole, nor a dataset's every row of
/// a type.
#[test]
fn a_page_on_months_never_analysed_is_looked_up_by_each_places_sequence() {
    const ROWS: i64 = 60_000;
    let (url, store) = isolated("places_planned");
    let dataset = unique("coinbase-1:places");
    let mut raw = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    raw.execute("SELECT lake_make_range($1)", &[&dataset])
        .unwrap();
    raw.execute(
        "INSERT INTO lake_partition (dataset, head) VALUES ($1, $2)",
        &[&dataset, &ROWS],
    )
    .unwrap();
    for month in ["2010-01", "2010-02"] {
        raw.execute("SELECT lake_make_month($1, $2)", &[&dataset, &month])
            .unwrap();
    }
    let months = "SELECT m.inhrelid::regclass::text, c.reltuples < 0
                    FROM pg_inherits m JOIN pg_inherits r ON r.inhrelid = m.inhparent
                    JOIN pg_class c ON c.oid = m.inhrelid
                   WHERE r.inhparent = 'lake_row'::regclass ORDER BY 1";
    for month in raw.query(months, &[]).unwrap() {
        let month: String = month.get(0);
        raw.batch_execute(&format!(
            "ALTER TABLE {month} SET (autovacuum_enabled = false)"
        ))
        .unwrap();
    }
    raw.execute(
        "INSERT INTO lake_row
            (dataset, sequence, data_type, row_key, version, subject, subjects, kind,
             interval_ns, venue_id, valid_from_ns, valid_until_ns, recorded_at_ns,
             previous_sequence, unconverted, body, partition)
         SELECT $1, n, $2, 'k' || n, 1, 'INS-1', ARRAY['INS-1'], 0, 0, '',
                1262304000000000000 + (n % 2) * 2678400000000000 + n, 0, 1, 0, false,
                decode(repeat('ab', 300), 'hex'), $1
           FROM generate_series(1, $3::bigint) n",
        &[&dataset, &DataType::Trade.code(), &ROWS],
    )
    .unwrap();
    let never: Vec<bool> = raw
        .query(months, &[])
        .unwrap()
        .iter()
        .map(|month| month.get(1))
        .collect();
    assert_eq!(never, [true, true], "a month was analysed");

    let page: Vec<_> = (0..500).map(|n| (dataset.clone(), 1 + n * 7)).collect();
    let plan = store.rows_at_planned(DataType::Trade, &page).unwrap();
    let on_a_month = |line: &&String| line.contains("Scan") && line.contains("on lake_row_");
    let scans: Vec<_> = plan.iter().filter(on_a_month).collect();
    assert!(!scans.is_empty(), "{plan:#?}");
    assert!(
        !scans.iter().any(|line| line.contains("Seq Scan")),
        "a month read whole: {plan:#?}"
    );
    let by: Vec<_> = scans.iter().filter(|line| line.contains("Index")).collect();
    assert_eq!(by.len(), 2, "one index a month: {plan:#?}");
    assert!(
        by.iter().all(|line| line.contains("_seq ")),
        "not the (dataset, sequence) index: {plan:#?}"
    );
    let looked_up = "Index Cond: ((dataset = p.dataset) AND (sequence = p.sequence))";
    let conditions = plan.iter().filter(|line| line.trim() == looked_up);
    assert_eq!(conditions.count(), 2, "{plan:#?}");
}
