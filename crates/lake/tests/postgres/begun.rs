//! Rows PR 1b: a dataset is begun once (M2 2.1, 2.2, 10.7; 5 rule 8; DL
//! 2026-12-22, "rows PR 1b session 3's traces", ruling 1): a lake database
//! that does not answer is never one that holds no head, so no write goes
//! past it to begin again a dataset it may hold, and nothing is settled
//! from a look it did not answer.

use super::moves::{opener, record_of};
use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::Groups;
use meridian_changes::seat::Seat;
use meridian_lake::spread::Spread;
use meridian_lake::store::{Recorded, StoreError};

/// A dataset whose rendezvous owner over two groups is group 1.
fn of_group_one(tag: &str) -> String {
    (0..)
        .map(|n| unique(&format!("coinbase-1:{tag}{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 2) == 1)
        .unwrap()
}

fn row(dataset: &str, key: &str) -> Vec<Observation> {
    vec![trade(dataset, key, "BTC-USD", 10)]
}

/// Group 1's member of two over both databases, each session's statements
/// bounded, so a database whose heads are locked answers nothing; with a
/// `record`, its seat taken there and its stores wired to it.
fn group_one(urls: &[Scratch], record: Option<&Scratch>) -> Spread {
    let groups = Groups::new(1, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            let joined = if url.contains('?') { '&' } else { '?' };
            let bounded = format!("{}{joined}options=-c%20statement_timeout%3D500", &**url);
            Arc::new(
                PostgresStore::connect(&bounded, 4)
                    .unwrap()
                    .with_groups(groups)
                    .with_databases(2)
                    .in_database(d as u32),
            )
        })
        .collect();
    let one = Spread::new(stores.clone(), groups);
    let Some(record) = record else {
        one.adopt().unwrap();
        return one;
    };
    let seat = Seat {
        store: "lake".into(),
        writer_group: 1,
        writer_groups: 2,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, "lake-1", "a test's writer")
            .unwrap();
    let by = meridian_changes::TookOver {
        member: "lake-1".into(),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a test's takeover")
    };
    Store::take_over(&one, &by).unwrap();
    let seated: Arc<assignment::Seated> = Arc::new(move || {
        Some(assignment::Mover {
            holder: "lake-1".into(),
            seat: taken.token,
        })
    });
    for store in &stores {
        store.places_through_record(opener(record), Arc::clone(&seated));
    }
    one
}

/// `dataset` begun in database 0 by the one-group lake's writer, as before
/// the count was raised, its head then named its owner over two groups.
fn begun_at_one_group(urls: &[Scratch], dataset: &str) {
    let sole = PostgresStore::connect(&urls[0], 2).unwrap();
    sole.record(dataset, row(dataset, "w0"), 1_000).unwrap();
    let zero = PostgresStore::connect(&urls[0], 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap());
    assert!(zero.pin_owners().unwrap() > 0);
}

/// A session holding every head of database `url`, whose bounded readers
/// are answered nothing while it lives.
pub(super) fn silenced(url: &Scratch) -> postgres::Client {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .batch_execute("BEGIN; LOCK TABLE lake_partition IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    client
}

/// `dataset`'s head in the database at `url`; none where it holds no row.
fn head_in(url: &Scratch, dataset: &str) -> Option<i64> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_opt(
            "SELECT head FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .map(|row| row.get(0))
}

fn in_record(record: &Scratch, dataset: &str) -> bool {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    let item = assignment::Item {
        store: "lake".into(),
        item: dataset.into(),
    };
    assignment::now(&mut client, &item).unwrap().is_some()
}

/// Refused for now, naming the dataset and the database that did not answer.
fn refused_by(answered: meridian_lake::store::Result<Recorded>, dataset: &str, silent: u32) {
    let refused = answered.expect_err("a database that may hold its head did not answer");
    let words = refused.to_string();
    assert!(matches!(refused, StoreError::Unavailable(_)), "{refused:?}");
    assert!(
        words.contains(dataset)
            && words.contains(&format!("lake database {silent}"))
            && words.contains("ask again"),
        "{words}"
    );
}

/// A dataset begun in database 0 at one group, never placed in the record,
/// written by its owner over two groups while database 0 is silent.
fn never_begun_again(tag: &str, wired: bool) {
    clocked();
    let urls = two_databases();
    let dataset = of_group_one(tag);
    begun_at_one_group(&urls, &dataset);
    let record = wired.then(|| record_of(&format!("{tag}_record"), &unique("other"), 2, (0, 0)));
    let one = group_one(&urls, record.as_ref());
    let silent = silenced(&urls[0]);
    let answered = one.record(&dataset, row(&dataset, "w1"), 2_000);
    drop(silent);
    assert_eq!(
        head_in(&urls[1], &dataset),
        None,
        "begun again: {answered:?}"
    );
    if let Some(record) = &record {
        assert!(
            !in_record(record, &dataset),
            "placed as a dataset not begun"
        );
    }
    refused_by(answered, &dataset, 0);
    one.record(&dataset, row(&dataset, "w1"), 2_000)
        .expect("written where it is, once its database answers");
    assert_eq!(head_in(&urls[0], &dataset), Some(2), "one log");
    assert_eq!(head_in(&urls[1], &dataset), None);
}

/// Ruling 1(a), the trace's a: before, the database that did not answer was
/// passed over, the write went to its owner's home and the record, holding
/// no row of the dataset, placed it there: begun twice.
#[test]
fn a_dataset_headed_in_a_silent_database_is_refused_never_begun_again() {
    never_begun_again("silentbegun", true);
}

/// The same with no ownership record wired.
#[test]
fn a_dataset_headed_in_a_silent_database_is_never_begun_again_with_no_record() {
    never_begun_again("silentalone", false);
}

/// Ruling 1, "inferred, same cause": a dataset the record places in
/// database 0, one look at which failed. Asked again once it answers, it is
/// written there. Before, the failed look settled its owner's home, and
/// every write after was refused until the member started again.
#[test]
fn a_look_a_database_did_not_answer_settles_nothing() {
    clocked();
    let urls = two_databases();
    let dataset = of_group_one("oncesilent");
    begun_at_one_group(&urls, &dataset);
    let record = record_of("once_silent_record", &dataset, 2, (1, 0));
    let one = group_one(&urls, Some(&record));
    let silent = silenced(&urls[0]);
    let answered = one.record(&dataset, row(&dataset, "w1"), 2_000);
    drop(silent);
    one.record(&dataset, row(&dataset, "w1"), 2_000)
        .unwrap_or_else(|refused| panic!("written once it answers: {refused:?}"));
    refused_by(answered, &dataset, 0);
    assert_eq!(head_in(&urls[0], &dataset), Some(2));
    assert_eq!(head_in(&urls[1], &dataset), None);
}

/// Ruling 1(a), its cost and its bound (M2 2.2, A11): while database 0 is
/// silent, a dataset the record names in database 1 is written there, by a
/// member that has looked at nothing yet, and so is one this writer began
/// since its take; one the record does not name is begun nowhere until
/// database 0 answers, then once.
#[test]
fn only_what_the_record_does_not_name_waits_for_a_silent_database() {
    clocked();
    let urls = two_databases();
    let (named, new) = (of_group_one("named"), of_group_one("new"));
    let record = record_of("names_record", &named, 2, (1, 1));
    let one = group_one(&urls, Some(&record));
    let since = of_group_one("since");
    one.record(&since, row(&since, "s0"), 1_000)
        .expect("begun while both answer");
    let silent = silenced(&urls[0]);
    for (dataset, key) in [(&named, "n0"), (&since, "s1"), (&named, "n1")] {
        one.record(dataset, row(dataset, key), 2_000)
            .unwrap_or_else(|refused| panic!("{dataset} is database 1's: {refused:?}"));
    }
    let answered = one.record(&new, row(&new, "w0"), 2_000);
    drop(silent);
    assert_eq!(head_in(&urls[1], &new), None, "begun: {answered:?}");
    refused_by(answered, &new, 0);
    assert!(!in_record(&record, &new), "not placed either");
    one.record(&new, row(&new, "w0"), 2_000)
        .expect("begun once every database answered");
    assert_eq!(head_in(&urls[1], &new), Some(1));
    assert!(in_record(&record, &new));
}
