//! Rows PR 1b, row 3: another group's dataset is found by the ownership
//! record's map, never by asking every lake database (M2 2.3; 5 rules 2 to
//! 4; 6.2; DL 2026-12-25 00:19, 2). A silent database that holds nothing of
//! it holds up nothing of it.

use super::begun::silenced;
use super::moves::closes::take_items_among;
use super::moves::{opener, three_databases};
use super::silent::Heard;
use super::*;
use meridian_changes::assignment;
use meridian_changes::groups::Groups;
use meridian_domain::v1::QualityState;
use meridian_lake::partition_moves::OpenRecord;
use meridian_lake::spread::Spread;
use meridian_lake::store::Assessment;

/// Group 0's member of [`three_databases`], its stores wired to the record
/// `open` reaches, each session's statements bounded, so a database whose heads are locked
/// answers nothing.
fn zero_of(urls: &[Scratch], open: Arc<OpenRecord>) -> Spread {
    zero_among(urls, 3, open)
}

/// [`zero_of`] where the member counts `groups` writer groups.
fn zero_among(urls: &[Scratch], groups: u32, open: Arc<OpenRecord>) -> Spread {
    let groups = Groups::new(0, groups).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .enumerate()
        .map(|(d, url)| {
            let joined = if url.contains('?') { '&' } else { '?' };
            let bounded = format!("{}{joined}options=-c%20statement_timeout%3D500", &**url);
            let store = PostgresStore::connect(&bounded, 4)
                .unwrap()
                .with_groups(groups)
                .with_databases(3)
                .in_database(d as u32);
            store.places_through_record(Arc::clone(&open), Arc::new(|| None));
            Arc::new(store)
        })
        .collect();
    Spread::new(stores, groups)
}

/// Group 2's store of the database at `url`, the lake's `database`.
fn two_in(url: &Scratch, database: u32) -> PostgresStore {
    PostgresStore::connect(url, 2)
        .unwrap()
        .with_groups(Groups::new(2, 3).unwrap())
        .with_databases(3)
        .in_database(database)
}

/// [`three_databases`], the dataset, group 2's, held in database 1 and in no
/// other: away from its group's home, as a moved range is. The databases,
/// the dataset and the record, which names it there.
fn held_in_one(tag: &str) -> (Vec<Scratch>, String, Scratch) {
    let (urls, _stores, dataset, record) = three_databases(tag);
    let one = two_in(&urls[1], 1);
    one.adopt().unwrap();
    one.record(&dataset, vec![trade(&dataset, "k", "BTC-USD", 10)], 1_000)
        .expect("written in database 1");
    let change = |url: &Scratch, sql: &str| {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        assert_eq!(client.execute(sql, &[&dataset]).unwrap(), 1, "{sql}");
    };
    change(&urls[2], "DELETE FROM lake_partition WHERE dataset = $1");
    change(
        &record,
        "UPDATE ownership_assignment SET database = 1 WHERE item = $1",
    );
    // Its group's take: its head there at the token the record holds.
    one.take_over(&take_items_among(&record, 2, "lake-2", 3))
        .expect("raised");
    (urls, dataset, record)
}

fn assessed(dataset: &str, at_ns: i64) -> Assessment {
    Assessment {
        dataset: dataset.to_string(),
        sequence: 1,
        row_key: "k".into(),
        version: 1,
        state: QualityState::Suspicious as i32,
        reasons: Vec::new(),
        by_instance: "a-test".into(),
        at_ns,
    }
}

/// When each assessment of `dataset` the database at `url` holds was made.
fn kept(url: &Scratch, dataset: &str) -> Vec<i64> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT at_ns FROM lake_quality_assessment WHERE dataset = $1 ORDER BY at_ns",
            &[&dataset],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// Group 2's dataset in database 1, and its group's home, which holds nothing
/// of it, silent: an assessment is copied beside its rows, and the next
/// reconcile copies one a crash left in database 0 alone. Before, both
/// waited for that one.
#[test]
fn another_groups_dataset_is_annotated_beside_a_silent_database_that_holds_none_of_it() {
    let (urls, dataset, record) = held_in_one("annotated");
    let zero = zero_of(&urls, opener(&record));
    let silent = silenced(&urls[2]);
    zero.assess(&[assessed(&dataset, 7)]).expect("kept");
    assert_eq!(kept(&urls[1], &dataset), [7]);
    zero.database(0)
        .assess(&[assessed(&dataset, 8)])
        .expect("kept in database 0");
    let reconciled = zero.reconcile();
    assert_eq!(kept(&urls[1], &dataset), [7, 8], "{reconciled:?}");
    drop(silent);
    zero.reconcile().expect("every database answers");
}

/// A reconcile that a silent database keeps one dataset's assessments from,
/// and that copied another's: the log says both in one line, what it copied
/// and the first failure. Before, it said the failure alone, as if nothing
/// had been reconciled.
#[test]
fn a_reconcile_that_goes_on_past_a_failure_says_what_it_copied() {
    let (urls, dataset, record) = held_in_one("annotated-said");
    let zero = zero_of(&urls, opener(&record));
    // The record holds nothing of it: its owner's home, database 2, is asked.
    let at_home = (0..)
        .map(|n| unique(&format!("coinbase-1:annotated-silent{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, 3) == 2)
        .unwrap();
    zero.database(0)
        .assess(&[assessed(&dataset, 7), assessed(&at_home, 7)])
        .expect("kept in database 0");
    let silent = silenced(&urls[2]);
    let heard = Heard::default();
    tracing::subscriber::with_default(heard.clone(), || zero.reconcile_and_say());
    drop(silent);
    assert_eq!(kept(&urls[1], &dataset), [7]);
    let said = heard.0.lock().unwrap().clone();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("copied=1 "), "{said:?}");
    assert!(said[0].contains(&at_home), "the first failure: {said:?}");
}

/// `dataset`, group 2's in database 1 at `url`, split there and in the
/// record.
fn split_in(url: &Scratch, record: &Scratch, dataset: &str) {
    two_in(url, 1)
        .split_partition(dataset, "admin-1", "two halves", 1_100)
        .expect("split");
    halves_recorded(record, dataset, [(2, 1), (2, 1)]);
}

/// `dataset`'s halves, the lower first.
fn halves(dataset: &str) -> [String; 2] {
    let (lower, upper) = meridian_lake::range::halves(0, u16::MAX).unwrap();
    [lower, upper].map(|(lo, hi)| meridian_lake::range::id(dataset, lo, hi))
}

/// `dataset` split in the record: a row for each half, the lower first, at
/// its writer group and database in `held`, and none for the dataset.
fn halves_recorded(record: &Scratch, dataset: &str, held: [(u32, u32); 2]) {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    client
        .execute(
            "DELETE FROM ownership_assignment WHERE starts_with(item, $1)",
            &[&dataset],
        )
        .unwrap();
    for (half, (group, database)) in halves(dataset).into_iter().zip(held) {
        let half = assignment::Item {
            store: "lake".into(),
            item: half,
        };
        assignment::seed(&mut client, &half, group, database, 1).unwrap();
    }
}

/// The dataset split where it is: asked by its ranges, as the record names
/// them, not by its own name, which it holds no longer.
#[test]
fn a_split_datasets_annotations_go_where_the_record_names_its_ranges() {
    let (urls, dataset, record) = held_in_one("annotated-split");
    split_in(&urls[1], &record, &dataset);
    let zero = zero_of(&urls, opener(&record));
    let silent = silenced(&urls[2]);
    let heard = Heard::default();
    tracing::subscriber::with_default(heard.clone(), || {
        zero.assess(&[assessed(&dataset, 7)]).expect("kept")
    });
    // An assessment is answered once database 0 keeps it. Its copy beside
    // the rows is tried once, each step within its own time, and one not
    // made is only logged: the next reconcile makes it. So a copy a busy
    // server kept back is asked for again, a set number of times and never
    // for longer, and one routed anywhere else is not there after any.
    let mut reconciled = Vec::new();
    while kept(&urls[1], &dataset) != [7] && reconciled.len() < 3 {
        reconciled.push(format!("{:?}", zero.reconcile()));
    }
    let said = heard.0.lock().unwrap().clone();
    assert_eq!(
        kept(&urls[1], &dataset),
        [7],
        "said as it was assessed: {said:?}; reconciled since: {reconciled:?}"
    );
    assert_eq!(zero.lowest_kept(&dataset).expect("read there"), Some(1));
    drop(silent);
    assert_eq!(kept(&urls[2], &dataset), Vec::<i64>::new());
}

/// The database that holds the dataset silent, or the record: what is kept
/// in database 0 stays, and the reconcile after copies it. Nothing goes to
/// a database the record does not name.
#[test]
fn an_annotation_waits_for_its_datasets_own_database_or_the_record() {
    let (urls, dataset, record) = held_in_one("annotated-own");
    let zero = zero_of(&urls, opener(&record));
    let silent = silenced(&urls[1]);
    zero.assess(&[assessed(&dataset, 7)]).expect("kept");
    let refused = zero.reconcile().expect_err("database 1 is silent");
    assert!(refused.to_string().contains("database 1"), "{refused}");
    drop(silent);
    // No map held, and no record to read it from: no database is guessed.
    let unread = zero_of(&urls, Arc::new(|| Err("down".into())));
    let refused = unread.reconcile().expect_err("the record is down");
    assert!(refused.to_string().contains("ask again"), "{refused}");
    for elsewhere in [&urls[2], &urls[1]] {
        assert_eq!(kept(elsewhere, &dataset), Vec::<i64>::new());
    }
    zero.reconcile().expect("it answers again");
    assert_eq!(kept(&urls[1], &dataset), [7]);
}

/// An item placed in a database past this member's count since each store
/// last looked for what it does not reach (a look of every few seconds): the
/// counts' own map says so, and every count is refused naming the item,
/// never short by it.
#[test]
fn a_count_with_an_item_placed_past_this_members_databases_is_refused() {
    let (urls, dataset, record) = held_in_one("annotated-past");
    let counted = zero_of(&urls, opener(&record)).counts().expect("counted");
    assert!(counted.contains_key(&dataset), "{counted:?}");
    let zero = zero_of(&urls, opener(&record));
    for d in 0..3 {
        zero.database(d).look_out_of_reach().expect("looked");
    }
    // Its rows are where this member does not reach: no database it asks
    // answers for the item.
    for (url, sql) in [
        (&*urls[1], "DELETE FROM lake_partition WHERE dataset = $1"),
        (
            &*record,
            "UPDATE ownership_assignment SET database = 3 WHERE item = $1",
        ),
    ] {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        assert_eq!(client.execute(sql, &[&dataset]).unwrap(), 1, "{sql}");
    }
    for (what, counted) in [
        ("counts", zero.counts().map(drop)),
        ("rows in force", zero.rows_in_force().map(drop)),
        ("quality", zero.quality_counts().map(drop)),
    ] {
        let refused = counted.expect_err(what).to_string();
        assert!(
            refused.contains(&dataset) && refused.contains("database 3"),
            "{what}: {refused}"
        );
    }
}

/// How many changes of `partition` `member` reads from its log's start.
fn logged(member: &Spread, partition: &str) -> Result<usize, String> {
    let page = member.read_changes(partition, 0, 1 << 20);
    page.map(|page| page.changes.len())
        .map_err(|failed| format!("{failed:?}"))
}

/// A dataset split in database 2, its halves moved to others, as before
/// such a move was refused: each move copied the dataset's closed row with
/// the rows of its own half alone. The dataset's log is read where it is
/// whole: in a database the record names for a half of it, or, where both
/// halves left, its owner's home. Never a half of it as if it were all.
#[test]
fn a_split_datasets_log_is_read_whole_where_its_halves_are_in_several_databases() {
    let (urls, _stores, dataset, record) = three_databases("annotated-log");
    let two = two_in(&urls[2], 2);
    two.adopt().unwrap();
    let (low, high) = halves_of("annotated-log");
    let rows = vec![
        trade(&dataset, "l", &low, 11),
        trade(&dataset, "h", &high, 12),
    ];
    two.record(&dataset, rows, 1_050).expect("written");
    two.split_partition(&dataset, "admin-1", "two halves", 1_100)
        .expect("split");
    for (d, half) in halves(&dataset).iter().enumerate() {
        two_in(&urls[d], d as u32)
            .copy_range_from(&two, half, 0, None)
            .expect("copied");
    }
    halves_recorded(&record, &dataset, [(0, 0), (2, 2)]);
    let one_left = zero_of(&urls, opener(&record));
    assert_eq!(logged(&one_left, &dataset), Ok(3), "a half still there");
    halves_recorded(&record, &dataset, [(0, 0), (1, 1)]);
    let both_left = zero_of(&urls, opener(&record));
    assert_eq!(logged(&both_left, &dataset), Ok(3), "read at home");
    let silent = silenced(&urls[2]);
    let refused = logged(&both_left, &dataset).expect_err("home is silent");
    assert!(refused.contains("database 2"), "{refused}");
    drop(silent);
}

/// Split in its database and not in the record yet: a half is read where
/// the record places the dataset.
#[test]
fn a_range_the_record_does_not_hold_as_split_yet_is_read_where_its_dataset_is() {
    let (urls, dataset, record) = held_in_one("annotated-owed");
    let two = two_in(&urls[1], 1);
    two.split_partition(&dataset, "admin-1", "two halves", 1_100)
        .expect("split");
    let (low, _) = halves_of("annotated-owed");
    two.record(&dataset, vec![trade(&dataset, "l", &low, 11)], 1_200)
        .expect("written in the half");
    let zero = zero_of(&urls, opener(&record));
    let silent = silenced(&urls[2]);
    let [lower, _] = halves(&dataset);
    assert_eq!(zero.lowest_kept(&lower).expect("read there"), Some(2));
    drop(silent);
}

/// The count of writer groups lowered past the group that holds a split
/// dataset's half, and that half raised by the group the count places it
/// in: its head is above the token the record holds, so nothing is copied
/// beside it, and the refusal says the way back. Copied once the record is
/// at the head.
#[test]
fn an_annotation_waits_where_a_half_is_raised_past_a_lowered_count() {
    let (urls, dataset, record) = held_in_one("annotated-lowered");
    split_in(&urls[1], &record, &dataset);
    let zero = zero_among(&urls, 2, opener(&record));
    zero.assess(&[assessed(&dataset, 7)]).expect("kept");
    assert_eq!(kept(&urls[1], &dataset), [7], "not raised yet");
    let [lower, _] = halves(&dataset);
    let raised: i64 = postgres::Client::connect(&urls[1], postgres::NoTls)
        .unwrap()
        .query_one(
            "UPDATE lake_partition SET epoch = epoch + 1 WHERE dataset = $1 RETURNING epoch",
            &[&lower],
        )
        .unwrap()
        .get(0);
    zero.assess(&[assessed(&dataset, 8)]).expect("kept");
    let refused = zero.reconcile().expect_err("above its token").to_string();
    assert!(refused.contains("is above the token"), "{refused}");
    assert!(refused.contains("writerGroups to 3 or more"), "{refused}");
    assert_eq!(kept(&urls[1], &dataset), [7], "beside no head it is not at");
    // As an upgrade's migrate seeds it.
    let half = assignment::Item {
        store: "lake".into(),
        item: lower,
    };
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assignment::seed(&mut client, &half, 2, 1, raised).unwrap();
    zero_among(&urls, 2, opener(&record))
        .reconcile()
        .expect("the record is at the head");
    assert_eq!(kept(&urls[1], &dataset), [7, 8]);
}

/// A store is not connected to a database that does not answer: its pool
/// keeps no session open for nothing, so it would be built all the same,
/// and the one session a store's connecting proves is what refuses it.
/// Nothing listens on port 1: the lake's store is refused once the pool's own
/// wait for a session is over, no sooner, by the pool's words and the
/// attempt's.
#[test]
fn a_store_is_not_connected_to_a_database_that_refuses() {
    let asked = std::time::Instant::now();
    let refused = meridian_lake::PostgresStore::connect("postgres://nobody@127.0.0.1:1/none", 8)
        .err()
        .expect("no session: no store");
    let waited = asked.elapsed().as_secs();
    assert!((25..=45).contains(&waited), "the pool's wait: {waited} s");
    let refused = refused.to_string();
    assert!(
        refused.contains("timed out waiting for connection"),
        "{refused}"
    );
    assert!(refused.contains("error connecting to server"), "{refused}");
}
