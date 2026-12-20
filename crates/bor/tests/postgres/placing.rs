//! B1 rows part 5: an account's partition through the ownership record
//! (M2 4.5; DL 2026-12-20, 4e option B): a first placement is the record's
//! row, made before the book's own; a silent control database stops first
//! placements, naming it (T12); and an account's partition is the record's
//! row, read on a miss, never another database's (T9).

use super::*;
use meridian_changes::assignment::{self, Item, Seated};
use meridian_changes::groups::Groups;
use meridian_changes::seat::CONTROL_SILENT;

/// A book of two databases of eight partitions, group 0's member over
/// both, and a record holding every partition at its owner of two groups
/// in its owner's database: the databases, the member, and the record.
struct Placing {
    urls: Vec<Scratch>,
    spread: Arc<meridian_bor::spread::Spread>,
    record: Scratch,
}

/// Sessions on `record`, by its text.
fn opener(record: &Scratch) -> Arc<meridian_bor::partition_moves::OpenRecord> {
    let record = record.to_string();
    Arc::new(move || {
        postgres::Client::connect(&record, postgres::NoTls).map_err(|failed| failed.to_string())
    })
}

/// A member's seat as held at each ask: none is needed to place or look
/// up an account.
fn unseated() -> Arc<Seated> {
    Arc::new(|| None)
}

/// A record of `groups` seeded seats holding each of the book's eight
/// partitions at its owner, in its owner's database.
pub(super) fn record_of(tag: &str, groups: u32) -> Scratch {
    let record = Scratch::ownership_record(&super::url(), &unique(tag).replace('-', "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..groups as i32 {
        client
            .execute(
                "SELECT ownership_seed_seat('bor', $1, $2, 1)",
                &[&(groups as i32), &group],
            )
            .unwrap();
    }
    for n in 0..8 {
        let partition = meridian_bor::store::partition_named(n);
        let owner = meridian_changes::groups::owner(&partition, groups);
        let item = Item {
            store: "bor".into(),
            item: partition,
        };
        assignment::seed(&mut client, &item, owner, owner, 1).unwrap();
    }
    record
}

/// [`Placing`], its record reached where `silent` is false; where it is
/// true, every session on it refused, as a control database that does not
/// answer.
fn placing(tag: &str, silent: bool) -> Placing {
    let record = record_of(tag, 2);
    let open = if silent {
        Arc::new(|| -> Result<postgres::Client, String> { Err("connection refused".to_string()) })
            as Arc<meridian_bor::partition_moves::OpenRecord>
    } else {
        opener(&record)
    };
    let urls: Vec<Scratch> = (0..2)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(8).unwrap();
            url
        })
        .collect();
    let groups = Groups::new(0, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .map(|url| {
            let store = Arc::new(
                PostgresStore::connect(url, 2)
                    .unwrap()
                    .with_groups(groups)
                    .with_partitions(8),
            );
            store.pin_owners().unwrap();
            store.places_through_record(Arc::clone(&open), unseated());
            store
        })
        .collect();
    Store::adopt(stores[0].as_ref()).unwrap();
    Placing {
        urls,
        spread: Arc::new(meridian_bor::spread::Spread::new(stores, groups)),
        record,
    }
}

/// A partition group 0 owns at two groups.
fn group_zeros() -> String {
    (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|partition| meridian_changes::groups::owner(partition, 2) == 0)
        .expect("group 0 owns partitions")
}

/// A new account whose placement key places it in `partition` of eight.
fn account_for(partition: &str) -> String {
    loop {
        let account = unique("ACC-place");
        if meridian_bor::store::placement_of(&account, 8) == partition {
            break account;
        }
    }
}

/// The partition the record holds `account` in.
fn recorded(record: &Scratch, account: &str) -> Option<String> {
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    meridian_changes::account::now(&mut client, account).unwrap()
}

/// The book's own row of `account` at `url`: its partition.
fn book_row(url: &str, account: &str) -> Option<String> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query_opt(
            "SELECT partition FROM book_account WHERE account_id = $1",
            &[&account],
        )
        .unwrap()
        .map(|row| row.get(0))
}

/// M2 4.5 (4e option B, "bor's first placements written into the
/// record"): a first placement is the record's row and its record, made
/// before the book's row, in the partition the record answers; a second
/// first placement, by another key, answers the first's partition and
/// moves nothing. Before, the book placed an account in its own database
/// alone and the record never held it.
#[test]
fn a_first_placement_is_made_in_the_record_before_the_books_row() {
    let book = placing("bor_place_first", false);
    let partition = group_zeros();
    let account = account_for(&partition);
    assert_eq!(
        Store::place_first(book.spread.as_ref(), &account, &account).unwrap(),
        partition
    );
    assert_eq!(
        recorded(&book.record, &account).as_deref(),
        Some(partition.as_str()),
        "the record holds its first placement"
    );
    assert_eq!(
        book_row(&book.urls[0], &account).as_deref(),
        Some(partition.as_str())
    );
    let other = (0..)
        .map(|n| format!("{account}-{n}"))
        .find(|key| meridian_bor::store::placement_of(key, 8) != partition)
        .unwrap();
    assert_eq!(
        Store::place_first(book.spread.as_ref(), &account, &other).unwrap(),
        partition,
        "a second first placement answers the first's"
    );
    assert_eq!(
        recorded(&book.record, &account).as_deref(),
        Some(partition.as_str())
    );
    assert_eq!(
        book_row(&book.urls[1], &account),
        None,
        "nothing in the other database"
    );
}

/// T12 (M2 4.5: "A silent control database stops first placements"; 6.1):
/// with the record silent, a first placement is refused within its
/// deadline, naming the account and the control database, and nothing is
/// placed in the book. Before, the book placed it without the record.
#[test]
fn a_silent_control_database_stops_a_first_placement_naming_it() {
    let book = placing("bor_place_silent", true);
    let partition = group_zeros();
    let account = account_for(&partition);
    match Store::place_first(book.spread.as_ref(), &account, &account) {
        Err(meridian_bor::store::StoreError::Unavailable(words)) => assert!(
            words.contains(&format!("account {account} cannot be placed"))
                && words.contains(CONTROL_SILENT),
            "{words}"
        ),
        other => panic!("refused naming the account and the silence: {other:?}"),
    }
    for url in &book.urls {
        assert_eq!(book_row(url, &account), None, "nothing placed in the book");
    }
    assert_eq!(recorded(&book.record, &account), None);
}

/// [`super::moves::member_of_three`], each of its stores placing and looking its
/// accounts up in `record` (M2 4.5), the partitions `items` names taken at
/// `epoch` with the record's databases for them (A11): what a member that
/// took its seat through the record holds.
pub(super) fn member_of_three_on(
    group: u32,
    urls: &[Scratch],
    record: &Scratch,
    (items, epoch): (&[String], u64),
) -> Arc<meridian_bor::spread::Spread> {
    let member = super::moves::member_of_three(group, urls);
    let open = opener(record);
    for d in 0..member.count() {
        member
            .database(d)
            .places_through_record(Arc::clone(&open), unseated());
    }
    if !items.is_empty() {
        let token = meridian_changes::token::Token {
            generation: 1,
            epoch,
        };
        let by = meridian_changes::TookOver {
            token: Some(token),
            items: items
                .iter()
                .map(|item| meridian_changes::assignment::ItemToken {
                    item: item.clone(),
                    assigned: meridian_changes::assignment::Assigned {
                        writer_group: group,
                        database: Some(group),
                        moving_to: None,
                        token,
                    },
                })
                .collect(),
            ..meridian_changes::TookOver::unnamed("a test's take through the record")
        };
        Store::take_over(member.as_ref(), &by).expect("taken");
    }
    member
}

/// T9: as origin's 0e955363 asserts it (the second review of #149, F4's
/// second part), on the record (M2 4.5): with three databases, an act on an
/// account asked of a database holding no row of it goes to the partition
/// the record's row names, whatever a database it plays no part in
/// answers: the first answers nothing, and the act is still handed to its
/// home's group within its bound, never decided and never refused for that
/// database. Before, every other database was asked for its row, the first
/// first, and the silent one held the act past its bound.
#[test]
fn a_database_an_account_plays_no_part_in_refuses_none_of_its_writes() {
    let urls = super::moves::three_databases();
    let record = record_of("bor_t9_no_part", 3);
    let member = member_of_three_on(2, &urls, &record, (&[], 0));
    let home = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| member.group_of_partition(p) == 1)
        .expect("a partition of group 1's");
    let account = unique("ACC-NO-PART");
    postgres::Client::connect(&urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
            &[&account, &home],
        )
        .unwrap();
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    assert_eq!(
        meridian_changes::account::place(&mut client, &account, &home).unwrap(),
        home
    );
    let silent = super::moves::silenced(&urls[0]);
    let store = member.database(2).clone();
    store.learn_placement(&account, &home);
    let (said, heard) = std::sync::mpsc::channel();
    {
        let (store, account) = (store.clone(), account.clone());
        std::thread::spawn(move || {
            let mut reached = false;
            let acted = store.act(&account, "", "apart", b"apart", &mut |_, _| {
                reached = true;
                Err(meridian_bor::store::StoreError::Invalid("decided".into()))
            });
            let handed = match &acted {
                Err(meridian_bor::store::StoreError::NotOwned { group, .. }) => Some(*group),
                _ => None,
            };
            let words = acted.err().map(|e| e.to_string()).unwrap_or_default();
            let _ = said.send((reached, handed, words));
        });
    }
    let answered = heard.recv_timeout(std::time::Duration::from_secs(8));
    drop(silent.0);
    silent.1.join().expect("the lock let go");
    let (reached, handed, refused) = answered.expect("answered within its bound");
    assert!(
        !reached && handed == Some(1),
        "handed to its home's group, never refused for another database: {refused}"
    );
}

// ---- Rows part 4c-v -------------------------------------------------------
