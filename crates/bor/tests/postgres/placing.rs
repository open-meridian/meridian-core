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

/// DL 2026-12-20, 4e option B (M2 4.2's last paragraph, 4.5: "the
/// record's row decides"): an account's move switches its row in the
/// record after its close and before its open, by the source group's seat
/// holder: the row names the target after the move. A move aborted before
/// its close writes nothing to the record, and the row names the source.
/// Before, a move changed the book's rows alone and the record's row named
/// the account's first partition for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_accounts_move_switches_its_row_in_the_record_and_an_abort_leaves_it() {
    use meridian_bor::decide::Context;
    use meridian_bor::moves::move_account_with;
    use meridian_changes::moves::Settings;
    use meridian_domain::v1::MoveAccountRequest;
    let (url, migrated) = blocking(isolated);
    let (_broker, [(zero, zero_store), (_one, _one_store)], _mover) =
        blocking(|| two_members(&url));
    let record = blocking(|| record_of("bor_account_switch", 2));
    let open = opener(&record);
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    };
    let token =
        blocking(|| meridian_changes::seat::take(&*open, &seat, "bor-0", "a test's writer"))
            .unwrap();
    let holder = meridian_changes::assignment::Mover {
        holder: "bor-0".into(),
        seat: token,
    };
    zero_store.places_through_record(Arc::clone(&open), Arc::new(move || Some(holder.clone())));
    let zeros: Vec<String> = (0..8)
        .map(meridian_bor::store::partition_named)
        .filter(|p| meridian_changes::groups::owner(p, 2) == 0)
        .collect();
    let (from, target) = (zeros[0].clone(), zeros[1].clone());
    let account = account_for(&from);
    blocking(|| zero_store.place_first(&account, &account)).unwrap();
    open_balance(&zero, &account).await;
    let request = MoveAccountRequest {
        account_id: account.clone(),
        target_partition: target.clone(),
        reason: "the record's row decides".into(),
        idempotency_key: String::new(),
    };
    let context = |n: i64| Context {
        acting_for: PERSON.into(),
        received_at_ns: 1_000 + n,
        ..Default::default()
    };
    // Aborted for its digest, before its close: nothing in the record.
    let dir = std::env::temp_dir().join(unique("aswitch"));
    std::fs::create_dir_all(&dir).unwrap();
    let digest = dir.join("digest");
    std::fs::write(&digest, "").unwrap();
    let differs = Settings {
        switch: std::time::Duration::from_secs(1),
        digest_file: Some(digest),
        ..Default::default()
    };
    let changes = |record: &Scratch| -> i64 {
        postgres::Client::connect(record, postgres::NoTls)
            .unwrap()
            .query_one("SELECT last_sequence FROM ownership_change_head", &[])
            .unwrap()
            .get(0)
    };
    let before = blocking(|| changes(&record));
    blocking(|| move_account_with(&zero, zero_store.as_ref(), &context(1), &request, &differs))
        .expect_err("aborted for its digest");
    assert_eq!(
        blocking(|| recorded(&record, &account)).as_deref(),
        Some(from.as_str()),
        "the row names the source after an abort"
    );
    assert_eq!(blocking(|| changes(&record)), before, "nothing written");
    // Moved: the row names the target, switched once.
    let moved = blocking(|| {
        move_account_with(
            &zero,
            zero_store.as_ref(),
            &context(2),
            &request,
            &Settings {
                switch: std::time::Duration::from_secs(2),
                ..Default::default()
            },
        )
    })
    .unwrap();
    assert_eq!(moved.to_partition, target);
    assert_eq!(
        blocking(|| recorded(&record, &account)).as_deref(),
        Some(target.as_str()),
        "the row names the target after the switch"
    );
    let causes: Vec<String> = blocking(|| {
        postgres::Client::connect(&record, postgres::NoTls)
            .unwrap()
            .query(
                "SELECT cause FROM ownership_change WHERE what = $1 ORDER BY sequence",
                &[&format!("account:{account}")],
            )
            .unwrap()
            .into_iter()
            .map(|row| row.get(0))
            .collect()
    });
    assert_eq!(causes, vec!["first-placement", "AccountMoved"]);
    std::fs::remove_file(dir.join("digest")).unwrap();
    std::fs::remove_dir(&dir).unwrap();
    blocking(move || drop((zero, zero_store, _one, _one_store, migrated, record)));
}

/// An opening balance for `account`, recorded through `bus`.
async fn open_balance(bus: &Bus, account: &str) {
    super::open(bus, account, "INS-AAPL").await;
}

/// M2 4.5, 5a's crash window (DL 2026-12-20, 4e option B: "bor's first
/// placements written into the record"): a first placement whose record
/// row was made and whose book row was not -- its writer stopped between
/// the two -- is finished by the next write: the account is placed again,
/// the record answers its row, and the book's row is made in that
/// partition's database, never in the one its key names. Before the
/// record held first placements, the next write placed it by its key.
#[test]
fn a_first_placement_stopped_between_the_records_row_and_the_books_is_finished_by_the_next() {
    let book = placing("bor_place_crash", false);
    let partition = group_zeros();
    let account = account_for(&partition);
    // Its writer stopped after the record's row: no book row anywhere.
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    assert_eq!(
        meridian_changes::account::place(&mut client, &account, &partition).unwrap(),
        partition
    );
    for url in &book.urls {
        assert_eq!(book_row(url, &account), None);
    }
    // The next write finds it not placed, and places it where the record
    // holds it, by a key that names another partition.
    assert!(Store::placement_needed(book.spread.as_ref(), &account).unwrap());
    let other = (0..)
        .map(|n| format!("{account}-{n}"))
        .find(|key| meridian_bor::store::placement_of(key, 8) != partition)
        .unwrap();
    assert_eq!(
        Store::place_first(book.spread.as_ref(), &account, &other).unwrap(),
        partition
    );
    let home = book.spread.of(&partition) as usize;
    assert_eq!(
        book_row(&book.urls[home], &account).as_deref(),
        Some(partition.as_str()),
        "the book's row made where the record holds it"
    );
    assert_eq!(
        book_row(&book.urls[1 - home], &account),
        None,
        "nothing in the other database"
    );
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &account).as_deref(),
        Some(partition.as_str())
    );
}
