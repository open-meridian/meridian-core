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
pub(super) fn opener(record: &Scratch) -> Arc<meridian_bor::partition_moves::OpenRecord> {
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
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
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

/// A record for a book of `groups` writer groups over `databases`
/// databases: every group's seat seeded, and each of the book's eight
/// partitions held at its owner, in its owner's home database -- as the
/// book's heads place them before any move.
pub(super) fn book_record(tag: &str, groups: u32, databases: u32) -> Scratch {
    book_record_placing(tag, groups, databases, &[])
}

/// [`book_record`], each partition `placed` names held in the database
/// beside it, its owner's still: where its heads are when the database
/// count was raised and it is not moved home yet (M2 2.5; A11).
pub(super) fn book_record_placing(
    tag: &str,
    groups: u32,
    databases: u32,
    placed: &[(String, u32)],
) -> Scratch {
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
    meridian_changes::seat::pass_seed(&mut client, "bor").unwrap();
    for n in 0..8 {
        let partition = meridian_bor::store::partition_named(n);
        let owner = meridian_changes::groups::owner(&partition, groups);
        let home = placed
            .iter()
            .find(|(named, _)| *named == partition)
            .map_or_else(
                || meridian_changes::databases::of_group(owner, databases),
                |(_, database)| *database,
            );
        let item = Item {
            store: "bor".into(),
            item: partition,
        };
        assignment::seed(&mut client, &item, owner, home, 1).unwrap();
    }
    record
}

/// Writer group `group`'s seat of `groups` taken in `record` by its
/// member, `bor-<group>`: the seat as held at every ask. Taken once per
/// group: a second take is a new token, and the first holder's stale.
pub(super) fn seat_of(record: &Scratch, group: u32, groups: u32) -> Arc<Seated> {
    seat_taken(record, group, groups).0
}

/// [`seat_of`], with the takeover the take answered -- its token and the
/// group's items, each with its token and database (M2 4.1 step 1) --
/// for the member's stores to take over, as bor-bin's holding hands them.
pub(super) fn seat_taken(
    record: &Scratch,
    group: u32,
    groups: u32,
) -> (Arc<Seated>, meridian_changes::TookOver) {
    seat_taken_by(record, group, groups, &format!("bor-{group}"))
}

/// [`seat_taken`] by the member named `holder`.
pub(super) fn seat_taken_by(
    record: &Scratch,
    group: u32,
    groups: u32,
    holder: &str,
) -> (Arc<Seated>, meridian_changes::TookOver) {
    let holder = holder.to_string();
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: group,
        writer_groups: groups,
    };
    let taken =
        meridian_changes::seat::take_items(&*opener(record), &seat, &holder, "a test's member")
            .unwrap();
    let by = meridian_changes::TookOver {
        member: holder.clone(),
        token: Some(taken.token),
        items: taken.items,
        ..meridian_changes::TookOver::unnamed("a test's member took its seat through the record")
    };
    let held = assignment::Mover {
        holder,
        seat: taken.token,
    };
    (Arc::new(move || Some(held.clone())), by)
}

/// `member`'s row in the book's members, in its database 0, as bor-bin
/// says it: a writer of `group` of two, running `databases` and
/// `partitions`.
pub(super) fn said(
    zero: &PostgresStore,
    member: &str,
    group: u32,
    databases: u32,
    partitions: u32,
) {
    let revision = meridian_changes::members::revision("0.1.900", databases, 2, Some(partitions));
    zero.member_says(member, &revision, 1, 1, group, "writer")
        .expect("its row said");
}

/// Writer group `group`'s seat of `groups` in `record` as its holder holds
/// it at each ask, whoever took it last: none while it is free.
pub(super) fn held_now(record: &Scratch, group: u32, groups: u32) -> Arc<Seated> {
    let open = opener(record);
    let seat = meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: group,
        writer_groups: groups,
    };
    Arc::new(move || {
        let now = meridian_changes::seat::now(&mut open().ok()?, &seat).ok()?;
        Some(assignment::Mover {
            holder: now.holder?,
            seat: meridian_changes::token::Token {
                generation: now.generation,
                epoch: now.epoch,
            },
        })
    })
}

/// [`book_record`], every group's seat then taken by its member.
pub(super) fn taken_book_record(tag: &str, groups: u32, databases: u32) -> Scratch {
    let record = book_record(tag, groups, databases);
    for group in 0..groups {
        seat_of(&record, group, groups);
    }
    record
}

/// A member's book over `stores` at `groups`, each store placing and
/// looking its accounts up in its book's record -- made on the first ask
/// of `record`, every group's seat taken -- at its group's seat as held
/// (M2 4.5): every member of one book shares one record.
pub(super) fn recorded_book(
    record: &std::sync::OnceLock<Scratch>,
    stores: Vec<Arc<PostgresStore>>,
    groups: Groups,
) -> meridian_bor::spread::Spread {
    let record =
        record.get_or_init(|| taken_book_record("bor_inline", groups.count(), stores.len() as u32));
    through_record(
        &stores,
        record,
        &held_now(record, groups.mine(), groups.count()),
    );
    meridian_bor::spread::Spread::new(stores, groups)
}

/// Each of a member's `stores` placing and looking its accounts up in
/// `record` (M2 4.5), at the member's seat as `seated` answers it: what a
/// member that took its seat through the record holds.
pub(super) fn through_record(
    stores: &[Arc<PostgresStore>],
    record: &Scratch,
    seated: &Arc<Seated>,
) {
    let open = opener(record);
    for store in stores {
        store.places_through_record(Arc::clone(&open), Arc::clone(seated));
    }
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
    placing_through(record, open)
}

/// [`Placing`] over `record`, its sessions on it made by `open`.
fn placing_through(
    record: Scratch,
    open: Arc<meridian_bor::partition_moves::OpenRecord>,
) -> Placing {
    placing_as(record, open, Groups::new(0, 2).unwrap())
}

/// [`placing_through`], the member one of `groups`.
fn placing_as(
    record: Scratch,
    open: Arc<meridian_bor::partition_moves::OpenRecord>,
    groups: Groups,
) -> Placing {
    let urls: Vec<Scratch> = (0..2)
        .map(|_| {
            let (url, migrated) = isolated();
            migrated.make_partitions(8).unwrap();
            url
        })
        .collect();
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
    let seated = held_now(record, group, 3);
    for d in 0..member.count() {
        member
            .database(d)
            .places_through_record(Arc::clone(&open), Arc::clone(&seated));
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
                        closed_sequence: None,
                        item_epoch: None,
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

// ---- Rows part 5d: an account's move between writer groups, by the record

/// The partition `h`'s record holds `account` in.
pub(super) fn held_in(h: &TwoDatabases, account: &str) -> Option<String> {
    recorded(&h.record, account)
}

/// The causes of `h`'s record's change rows for `account`, oldest first.
fn account_causes(h: &TwoDatabases, account: &str) -> Vec<String> {
    postgres::Client::connect(&h.record, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT cause FROM ownership_change WHERE what = $1 ORDER BY sequence",
            &[&format!("account:{account}")],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}

/// Whether `account`'s journal in `h` holds its open in `partition`.
fn opened_in(h: &TwoDatabases, account: &str, partition: &str) -> bool {
    h.zero
        .1
        .journal(account)
        .unwrap()
        .iter()
        .any(|entry| meridian_bor::journal::opens(entry) && entry.partition == partition)
}

/// A move of `account` to `to`, asked of writer group `group`'s member
/// through its bus: answered within twenty seconds, or not.
pub(super) async fn moved_by_request(
    h: &TwoDatabases,
    group: u32,
    account: &str,
    to: &str,
) -> Result<(), String> {
    let (bus, _) = member_of(h, group);
    let request = meridian_domain::v1::MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to the other writer group".into(),
        idempotency_key: String::new(),
    };
    tokio::time::timeout(
        std::time::Duration::from_secs(20),
        send(
            &bus,
            meridian_bor::moves::MOVE_ACCOUNT,
            &request,
            Some(PERSON),
        ),
    )
    .await
    .map_err(|_| "not answered within 20 s".to_string())?
    .map(|_| ())
}

/// The control group's sweep over `h`'s databases, until `account` is
/// opened in `to`, within fifteen seconds: whether it was.
pub(super) fn swept_until_opened(h: &TwoDatabases, account: &str, to: &str) -> bool {
    let databases: Vec<Arc<PostgresStore>> = (0..h.urls.len() as u32)
        .map(|d| h.zero.1.database(d).clone())
        .collect();
    let end = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        meridian_bor::moves::finish_opens(
            &h.zero.0,
            h.zero.1.as_ref(),
            &databases,
            &meridian_changes::moves::Settings::default(),
            meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 1_000_000_000,
        );
        if opened_in(h, account, to) {
            return true;
        }
        if std::time::Instant::now() >= end {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

/// A move of `account` from `from` to `to`, asked of writer group
/// `group`'s member, its member stopped after the close and before the
/// switch: the record's row still names `from`.
pub(super) async fn stopped_after_its_close(
    h: &TwoDatabases,
    group: u32,
    account: &str,
    from: &str,
    to: &str,
) {
    let point = "book.account.closed";
    meridian_changes::moves::points::arm(
        point,
        account,
        Arc::new(|_| Err("its member stopped".to_string())),
    );
    let stopped = moved_by_request(h, group, account, to).await;
    meridian_changes::moves::points::disarm(point, account);
    assert!(stopped.is_err(), "stopped after its close");
    assert_eq!(
        blocking(|| held_in(h, account)).as_deref(),
        Some(from),
        "not switched before its member stopped"
    );
}

/// DL 2026-12-20, CONSENSUS rows part 5 item 4, Q2 (M2 4.2's last
/// paragraph; 4.5): an account moved from a partition of writer group 1's
/// to one of group 0's, asked of group 0's member, with every member
/// taking its seat through the record: the close is group 1's, the switch
/// is made by group 1's seat holder, and the open is group 0's once the
/// record names the target. Answered, the row names the target, switched
/// once, and the request is handed on twice: to group 1 for its close and
/// its switch, and back to group 0 for its open. Before, the target's
/// member saw the source as another group's and handed the move back to
/// it before reading the record, which named the target already: the move
/// went back and forth and never opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_accounts_move_between_writer_groups_by_request_is_switched_by_the_source_and_opened() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let account = accounts_in("ACC-Q2-REQ", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    HANDED_IN_ORDER.lock().unwrap().clear();
    let answered = moved_by_request(&h, 0, &account, &to).await;
    assert!(answered.is_ok(), "answered: {answered:?}");
    let way: Vec<u32> = HANDED_IN_ORDER
        .lock()
        .unwrap()
        .iter()
        .filter(|(topic, _, _)| topic == meridian_bor::moves::MOVE_ACCOUNT)
        .map(|(_, _, group)| *group)
        .collect();
    assert_eq!(
        way,
        [1, 0],
        "asked of the target's member: handed to the source's group, which closes and switches, \
         and back for its open"
    );
    assert!(blocking(|| opened_in(&h, &account, &to)), "opened in {to}");
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "the record's row names the target"
    );
    assert_eq!(
        blocking(|| account_causes(&h, &account)),
        ["first-placement", "AccountMoved"],
        "switched once"
    );
    blocking(move || drop(h));
}

/// The same by the sweep (M2 4.2, Crashes; DL 2026-12-20, Q2: "the switch
/// is always the source group's seat holder's, never the sweeper's"): the
/// move's member stopped after its close and before its switch; the
/// control group's sweep (group 0's) finishes it from the close: it hands
/// the switch to group 1, the source's, and the target opens once the
/// record names it there. Before, the sweep's open went back and forth
/// between the two groups and was never made.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_accounts_move_between_writer_groups_stopped_after_its_close_is_switched_by_the_source_and_opened_by_the_sweep(
) {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 1), partition_of(0, 1));
    let account = accounts_in("ACC-Q2-SWEEP", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 1, &account, &from, &to).await;
    assert!(
        blocking(|| swept_until_opened(&h, &account, &to)),
        "opened in {to} by the sweep"
    );
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "the record's row names the target"
    );
    assert_eq!(
        blocking(|| account_causes(&h, &account)),
        ["first-placement", "AccountMoved"],
        "switched once"
    );
    blocking(move || drop(h));
}

/// Rows part 5b's handover claimed the sweep of closes never opened
/// (`finish_opens`) opens a close whose switch was not made without
/// switching it. The ruling (DL 2026-12-20, item 4 Q2) has it reproduced
/// first: a move within writer group 1, its member stopped after its close
/// and before its switch, is finished by the sweep, and the record's row
/// names the target once the account opens there -- switched once, by the
/// source group's seat. It held before the fix: the claim does not
/// reproduce (the sweep re-asks the move, whose arm after a close switches
/// before it opens).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_sweep_never_opens_a_close_its_switch_was_not_made_for() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(1, 1));
    assert_ne!(from, to);
    let account = accounts_in("ACC-Q2-SAME", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 1, &account, &from, &to).await;
    assert!(
        blocking(|| swept_until_opened(&h, &account, &to)),
        "opened in {to} by the sweep"
    );
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "switched before it opened"
    );
    assert_eq!(
        blocking(|| account_causes(&h, &account)),
        ["first-placement", "AccountMoved"]
    );
    blocking(move || drop(h));
}

// ---- Rows part 5k: an account its partition's database holds no row of --

/// A partition of writer group 0's at two groups other than the one an
/// account starts in, and a new account its key places there.
fn a_later_group_zero() -> (String, String) {
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| {
            meridian_changes::groups::owner(p, 2) == 0 && p != meridian_bor::store::FIRST_PARTITION
        })
        .expect("group 0 owns a partition past the first");
    let account = account_for(&partition);
    (partition, account)
}

/// Another partition of writer group 0's than `to`: an account's move
/// within the group starts there.
fn group_zero_but(to: &str) -> String {
    (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 0 && p != to)
        .expect("group 0 owns two partitions")
}

/// An act on `account` through `book`'s member, decided where it is
/// reached (never committed): the partition its decision was asked in,
/// or the refusal.
fn decided_in(book: &Placing, account: &str, key: &str) -> Result<String, String> {
    let mut reached = None;
    let acted = Store::act(
        book.spread.as_ref(),
        account,
        "",
        key,
        key.as_bytes(),
        &mut |b, _| {
            reached = Some(b.partition.clone());
            Err(meridian_bor::store::StoreError::Invalid("decided".into()))
        },
    );
    match (reached, acted) {
        (Some(partition), _) => Ok(partition),
        (None, Err(refused)) => Err(format!("{refused:?}")),
        (None, Ok(_)) => Err("answered without a decision".into()),
    }
}

/// `account`, which the record holds in `to` by a cause other than its
/// first placement, while `to`'s database holds no row of it: a first
/// placement of it is refused to be asked again, naming it and `to`, and
/// places nothing; an act on it, by a member that found it there before,
/// is held, then refused the same way, and never decided.
fn held_for_its_open(book: &Placing, account: &str, to: &str) {
    match Store::place_first(book.spread.as_ref(), account, account) {
        Err(meridian_bor::store::StoreError::Held(words)) => assert!(
            words.contains(account) && words.contains(to),
            "named the account and its partition: {words}"
        ),
        other => panic!("held for its open, never placed: {other:?}"),
    }
    for url in &book.urls {
        assert_eq!(book_row(url, account), None, "nothing placed in the book");
    }
    book.spread.database(0).learn_placement(account, to);
    let began = std::time::Instant::now();
    match decided_in(book, account, "q1-held") {
        Err(refused) => assert!(
            refused.starts_with("Held(") && refused.contains(account) && refused.contains(to),
            "held, then refused naming the account and its partition: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition}, before its open"),
    }
    assert!(
        began.elapsed() >= meridian_changes::moves::hold() / 2,
        "held within the hold before it was refused"
    );
    for url in &book.urls {
        assert_eq!(book_row(url, account), None, "nothing placed in the book");
    }
}

/// DL 2026-12-20, rows part 5 item 4, Q1 (M2 4.5; 4.2 step 5): an
/// account whose move was switched in the record and not opened -- its
/// target's database holds no row of it -- is decided by the record's
/// change cause alone, with no other database's journal read: held for
/// the book's own open, then refused, naming the account and the target;
/// never placed there afresh. Before, a first placement of it made a new,
/// empty row in the target, and an act was taken for one in the partition
/// an account starts in.
#[test]
fn an_account_switched_in_the_record_and_not_opened_is_held_for_its_open_and_never_placed() {
    let book = placing("bor_q1_switched", false);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &from).unwrap();
    let holder = seat_of(&book.record, 0, 2)().expect("group 0's seat taken");
    lost_switch::switched(&mut client, &account, &from, &to, &holder);
    held_for_its_open(&book, &account, &to);
}

/// The same for a row seeded from a close whose open the journals do not
/// hold (M2 2.5; DL 2026-12-20, item 4: "a seeded row at an unopened
/// target holds"): its cause is the seed's, not a first placement's.
#[test]
fn an_account_seeded_at_a_target_not_opened_is_held_for_its_open_and_never_placed() {
    let book = placing("bor_q1_seeded", false);
    let (to, account) = a_later_group_zero();
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::seed(&mut client, &[(account.clone(), to.clone())]).unwrap();
    held_for_its_open(&book, &account, &to);
}

/// Q1's other half (M2 4.5): an account the record placed first in a
/// partition whose database holds no row of it -- its writer stopped
/// between the two rows -- is placed again there by its next act, which
/// a member that found it there before decides in that partition, no
/// other database asked. Before, no other database holding a row of it,
/// it was taken for one in the partition an account starts in.
#[test]
fn an_account_placed_first_in_the_record_alone_is_acted_on_where_the_record_holds_it() {
    let book = placing("bor_q1_first", false);
    let (to, account) = a_later_group_zero();
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &to).unwrap();
    book.spread.database(0).learn_placement(&account, &to);
    assert_eq!(
        decided_in(&book, &account, "q1-placed"),
        Ok(to.clone()),
        "decided where the record placed it"
    );
}

/// DL 2026-12-20, rows part 5 item 4 ("a silent record on a miss refuses
/// retryably, naming the control database, and never falls to Nowhere";
/// M2 section 5 rule 8, T12): with the record silent, an act on an
/// account its database holds no row of is refused, to be asked again,
/// naming the control database -- never decided, and never placed in the
/// partition an account starts in; and an account this member never found
/// is neither taken as placed nor read from another database's row. Before,
/// the record's silence was taken for no row: every other database was
/// asked, and holding none, the act was taken for one in the first
/// partition.
#[test]
fn a_miss_with_the_record_silent_is_refused_naming_the_control_database() {
    let book = placing("bor_silent_miss", true);
    let (to, account) = a_later_group_zero();
    book.spread.database(0).learn_placement(&account, &to);
    match decided_in(&book, &account, "silent-miss") {
        Err(refused) => assert!(
            refused.starts_with("Unavailable(") && refused.contains(CONTROL_SILENT),
            "refused, naming the control database: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition} with the record silent"),
    }
    for url in &book.urls {
        assert_eq!(book_row(url, &account), None, "nothing placed in the book");
    }
    let (_, unseen) = a_later_group_zero();
    postgres::Client::connect(&book.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
            &[&unseen, &to],
        )
        .unwrap();
    match Store::placement_needed(book.spread.as_ref(), &unseen) {
        Err(meridian_bor::store::StoreError::Unavailable(words)) => assert!(
            words.contains(CONTROL_SILENT),
            "refused, naming the control database: {words}"
        ),
        other => panic!("refused while the record is silent: {other:?}"),
    }
}

/// DL 2026-12-20, rows part 5 item 4, Q3 (M2 4.5: without an index, "a
/// member that has never seen the account must probe databases, which
/// rule 1 forbids"; section 9, T16): with the record wired, an account's
/// partition is the record's row, read on a miss, and no other database
/// is asked for one -- a stray row in another database names nothing,
/// and an account the record holds no row of is placed nowhere. The
/// no-record path keeps its probe, an interim of v32. Before, every database
/// was asked, the first first, wherever the database of the record's
/// partition held no row of the account.
#[test]
fn with_the_record_wired_no_other_database_is_asked_where_an_account_is() {
    let book = placing("bor_q3_no_probe", false);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &from).unwrap();
    let holder = seat_of(&book.record, 0, 2)().expect("group 0's seat taken");
    lost_switch::switched(&mut client, &account, &from, &to, &holder);
    let one = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 1)
        .expect("group 1 owns a partition");
    let stray = account_for(&one);
    let mut other = postgres::Client::connect(&book.urls[1], postgres::NoTls).unwrap();
    for held in [&account, &stray] {
        other
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[held, &one],
            )
            .unwrap();
    }
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &account).as_deref(),
        Some(to.as_str()),
        "the record's partition, not another database's row"
    );
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &stray),
        None,
        "the record holds no row of it: placed nowhere"
    );
}

/// DL 2026-12-20, rows part 5 item 4, Q4, and the CTO's red-first list's
/// fourth (M2 2.3: the owner map "is a cache: a stale one costs a refusal
/// and one more read, never a wrong write"; 4.5: "the record is read on a
/// member's cache miss only, never per act"): an act on another group's
/// partition, by a member whose view names the partition's owner, is
/// handed on by that view -- the partition's row is not read from the
/// record, and no head is asked. One session on the record is left: the
/// account's row, which Q1 reads where this database holds none of it.
/// Before, every such act also read its partition's owner from the record
/// (falling back to every database's head): two sessions.
#[test]
fn a_handed_on_act_with_a_warm_view_reads_no_owner_from_the_record_and_asks_no_head() {
    let record = record_of("bor_q4_warm", 2);
    let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted: Arc<meridian_bor::partition_moves::OpenRecord> = {
        let open = opener(&record);
        let opens = Arc::clone(&opens);
        Arc::new(move || {
            opens.fetch_add(1, Ordering::SeqCst);
            open()
        })
    };
    let book = placing_through(record, counted);
    let one = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 1)
        .expect("group 1 owns a partition");
    let account = account_for(&one);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &one).unwrap();
    // The view warm: the owners read at the member's start, what is out of
    // its reach looked for then too, and the account found once, on its miss.
    for d in 0..2 {
        book.spread.database(d).look_out_of_reach().unwrap();
    }
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &account).as_deref(),
        Some(one.as_str()),
        "found on its miss"
    );
    let heads = || {
        (0..2)
            .map(|d| book.spread.database(d).heads_asked())
            .sum::<u64>()
    };
    let (opened, asked) = (opens.load(Ordering::SeqCst), heads());
    match decided_in(&book, &account, "q4-warm") {
        Err(refused) => assert!(
            refused.starts_with("NotOwned") && refused.contains("group: 1"),
            "handed on to group 1: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition}, another group's partition"),
    }
    assert_eq!(
        opens.load(Ordering::SeqCst) - opened,
        1,
        "one session on the record, the account's row's (Q1): the partition's owner is the view's"
    );
    assert_eq!(heads() - asked, 0, "head_asks stays 0");
}

/// The review of rows PR 1, R1 F3 (DL 2026-12-20, rows part 5 item 4, Q3;
/// M2 4.5, "which wins, in normal running: the record's row"; section 5
/// rule 8; T9, T11): an account whose row in this member's database names
/// a partition another database is home to -- it left, and was not let go
/// here -- is the group's whose partition the record names, and no other
/// database's row is asked; with the record silent it is refused, to be
/// asked again, naming the control database. Before, the other database's
/// row was read and decided it -- here, naming a partition of this
/// database's, it refused the act "its databases' rows name no one
/// partition" -- and a silent record was passed over for that row.
#[test]
fn an_account_whose_row_names_another_databases_partition_is_the_records_and_no_other_database_is_asked(
) {
    let one = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 1)
        .expect("group 1 owns a partition");
    let left = |book: &Placing| {
        let account = account_for(&one);
        postgres::Client::connect(&book.urls[0], postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[&account, &one],
            )
            .unwrap();
        book.spread.database(0).groups().assign(&one, Some(1));
        book.spread.database(0).learn_placement(&account, &one);
        account
    };
    let book = placing("bor_f3_row", false);
    let account = left(&book);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &one).unwrap();
    // The other database's row names a partition of this one's: read, the
    // two rows name no one partition.
    postgres::Client::connect(&book.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
            &[&account, &group_zeros()],
        )
        .unwrap();
    match decided_in(&book, &account, "f3-row") {
        Err(refused) => assert!(
            refused.starts_with("NotOwned") && refused.contains("group: 1"),
            "handed on to the group the record names, no other database's row read: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition}, another group's partition"),
    }
    let silent = placing("bor_f3_silent", true);
    let account = left(&silent);
    match decided_in(&silent, &account, "f3-silent") {
        Err(refused) => assert!(
            refused.starts_with("Unavailable(") && refused.contains(CONTROL_SILENT),
            "refused, naming the control database: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition} with the record silent"),
    }
}

// ---- Rows PR 1, review R1 F1 and F2: the book's own keys, and silence

/// Sessions on `record`, each counted in `opens` as it is made.
fn counted_opener(
    record: &Scratch,
    opens: &Arc<std::sync::atomic::AtomicUsize>,
) -> Arc<meridian_bor::partition_moves::OpenRecord> {
    let open = opener(record);
    let opens = Arc::clone(opens);
    Arc::new(move || {
        opens.fetch_add(1, Ordering::SeqCst);
        open()
    })
}

/// Every session on the record refused, as a control database that does
/// not answer.
fn silent_opener() -> Arc<meridian_bor::partition_moves::OpenRecord> {
    Arc::new(|| -> Result<postgres::Client, String> { Err("connection refused".to_string()) })
}

/// Review rows PR 1 R1 F1 (M2 4.5: the record is read "on a member's cache
/// miss only, never per act ... off the act path"; 6.1 and T12: with the
/// control database silent, commits and reads go on): the book's own keys
/// -- the control partition's `~control` and the unplaced facts' `~unplaced`
/// -- are no account's and the record holds no row of them, so they are
/// read where they start and never looked up there. With the record silent
/// the control partition's book is read, and neither needs placing. Before,
/// every read of them looked the record up, found no row, kept nothing, and
/// was refused naming the control database while it was silent.
#[test]
fn the_books_own_keys_are_read_with_the_record_silent() {
    let book = placing_through(record_of("bor_keys_silent", 2), silent_opener());
    for key in [
        meridian_bor::store::CONTROL_ACCOUNT,
        meridian_bor::store::NO_ACCOUNT,
    ] {
        assert!(
            Store::book(book.spread.as_ref(), key).is_ok(),
            "{key}'s book read with the record silent: {:?}",
            Store::book(book.spread.as_ref(), key).err()
        );
        assert!(
            !Store::placement_needed(book.spread.as_ref(), key).unwrap(),
            "{key} is placed where it starts"
        );
        assert_eq!(
            Store::partition_of(book.spread.as_ref(), key).as_deref(),
            Some(meridian_bor::store::first_partition_of(key))
        );
    }
}

/// R1 F1, the counted half (M2 4.5, 2.1's pool budget, decision 41): reads,
/// routes and placements of the book's own keys open no session on the
/// record, however often they are made. Before, each opened one, found no
/// row, and kept nothing: two control-database sessions an order act.
#[test]
fn the_books_own_keys_open_no_session_on_the_record() {
    let record = record_of("bor_keys_counted", 2);
    let opens = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let open = counted_opener(&record, &opens);
    let book = placing_through(record, open);
    let key = meridian_bor::store::CONTROL_ACCOUNT;
    for _ in 0..2 {
        Store::book(book.spread.as_ref(), key).unwrap();
        Store::writes(book.spread.as_ref(), key);
        Store::writer_group_of(book.spread.as_ref(), key);
        Store::placement_needed(book.spread.as_ref(), key).unwrap();
    }
    assert_eq!(
        opens.load(Ordering::SeqCst),
        0,
        "no session on the record for the control partition's book"
    );
}

/// R1 F1's interleaving (M2 6.1, T12: "commits continue" while the control
/// database is silent): a member of writer group 1 of two reads the control
/// partition before an order's create, release or amend-up
/// (`kill_gate::read_control`). With the record silent it is read. Before,
/// the read looked the record up, was refused, and the kill gate failed
/// closed: every such act on groups 1 and up refused while the control
/// database was silent.
#[test]
fn a_group_one_members_read_of_the_control_partition_is_made_with_the_record_silent() {
    let book = placing_as(
        record_of("bor_keys_gate", 2),
        silent_opener(),
        Groups::new(1, 2).unwrap(),
    );
    match meridian_bor::kill_gate::read_control(book.spread.as_ref()) {
        meridian_bor::kill_gate::ControlRead::Read { .. } => {}
        other => panic!("the control partition read with the record silent: {other:?}"),
    }
}

/// Review rows PR 1 R1 F2 (M2 section 5 rule 8: a record that does not
/// answer is "never taken for no row"; DL 2026-12-20, rows part 5 item 4):
/// a booking's allocation to an account this member has not found yet,
/// with the record silent, is refused before the booking is decided,
/// naming the control database. Before, the silence was taken for "not
/// placed", and the booking's pending marker recorded the allocation in
/// partition "".
#[test]
fn a_bookings_allocation_with_the_record_silent_is_refused_never_placed_in_no_partition() {
    let book = placing("bor_clearing_silent", true);
    let account = account_for(&group_zeros());
    let answered = format!(
        "{:?}",
        meridian_bor::booking_service::clearing_partitions(book.spread.as_ref(), [account.clone()])
    );
    assert!(
        answered.starts_with("Err(") && answered.contains(CONTROL_SILENT),
        "refused, naming the control database: {answered}"
    );
}

/// Review rows PR 1 R4 F5 (M2 section 5 rule 8; T12): the other readers a
/// booking is decided on -- each allocation account's marks, and a block's
/// member orders, each read from its own account -- are refused while the
/// record is silent for an account this member has not found yet, naming
/// the control database, before the booking is decided. Before, each read's
/// failure was taken for "no mark" or "no member": a booking decided with
/// a mark or a member missing, refused finally ("the book holds no order"),
/// or its error account read as not marked.
#[test]
fn a_bookings_marks_and_members_with_the_record_silent_are_refused_never_read_as_none() {
    let book = placing("bor_marks_silent", true);
    let account = account_for(&group_zeros());
    let marks = format!(
        "{:?}",
        meridian_bor::booking_service::account_marks(book.spread.as_ref(), [account.clone()])
    );
    assert!(
        marks.starts_with("Err(") && marks.contains(CONTROL_SILENT),
        "marks refused, naming the control database: {marks}"
    );
    // A member order of the block, held in its account's partition in
    // database 0; this member has not found the account.
    let member = unique("ORD-member");
    postgres::Client::connect(&book.urls[0], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_order (account_id, order_id, partition, sequence, state, \
             instrument_id, side, sleeve, parent_order_id, record) \
             VALUES ($1, $2, $3, 1, 1, 'INS-AAPL', 1, 'core', '', '\\x'::bytea)",
            &[&account, &member, &group_zeros()],
        )
        .unwrap();
    let views = format!(
        "{:?}",
        meridian_bor::booking_service::member_views(book.spread.as_ref(), &[member])
    );
    assert!(
        views.starts_with("Err(") && views.contains(CONTROL_SILENT),
        "members refused, naming the control database: {views}"
    );
}

/// Review rows PR 1 R1 F4 (M2 4.2, between steps 2 and 4: the account has
/// no writer, and its writes are held up to `moves.holdSeconds`; 4.5; M5
/// 5.5): an account moved between two partitions of writer group 0's, the
/// target placed by the record in another of the group's databases, its
/// member stopped after the close and before the switch. A write asked of
/// the group then is held for the switch, and written once the move,
/// asked again, switches and opens it. Before, the group's own database
/// was taken for the target's home, so the write was routed between the
/// two databases and refused "switching" at once, never held.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_between_a_close_and_its_switch_into_another_of_the_groups_databases_is_held() {
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let h = blocking({
        let placed = [(to.clone(), 1)];
        move || databases_placing(2, None, &placed)
    });
    assert_eq!(
        h.zero.1.database(0).placed_in(&to),
        Some(1),
        "the target placed by the record in group 0's other database"
    );
    let account = accounts_in("ACC-F4-HELD", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let started = std::time::Instant::now();
    let write = {
        let (bus, account) = (h.zero.0.clone(), account.clone());
        tokio::spawn(async move {
            let written = write_within(
                &bus,
                &account,
                "between its close and its switch",
                std::time::Duration::from_secs(5),
            )
            .await;
            (written, started.elapsed())
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let switched = moved_by_request(&h, 0, &account, &to).await;
    assert!(switched.is_ok(), "switched and opened: {switched:?}");
    let (written, after) = write.await.unwrap();
    assert!(
        written.is_ok(),
        "held for the switch and written once it opened, not refused after {after:?}: {written:?}"
    );
    assert!(blocking(|| opened_in(&h, &account, &to)), "opened in {to}");
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "the record's row names the target"
    );
    blocking(move || drop(h));
}

/// Rows part 5 item 3 (M2 2.3, "the feed": the owner map every member
/// holds is the record's, listed then watched; section 9, bor `spread.rs`'s
/// view of the owners read on a timer): with the record wired, the
/// member's view of the writer groups, read on its timer, is the record's
/// feed -- a partition the record holds in another group than its heads
/// name is that group's in the view, and no head is asked. Before, the
/// view was read from every database's heads.
#[test]
fn with_the_record_wired_the_owners_read_on_the_timer_are_the_records() {
    let record =
        Scratch::ownership_record(&super::url(), &unique("bor_feed_view").replace('-', "_"));
    let mut client = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    for group in 0..2 {
        client
            .execute("SELECT ownership_seed_seat('bor', 2, $1, 1)", &[&group])
            .unwrap();
    }
    // One partition of group 0's by its heads held in group 1's by the
    // record; every other at its owner.
    let moved = group_zeros();
    for n in 0..8 {
        let partition = meridian_bor::store::partition_named(n);
        let owner = if partition == moved {
            1
        } else {
            meridian_changes::groups::owner(&partition, 2)
        };
        let item = Item {
            store: "bor".into(),
            item: partition,
        };
        assignment::seed(&mut client, &item, owner, owner, 1).unwrap();
    }
    let open = opener(&record);
    let book = placing_through(record, open);
    assert_eq!(
        Store::group_of_partition(book.spread.as_ref(), &moved),
        0,
        "its heads name group 0, read at the member's start"
    );
    let stores: Vec<Arc<PostgresStore>> = (0..2)
        .map(|d| Arc::clone(book.spread.database(d)))
        .collect();
    PostgresStore::read_owners_from(&stores).unwrap();
    assert_eq!(
        Store::group_of_partition(book.spread.as_ref(), &moved),
        1,
        "the record's group, read on the member's timer"
    );
    for n in 0..8 {
        let partition = meridian_bor::store::partition_named(n);
        if partition != moved {
            assert_eq!(
                Store::group_of_partition(book.spread.as_ref(), &partition),
                meridian_changes::groups::owner(&partition, 2),
                "{partition} at its owner"
            );
        }
    }
}

#[path = "placing/hand_on.rs"]
mod hand_on;
#[path = "placing/journal_read.rs"]
mod journal_read;
#[path = "placing/lost_switch.rs"]
mod lost_switch;
