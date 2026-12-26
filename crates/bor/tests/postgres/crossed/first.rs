//! An account opened while the book leaves one partition: the writer of
//! one partition asks the record nothing about an account, so what ends its
//! writing is its head's raise at the next take of its seat (M2 4.5; DL
//! 2026-12-25, "CTO batch 1225bb", Q1 (c) and its follow-up).

use super::*;

/// A book of two databases whose record holds P0 where one partition's book
/// has it before its rollout is complete: group 0's, in database 0.
fn still_leaving_one_partition() -> TwoDatabases {
    let h = two_databases();
    let mut client = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
    let moved = "UPDATE ownership_assignment SET writer_group = 0, database = 0
                  WHERE store = 'bor' AND item = 'P0'";
    assert_eq!(client.execute(moved, &[]).unwrap(), 1);
    h
}

/// Group 0's seat taken by a writer of one partition, which reads one
/// database and no record, on its own bus: the one a roll has not replaced
/// yet.
fn writer_of_one_partition(h: &TwoDatabases) -> Arc<Bus> {
    let store = PostgresStore::connect(&h.urls[0], 4).unwrap();
    let (_, mut by) = placing::seat_taken_by(&h.record, 0, 2, "bor-old");
    by.items
        .retain(|item| ["P0", "control"].contains(&item.item.as_str()));
    placing::said(&store, "bor-old", 0, 1, 1);
    let store = Arc::new(store);
    Store::take_over(store.as_ref(), &by).expect("its partition taken over");
    let bus = Arc::new(Bus::single(
        "bor-one-partition",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(bus.clone(), store, bus.clock());
    resolving_equities(&bus);
    bus
}

/// The partition each database's own row places `account` in.
fn rows_of(h: &TwoDatabases, account: &str) -> Vec<Option<String>> {
    blocking(|| {
        let row_in = |url: &Scratch| {
            let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
            let of = "SELECT partition FROM book_account WHERE account_id = $1";
            let row = client.query_opt(of, &[&account]).unwrap();
            row.map(|row| row.get(0))
        };
        h.urls.iter().map(row_in).collect()
    })
}

/// One whose key places it in a partition of group 1's.
fn of_group_one(tag: &str) -> String {
    let by_key = partition_of(1, 1);
    (0..)
        .map(|n| unique(&format!("ACC-{tag}-{n}")))
        .find(|a| meridian_bor::store::placement_of(a, 8) == by_key)
        .expect("one its key places there")
}

/// Its first act at the second database's member, then one at the writer of
/// one partition: written in one database. Before, that member placed it by
/// its key, the writer opened it in P0, and two databases journalled it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "the chart refuses the state it opens in; ended by PR 2's shape change (rows part 7)"]
async fn an_account_opened_while_the_writer_of_one_partition_writes_has_one_book() {
    let h = blocking(still_leaving_one_partition);
    let old = blocking(|| writer_of_one_partition(&h));
    let account = of_group_one("ONE-PARTITION");
    let there = first_act(&h.one, &account).await;
    let by_old = opened(&old, &account).await;
    let rows = rows_of(&h, &account);
    let placed = rows.iter().flatten().count();
    assert_eq!(placed, 1, "{rows:?}: {there:?}, {by_old:?}");
    blocking(move || drop((old, h)));
}

/// The ordinary state, no writer of one partition anywhere: a new account is
/// placed at either group's member, whichever database P0 is written in.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_account_is_placed_at_each_groups_member() {
    let h = blocking(two_databases);
    let owner = meridian_changes::groups::owner("P0", 2);
    let zero = first_act(&h.zero, &unique("ACC-AT-ZERO")).await;
    let one = first_act(&h.one, &unique("ACC-AT-ONE")).await;
    assert!(
        zero.is_ok() && one.is_ok(),
        "P0 is group {owner}'s: {zero:?}, {one:?}"
    );
    blocking(move || drop(h));
}

/// `account`'s first act at `member`, placed by the account's own ID as
/// its key where its writer finds it needs placing, as it was answered.
async fn first_act(
    member: &(Arc<Bus>, Arc<meridian_bor::spread::Spread>),
    account: &str,
) -> Result<(), String> {
    blocking(|| {
        let store: &dyn Store = member.1.as_ref();
        if store.placement_needed(account)? {
            store.place_first(account, account)?;
        }
        Ok(())
    })
    .map_err(|refused: meridian_bor::store::StoreError| refused.to_string())?;
    opened(&member.0, account).await
}

/// `account`'s opening balance through `bus`, as it was answered.
async fn opened(bus: &Bus, account: &str) -> Result<(), String> {
    let asked = opening(account, "INS-AAPL");
    let answered = send(bus, RECORD_OPENING_BALANCE, &asked, Some(PERSON)).await;
    answered.map(|_| ())
}
