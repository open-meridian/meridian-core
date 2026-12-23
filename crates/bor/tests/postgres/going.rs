//! A going writer after the book's count of writer groups is lowered. With
//! several databases it is a known gap until the record refuses a lowering
//! while a going group holds a partition (M2 4.3 step 8); with one, the new
//! owner's take fences it.

use super::*;
use meridian_bor::spread::Spread;
use meridian_changes::groups::Groups;

/// The one writer group of a book lowered to one over `urls`, its seat
/// taken through `record`: its bus and its member.
pub(super) fn the_one_left(urls: &[Scratch], record: &Scratch) -> (Arc<Bus>, Arc<Spread>) {
    let groups = Groups::new(0, 1).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 6)
                .unwrap()
                .with_groups(groups)
                .with_partitions(8);
            store.pin_owners().unwrap();
            Arc::new(store)
        })
        .collect();
    // As the upgrade's migrate leaves the record: its seat at the new count.
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .execute("SELECT ownership_seed_seat('bor', 1, 0, 1)", &[])
        .unwrap();
    let mut client = postgres::Client::connect(record, postgres::NoTls).unwrap();
    for (d, store) in stores.iter().enumerate() {
        for head in store.seed_heads(1, d as u32, urls.len() as u32).unwrap() {
            meridian_changes::assignment::seed_head(&mut client, "bor", d as u32, &head).unwrap();
        }
    }
    let (seated, by) = placing::seat_taken(record, 0, 1);
    placing::through_record(&stores, record, &seated);
    let spread = Arc::new(Spread::new(stores, groups));
    Store::take_over(spread.as_ref(), &by).expect("the one group left takes its seat");
    let bus = Arc::new(Bus::single(
        "bor-going-test",
        Arc::new(MemoryBackend::new()) as Arc<dyn meridian_bus::Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(bus.clone(), spread.clone(), bus.clock());
    resolving_equities(&bus);
    (bus, spread)
}

/// The book's two writer groups lowered to one over `databases` databases:
/// the writer of group 1, kept alive, writes a partition of its own before
/// and after the group left does. Each write of the new owner's is taken,
/// and none of the going writer's once the new owner has written.
async fn going(databases_of: usize) {
    let h = blocking(|| databases(databases_of, None));
    let partition = partition_of(1, 1);
    let account = accounts_in("ACC-going", &partition, 1, &h.one.0, h.one.1.as_ref()).await;
    write_once(&h.one.0, &account[0], 0).await.unwrap();
    let (left, spread) = blocking(|| the_one_left(&h.urls, &h.record));
    let owns = write_once(&left, &account[0], 1).await;
    let late = write_once(&h.one.0, &account[0], 2).await;
    let goes_on = write_once(&left, &account[0], 3).await;
    let heads: Vec<_> = blocking(|| heads_of(&h.urls, &partition))
        .into_iter()
        .map(|tip| (tip.head, tip.epoch))
        .collect();
    blocking(move || drop((h, left, spread)));
    assert!(
        owns.is_ok() && late.is_err() && goes_on.is_ok(),
        "the new owner's {owns:?} and {goes_on:?}, the going writer's {late:?} between them; \
         {partition}'s head and epoch in each database {heads:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_going_writer_of_a_one_database_book_commits_nothing_after_the_new_owner() {
    going(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "a known gap until rows part 6: with several databases a partition's new owner is refused while a going writer goes on"]
async fn a_partitions_new_owner_of_another_database_writes_it_in_place_of_a_going_writer() {
    going(2).await;
}
