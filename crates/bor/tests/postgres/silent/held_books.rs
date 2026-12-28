//! A member cut off from the ownership record answers a held book, and
//! decides an act from one, only while that book's own partition was
//! confirmed within one lease duration (M2 section 5 rule 5; DL 2026-12-27,
//! "CONSENSUS 1227y.1"): a partition is let go by the mover's own
//! connection, which neither the seat's head nor a commit in another
//! partition shows.

use super::*;
use meridian_bor::booking_service::member_views;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_bor::spread::Spread;
use meridian_bor::writer::Writer;
use meridian_changes::held::{Bound, Seat};
use meridian_changes::moves::points;
use meridian_clock::ManualClock;

/// One lease duration, as the writer's bounds are given it.
const LEASE: i64 = 6 * SECOND;
const SECOND: i64 = 1_000_000_000;

/// Two groups' members whose sessions on the ownership record go through
/// `silence`, neither with its follower running.
fn record_through(silence: &Arc<Silence>) -> std::mem::ManuallyDrop<TwoDatabases> {
    let silence = Arc::clone(silence);
    std::mem::ManuallyDrop::new(blocking(move || {
        databases_reached(2, None, &[], &|d, url| match d {
            2 => silence.through(url),
            _ => url.to_string(),
        })
    }))
}

/// Group 1's writer over `book`, as bor-bin holds one: a bound a database,
/// each reading that database's own heads, on `clock`.
fn writer_over(book: &Arc<Spread>, clock: &Arc<ManualClock>) -> Writer {
    let bound = |d: u32| {
        let (held, head) = (Arc::clone(book.database(d)), Arc::clone(book.database(d)));
        Bound::new(
            clock.clone() as Arc<dyn meridian_clock::Clock>,
            Duration::from_nanos(LEASE as u64),
            move || Store::token(held.as_ref()),
            move |token| Store::head_shows(head.as_ref(), token).map_err(|f| f.to_string()),
        )
    };
    let seat = Arc::new(Seat::new(1, vec![bound(0), bound(1)]));
    let bus = Arc::new(Bus::single(
        "bor-held-books",
        Arc::new(MemoryBackend::new()),
        clock.clone() as Arc<dyn meridian_clock::Clock>,
    ));
    let writer = Writer::new(Arc::clone(book) as Arc<dyn Store>, bus);
    book.held_to(Arc::clone(&seat));
    writer.held_to(seat);
    writer
}

/// How many times the books of `accounts` are read from the store by a
/// writer, from here on.
fn store_reads(accounts: &[&String]) -> Arc<AtomicU64> {
    let reads = Arc::new(AtomicU64::new(0));
    for account in accounts {
        let reads = Arc::clone(&reads);
        points::arm(
            "book.held.read",
            account,
            Arc::new(move |_| {
                reads.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }),
        );
    }
    reads
}

/// A partition moved to group 0, which placed an order in it, with group
/// 1's member told nothing and the record silent to it. It commits in
/// another partition, which confirms its seat; one lease duration after it
/// read the moved partition's book, that book is not the one it holds.
#[test]
fn a_book_of_a_partition_moved_away_unheard_is_not_answered_past_a_lease_duration() {
    run(moved_unheard(true));
}

/// The same member told nothing of the move, the record answering its other
/// reads: what a block's booking is given of the moved partition's order is
/// the order as it was released and placed since, not as the member holds it.
#[test]
fn an_act_is_not_given_a_book_of_a_partition_moved_away_unheard() {
    run(moved_unheard(false));
}

async fn moved_unheard(silent: bool) -> Result<(), String> {
    let silence = Arc::new(Silence::before(&url()));
    let h = record_through(&silence);
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let (moving, busy) = (partition_of(1, 0), partition_of(1, 1));
    let mut accounts = Vec::new();
    for partition in [&moving, &busy] {
        accounts.extend(accounts_in("ACC-HB1", partition, 1, &h.one.0, h.one.1.as_ref()).await);
    }
    for (bus, _) in [&h.zero, &h.one] {
        resolving_the_call(bus);
    }
    let (moved, other) = (accounts[0].clone(), accounts[1].clone());
    write_within(&h.one.0, &moved, "before", SERVED_WITHIN).await?;
    let order = call_proposed(&h.one.0, &moved, SERVED_WITHIN).await?;
    let clock = Arc::new(ManualClock::at(1_757_462_400 * SECOND));
    let writer = blocking(|| writer_over(&h.one.1, &clock));
    let held = blocking(|| Store::book(&writer, &moved)).unwrap();
    let viewed = |writer: &Writer| {
        member_views(writer, std::slice::from_ref(&order.order_id)).map(|views| {
            views
                .get(&order.order_id)
                .map(|view| (view.state, view.idle))
        })
    };
    let before = blocking(|| viewed(&writer)).unwrap();
    assert!(before.is_some(), "its order is read");

    let ended = blocking(|| h.mover.run(&moving, 0, &Asked::default()));
    assert!(matches!(ended, Ok(Ended::Moved(_))), "{ended:?}");
    let released = call_let_go(&h.zero.0, &order, SERVED_WITHIN).await?;
    call_placed(&h.zero.0, &released, SERVED_WITHIN).await?;
    if silent {
        silence.falls();
    }

    clock.advance(4 * SECOND);
    blocking(|| seats::act_once(&writer, &other)).unwrap();
    clock.advance(2 * SECOND);
    if !silent {
        let after = blocking(|| viewed(&writer)).unwrap();
        assert_ne!(after, before, "an act was given the order as it was held");
        assert!(after.is_some(), "its order is read where it is now");
    }
    let answered = blocking(|| Store::book(&writer, &moved));
    if let Ok(book) = &answered {
        assert!(
            book.entries.len() > held.entries.len(),
            "the book held from before the move was answered"
        );
    }
    blocking(move || drop(writer));
    Ok(())
}

/// The control database silent and nothing moved: every held book goes on
/// answering from memory, none read from the store again, for one read of
/// each partition's head a lease duration, however many books it has and
/// however often they are asked for.
#[test]
fn held_books_answer_beside_a_silent_record_for_one_head_read_a_partition_a_lease_duration() {
    run(nothing_moved());
}

async fn nothing_moved() -> Result<(), String> {
    let silence = Arc::new(Silence::before(&url()));
    let h = record_through(&silence);
    let _swept = Swept::after(&h);
    let mut accounts = Vec::new();
    for (partition, count) in [(partition_of(1, 0), 2), (partition_of(1, 1), 1)] {
        let made = accounts_in("ACC-HB2", &partition, count, &h.one.0, h.one.1.as_ref()).await;
        accounts.extend(made);
    }
    let clock = Arc::new(ManualClock::at(1_757_462_400 * SECOND));
    let writer = blocking(|| writer_over(&h.one.1, &clock));
    let all: Vec<&String> = accounts.iter().collect();
    let read = |times: usize| {
        for _ in 0..times {
            for account in &accounts {
                blocking(|| Store::book(&writer, account)).unwrap();
            }
        }
    };
    read(1);
    read(1);
    assert_eq!(
        writer.partition_head_reads(),
        0,
        "the reads that held the books confirmed their partitions"
    );
    silence.falls();
    let from_store = store_reads(&all);
    for lease in 1..=3 {
        clock.advance(LEASE);
        read(5);
        assert_eq!(
            (
                writer.partition_head_reads(),
                from_store.load(Ordering::SeqCst)
            ),
            (2 * lease, 0),
            "lease duration {lease}: one read of each of the two partitions' heads"
        );
    }
    for account in &all {
        points::disarm("book.held.read", account);
    }
    blocking(move || drop(writer));
    Ok(())
}

/// A member committing in one partition alone keeps no other's books alive:
/// asked for both, as a page over several accounts asks, past the other's
/// bound its book is read from the store, and the first's is not.
#[test]
fn commits_in_one_partition_do_not_keep_anothers_books_answered_from_memory() {
    run(busy_in_one());
}

async fn busy_in_one() -> Result<(), String> {
    let silence = Arc::new(Silence::before(&url()));
    let h = record_through(&silence);
    let _swept = Swept::after(&h);
    let (busy, quiet) = (partition_of(1, 0), partition_of(1, 1));
    let mut accounts = Vec::new();
    for partition in [&busy, &quiet] {
        accounts.extend(accounts_in("ACC-HB3", partition, 1, &h.one.0, h.one.1.as_ref()).await);
    }
    let clock = Arc::new(ManualClock::at(1_757_462_400 * SECOND));
    let writer = blocking(|| writer_over(&h.one.1, &clock));
    let page = || {
        for account in &accounts {
            // The other's may be refused: its head is let go.
            let _ = blocking(|| Store::book(&writer, account));
        }
    };
    page();
    silence.falls();
    // Let go as a mover does, on a connection of its own.
    blocking(|| {
        postgres::Client::connect(&h.urls[1], postgres::NoTls)
            .unwrap()
            .execute(
                "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1",
                &[&quiet],
            )
            .unwrap()
    });
    clock.advance(4 * SECOND);
    blocking(|| seats::act_once(&writer, &accounts[0])).unwrap();
    clock.advance(2 * SECOND);
    let (first, second) = (store_reads(&[&accounts[0]]), store_reads(&[&accounts[1]]));
    let quiet_from_memory = {
        page();
        let answered = blocking(|| Store::book(&writer, &accounts[1]));
        answered.is_ok() && second.load(Ordering::SeqCst) == 0
    };
    let busy_reads = first.load(Ordering::SeqCst);
    for account in &accounts {
        points::disarm("book.held.read", account);
    }
    assert!(!quiet_from_memory, "a let-go partition's book was answered");
    assert_eq!(busy_reads, 0, "the busy partition's answered from memory");
    blocking(move || drop(writer));
    Ok(())
}

/// Over one database, which its store reads with no look at the head: the
/// first answer from memory after the store's read asks the partition's
/// head, once a lease duration, and a commit in it asks none. A head raised
/// above the token held lets that partition's books go.
#[test]
fn a_book_held_over_one_database_is_confirmed_by_its_own_partitions_head() {
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    let store = PostgresStore::connect(&url, 4).unwrap();
    let store = Arc::new(store.with_partitions(8));
    Store::adopt(store.as_ref()).unwrap();
    let clock = Arc::new(ManualClock::at(1_757_462_400 * SECOND));
    let (held, head) = (Arc::clone(&store), Arc::clone(&store));
    let seat = Seat::one(Bound::new(
        clock.clone() as Arc<dyn meridian_clock::Clock>,
        Duration::from_nanos(LEASE as u64),
        move || Store::token(held.as_ref()),
        move |token| Store::head_shows(head.as_ref(), token).map_err(|f| f.to_string()),
    ));
    let bus = Arc::new(Bus::single(
        "bor-held-books",
        Arc::new(MemoryBackend::new()),
        clock.clone() as Arc<dyn meridian_clock::Clock>,
    ));
    let writer = Writer::new(Arc::clone(&store) as Arc<dyn Store>, bus);
    writer.held_to(Arc::new(seat));
    let account = unique("ACC-HB4");
    Store::place_first(store.as_ref(), &account, &account).unwrap();
    seats::act_once(&writer, &account).unwrap();
    let from_store = store_reads(&[&account]);
    let read = |heads: u64, reads: u64, what: &str| {
        for _ in 0..3 {
            Store::book(&writer, &account).unwrap();
        }
        let store_reads = from_store.load(Ordering::SeqCst);
        assert_eq!(
            (writer.partition_head_reads(), store_reads),
            (heads, reads),
            "{what}"
        );
    };
    read(0, 0, "the act confirmed its partition");
    clock.advance(LEASE);
    read(1, 0, "its head, once, past a lease duration");
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE book_partition_head SET epoch = epoch + 1 WHERE partition = $1",
            &[&meridian_bor::store::placement_of(&account, 8)],
        )
        .unwrap();
    clock.advance(LEASE);
    read(2, 3, "its head raised: the store's, and no head read again");
    points::disarm("book.held.read", &account);
}
