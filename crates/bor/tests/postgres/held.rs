//! v32 B1 rows part 4e: an account's held book and its keys across a move.
//! T8 (M2 3.3, the held-state check on every commit, both directions; A4):
//! a book a member holds after its account moved away and back, one entry
//! behind its head and one ahead of it. M2 4.2 step 3: a move carries
//! decision 16's keys, so a command sent again after the move finds its
//! key where the account is now.

use super::*;
use meridian_bor::writer::Writer;
use meridian_changes::groups::Groups;

// Over several databases, in bound.rs:
// a_book_read_from_another_database_is_held_to_that_databases_bound and
// a_book_act_admitted_at_its_own_database_confirms_it.

/// One database: a member whose books are held -- its writer over the
/// store -- served on its own bus; where `groups` is given, over those of
/// the database's eight partitions, its commands handed to their group's
/// member through `broker`.
fn held_member(
    url: &Scratch,
    groups: Option<Groups>,
    broker: &Arc<GroupsBroker>,
) -> (Arc<Bus>, Arc<PostgresStore>, Arc<Writer>) {
    let store = PostgresStore::connect(url, 4).unwrap();
    let store = match groups {
        Some(groups) => {
            let store = store.with_groups(groups).with_partitions(8);
            store.pin_owners().unwrap();
            store
        }
        None => store,
    };
    let store = Arc::new(store);
    let bus = match groups {
        Some(groups) => asker::member_bus("bor-held-test", broker, groups.mine()),
        None => Arc::new(Bus::single(
            "bor-held-test",
            Arc::clone(broker) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        )),
    };
    let writer = Arc::new(Writer::new(
        Arc::clone(&store) as Arc<dyn Store>,
        Arc::clone(&bus),
    ));
    serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
    resolving_equities(&bus);
    (bus, store, writer)
}

fn broker() -> Arc<GroupsBroker> {
    Arc::new(GroupsBroker {
        inner: MemoryBackend::new(),
        groups: Default::default(),
        handed: AtomicU64::new(0),
    })
}

/// A database of eight partitions, two writer groups apart.
fn eight_partitions() -> Scratch {
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    apart(&url);
    url
}

/// `account`'s entries in the database at `url`, in order: each one's ID,
/// partition, last sequence and digest.
fn entries_of(url: &str, account: &str) -> Vec<(String, String, i64, Vec<u8>)> {
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    admin
        .query(
            "SELECT entry_id, partition, last_sequence, digest FROM book_entry
              WHERE account_id = $1 ORDER BY partition, first_sequence",
            &[&account],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect()
}

/// The database at `url` loses its tail of `account`'s partition after
/// its `kept`-th entry: what came after gone, its head back at that one,
/// as a store database restored to an earlier point has it.
fn lose_tail(url: &str, account: &str, kept: usize) -> Vec<String> {
    let entries = entries_of(url, account);
    let (_, partition, sequence, digest) = entries[kept - 1].clone();
    let lost: Vec<String> = entries[kept..].iter().map(|e| e.0.clone()).collect();
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    admin
        .batch_execute("SET session_replication_role = replica")
        .unwrap();
    admin
        .execute(
            "DELETE FROM book_entry WHERE partition = $1 AND first_sequence > $2",
            &[&partition, &sequence],
        )
        .unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET sequence = $2, last_digest = $3 WHERE partition = $1",
            &[&partition, &sequence, &digest],
        )
        .unwrap();
    lost
}

fn ids(book: &meridian_bor::book::Book) -> Vec<String> {
    book.entries.iter().map(|e| e.entry_id.clone()).collect()
}

/// T8, one entry ahead: a member holds an account's book two entries past
/// what its database now holds (a store database that lost a tail). Its
/// next commit decides from the database under the head's lock, and the
/// book it holds after is the database's history: never the lost entries,
/// never folded forward over them (M2 3.3: "head behind the fold: the
/// held book is dropped and read again").
#[tokio::test(flavor = "multi_thread")]
async fn a_held_book_ahead_of_its_head_is_dropped_at_the_next_commit() {
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let account = unique("ACC-HELD-AHEAD");
    open(&bus, &account, "INS-AAPL").await;
    for n in 1..=3 {
        write_once(&bus, &account, n).await.unwrap();
    }
    let held = blocking(|| writer.book(&account)).unwrap();
    let lost = blocking(|| lose_tail(&url, &account, 2));
    assert!(
        lost.iter().all(|id| ids(&held).contains(id)),
        "held through the entries the database lost: {lost:?}"
    );
    write_once(&bus, &account, 4).await.unwrap();
    let written: Vec<String> = blocking(|| entries_of(&url, &account))
        .into_iter()
        .map(|e| e.0)
        .collect();
    let book = blocking(|| writer.book(&account)).unwrap();
    assert!(
        lost.iter().all(|id| !ids(&book).contains(id)),
        "the lost entries are no longer held: {:?}",
        ids(&book)
    );
    assert_eq!(
        ids(&book).last(),
        written.last(),
        "held at the database's head after the commit"
    );
    blocking(move || drop((bus, store, writer, first, url)));
}

/// T8, one entry behind: another writer commits an entry of the account
/// the member holds, under the same token (a store database written past
/// the member's fold). The member's next commit folds it in: the book it
/// holds after has the entry it missed, and its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_book_behind_its_head_holds_the_entry_it_missed_after_the_next_commit() {
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let account = unique("ACC-HELD-BEHIND");
    open(&bus, &account, "INS-AAPL").await;
    write_once(&bus, &account, 1).await.unwrap();
    let held = blocking(|| writer.book(&account)).unwrap();
    // Past the member's fold, by a store over the same database.
    let (other, other_store) =
        blocking(|| wired_with(Arc::new(PostgresStore::connect(&url, 2).unwrap())));
    write_once(&other, &account, 2).await.unwrap();
    let missed = blocking(|| entries_of(&url, &account))
        .last()
        .map(|e| e.0.clone())
        .unwrap();
    assert!(!ids(&held).contains(&missed), "behind the head");
    write_once(&bus, &account, 3).await.unwrap();
    let book = blocking(|| writer.book(&account)).unwrap();
    let written: Vec<String> = blocking(|| entries_of(&url, &account))
        .into_iter()
        .map(|e| e.0)
        .collect();
    assert!(ids(&book).contains(&missed), "{:?}", ids(&book));
    assert_eq!(ids(&book).last(), written.last());
    blocking(move || drop((bus, store, writer, other, other_store, first, url)));
}

/// T8, after a move away: a member holds an account's book, the account
/// moves to the other writer group's partition and is written there, then
/// moves back. The book the member holds once it is back has what was
/// written while it was away.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_book_after_its_account_moved_away_and_back_holds_what_was_written_away() {
    let url = blocking(eight_partitions);
    let broker = broker();
    let (zero_bus, zero_store, zero) =
        blocking(|| held_member(&url, Some(Groups::new(0, 2).unwrap()), &broker));
    let (one_bus, one_store, one) =
        blocking(|| held_member(&url, Some(Groups::new(1, 2).unwrap()), &broker));
    let (home, away) = (partition_of(0, 0), partition_of(1, 0));
    let account = accounts_in("ACC-HELD-AWAY", &home, 1, &zero_bus, zero_store.as_ref())
        .await
        .remove(0);
    write_once(&zero_bus, &account, 1).await.unwrap();
    let held = blocking(|| zero.book(&account)).unwrap();
    let moving = |to: &str, why: &str| MoveAccountRequest {
        account_id: account.clone(),
        target_partition: to.to_string(),
        reason: why.into(),
        idempotency_key: String::new(),
    };
    send(
        &zero_bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &moving(&away, "away"),
        Some(PERSON),
    )
    .await
    .expect("moved away");
    write_once(&one_bus, &account, 2).await.unwrap();
    let away_entry = blocking(|| entries_of(&url, &account))
        .into_iter()
        .filter(|e| e.1 == away)
        .map(|e| e.0)
        .collect::<Vec<_>>();
    send(
        &one_bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &moving(&home, "back"),
        Some(PERSON),
    )
    .await
    .expect("moved back");
    let book = blocking(|| zero.book(&account)).unwrap();
    assert!(
        away_entry.iter().all(|id| ids(&book).contains(id)),
        "what was written away is held once it is back: {:?} of {:?}",
        away_entry,
        ids(&book)
    );
    assert!(ids(&book).len() > ids(&held).len());
    blocking(move || drop((zero_bus, zero_store, zero, one_bus, one_store, one, url)));
}

/// M2 4.2 step 3 (decision 16's keys): a command written in its account's
/// partition and sent again, under its idempotency key, after the account
/// moved to another database, is answered as it was the first time, and
/// nothing is written again: its key went with the account.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_command_sent_again_after_its_account_moved_between_databases_finds_its_key_there() {
    let h = blocking(two_databases);
    let (home, away) = (partition_of(0, 2), partition_of(1, 2));
    let (zero_bus, zero_spread) = member_of(&h, 0);
    let (one_bus, one_spread) = member_of(&h, 1);
    let database = |partition: &str| {
        meridian_changes::databases::of_group(meridian_changes::groups::owner(partition, 2), 2)
    };
    assert_ne!(database(&home), database(&away), "between databases");
    let account = accounts_in("ACC-KEY-MOVED", &home, 1, &zero_bus, zero_spread.as_ref())
        .await
        .remove(0);
    let request = SetAccountAttributeRequest {
        account_id: account.clone(),
        attribute: Some(set_account_attribute_request::Attribute::WaitsForCompliance(true)),
        reason: "kept by its key".into(),
        idempotency_key: unique("KEY"),
    };
    let first = send(&zero_bus, SET_ACCOUNT_ATTRIBUTE, &request, Some(PERSON))
        .await
        .unwrap();
    let there = MoveAccountRequest {
        account_id: account.clone(),
        target_partition: away.clone(),
        reason: "there".into(),
        idempotency_key: String::new(),
    };
    send(
        &zero_bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &there,
        Some(PERSON),
    )
    .await
    .expect("moved there and opened");
    let before = blocking(|| zero_spread.journal(&account)).unwrap();
    assert_eq!(
        before.last().map(|e| e.partition.as_str()),
        Some(away.as_str())
    );
    let again = send(&one_bus, SET_ACCOUNT_ATTRIBUTE, &request, Some(PERSON))
        .await
        .expect("answered again");
    assert_eq!(again, first, "answered with what it was answered first");
    let after = blocking(|| zero_spread.journal(&account)).unwrap();
    assert_eq!(after.len(), before.len(), "nothing written again");
    blocking(move || drop((zero_bus, zero_spread, one_bus, one_spread, h)));
}

/// An account's lifecycle events are answered from the book held, marked as
/// far as that book goes: an event committed and not yet taken into it is
/// past the mark, and given at the next ask. Before, the mark was the
/// partition's head, and the event was in neither answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_not_yet_in_the_held_book_is_past_the_mark_it_answers_at() {
    use super::crossed::events::booked;
    use meridian_domain::v1::{ListLifecycleEventsReply, ListLifecycleEventsRequest};
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    // Its commits are not taken into the book the member holds: what a read
    // meets between a commit and its being taken.
    let beside = blocking(|| held_member(&url, None, &self::broker()));
    let account = unique("ACC-HELD-MARK");
    open(&bus, &account, "INS-AAPL").await;
    let listed = |since| {
        let (bus, account) = (Arc::clone(&bus), account.clone());
        async move {
            let asked = ListLifecycleEventsRequest {
                account_id: account,
                since,
                ..Default::default()
            };
            let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
            let reply = send(&bus, kind, &asked, Some(PERSON))
                .await
                .expect("listed");
            let reply = ListLifecycleEventsReply::decode(&reply[..]).unwrap();
            let named = reply
                .events
                .into_iter()
                .map(|event| event.external_event_id);
            (named.collect::<Vec<_>>(), reply.watermark)
        }
    };
    booked(&bus, &account, "C-1").await;
    booked(&beside.0, &account, "C-2").await;
    let (given, mark) = listed(None).await;
    assert_eq!(given, ["C-1"], "from the book held");
    booked(&bus, &account, "C-3").await;
    let (given, mark) = listed(mark).await;
    assert_eq!(given, ["C-2", "C-3"]);
    assert_eq!(listed(mark).await.0, [""; 0], "given once");
    blocking(move || drop((bus, store, writer, beside, first, url)));
}

/// The same of a listing of every account: marked by the heads read first,
/// it is answered from the record, so an event a held book has not taken is
/// given at once. Before, it was answered from the books held and marked at
/// the heads past them, and the event was in no answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_not_yet_in_a_held_book_is_in_the_listing_of_every_account() {
    use super::crossed::events::booked;
    use meridian_domain::v1::{ListLifecycleEventsReply, ListLifecycleEventsRequest};
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let beside = blocking(|| held_member(&url, None, &self::broker()));
    let account = unique("ACC-HELD-EVERY");
    open(&bus, &account, "INS-AAPL").await;
    let listed = |since| {
        let bus = Arc::clone(&bus);
        async move {
            let asked = ListLifecycleEventsRequest {
                since,
                ..Default::default()
            };
            let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
            let reply = send(&bus, kind, &asked, Some(PERSON))
                .await
                .expect("listed");
            let reply = ListLifecycleEventsReply::decode(&reply[..]).unwrap();
            let events = reply.events.into_iter();
            let named: Vec<String> = events.map(|event| event.external_event_id).collect();
            (named, reply.watermark)
        }
    };
    booked(&bus, &account, "E-1").await;
    booked(&beside.0, &account, "E-2").await;
    let held = blocking(|| writer.book(&account)).unwrap();
    assert_eq!(held.lifecycle_events.len(), 1, "E-2 is not taken");
    let (mut given, mark) = listed(None).await;
    let (since, _) = listed(mark).await;
    given.extend(since);
    assert_eq!(given, ["E-1", "E-2"], "each in one of the two answers");
    blocking(move || drop((bus, store, writer, beside, first, url)));
}

/// A reader's book of an account read before it was placed is empty and says
/// the first partition, wherever the account is placed after. A reset of the
/// partition it was placed in, whose first pages the reader never applied,
/// drops that book too: its event is listed. Dropping that partition's books
/// alone, the empty book was answered from until it was evicted.
#[tokio::test(flavor = "multi_thread")]
async fn a_readers_reset_of_a_partition_drops_a_book_read_before_its_account_was_placed() {
    use super::crossed::events::booked;
    use meridian_bor::reader::ReaderStore;
    use meridian_domain::v1::{ListLifecycleEventsReply, ListLifecycleEventsRequest};
    let url = blocking(eight_partitions);
    let broker = broker();
    let (bus, store, writer) =
        blocking(|| held_member(&url, Some(Groups::new(0, 2).unwrap()), &broker));
    let mark = Arc::new(meridian_bor::store::Mark::new);
    let reader = ReaderStore::new(Arc::clone(&store) as Arc<dyn Store>, None, 1 << 20, mark);
    let reader = Arc::new(reader);
    let reads = Arc::new(Bus::single(
        "bor-reader-test",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    serve(
        reads.clone(),
        reader.clone() as Arc<dyn Store>,
        reads.clock(),
    );
    let partition = partition_of(0, 0);
    let account = (0..)
        .map(|n| unique(&format!("ACC-READ-FIRST-{n}")))
        .find(|account| meridian_bor::store::placement_of(account, 8) == partition)
        .unwrap();
    let listed = || async {
        let asked = ListLifecycleEventsRequest {
            account_id: account.clone(),
            ..Default::default()
        };
        let kind = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
        let reply = send(&reads, kind, &asked, Some(PERSON)).await;
        let reply = ListLifecycleEventsReply::decode(&reply.expect("listed")[..]).unwrap();
        let events = reply.events.into_iter();
        events
            .map(|event| event.external_event_id)
            .collect::<Vec<_>>()
    };
    assert_eq!(listed().await, [""; 0]);
    let book = blocking(|| reader.book(&account)).unwrap();
    assert_eq!((book.partition.as_str(), reader.held().0), ("P0", 1));

    blocking(|| store.place_first(&account, &account)).unwrap();
    open(&bus, &account, "INS-AAPL").await;
    booked(&bus, &account, "C-FIRST").await;
    let placed = blocking(|| store.partition_now(&account)).unwrap();
    assert_eq!(placed, Some(partition.clone()));
    // What a book reader's reset of `partition` does (bor-bin's `reset`).
    reader.forget_all();
    assert_eq!(listed().await, ["C-FIRST"]);
    blocking(move || drop((bus, store, writer, reads, reader, url)));
}

/// A read that names a sequence is never answered from before it: the
/// change is told at its commit, and the book held had not taken it.
/// Before, the held book answered without it. Another account's sequence
/// has the book read once more, and then held to it.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_after_an_entry_the_held_book_has_not_taken_is_the_stores() {
    use meridian_pb::v1::{PartitionSequence, Watermark};
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let beside = blocking(|| held_member(&url, None, &self::broker()));
    let account = unique("ACC-HELD-AFTER");
    open(&bus, &account, "INS-AAPL").await;
    write_once(&bus, &account, 1).await.unwrap();
    let read = |sequence: Option<i64>| {
        let partition = blocking(|| store.partition_now(&account)).unwrap().unwrap();
        let at = sequence.map(|sequence| PartitionSequence {
            partition,
            sequence: sequence as u64,
            ..Default::default()
        });
        let asked = Watermark {
            partitions: at.into_iter().collect(),
        };
        let topic = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
        let book = blocking(|| {
            (bus.reads_after()).answer(topic, &asked, || {
                writer.book(&account).map_err(|failed| failed.to_string())
            })
        });
        ids(&book.unwrap())
    };
    let written = || {
        let entries = blocking(|| entries_of(&url, &account));
        let last = entries.last().unwrap().2;
        let ids: Vec<String> = entries.into_iter().map(|entry| entry.0).collect();
        (ids, last)
    };
    let (held, _) = written();
    write_once(&beside.0, &account, 2).await.unwrap();
    let (all, at) = written();
    assert_eq!((read(None), all.len()), (held.clone(), held.len() + 1));
    assert_eq!(read(Some(at)), all);

    let other = unique("ACC-HELD-AFTER-OTHER");
    blocking(|| store.place_first(&other, &account)).unwrap();
    open(&beside.0, &other, "INS-AAPL").await;
    let past = blocking(|| entries_of(&url, &other)).last().unwrap().2;
    assert!(past > at, "in the account's own partition");
    assert_eq!(read(Some(past)), all);
    write_once(&beside.0, &account, 3).await.unwrap();
    assert_eq!(read(Some(past)), all, "the book held has reached it");
    blocking(move || drop((bus, store, writer, beside, first, url)));
}

/// A book read for a mark is held at that mark's token, and is behind one
/// of a later token whatever its sequence: the record lost a tail and took
/// those sequences again. Before, 1,000 passed the later owner's 3. Another
/// member's entry stands for the later owner's.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_book_is_behind_a_mark_of_a_later_token_at_a_lower_sequence() {
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let beside = blocking(|| held_member(&url, None, &self::broker()));
    let account = unique("ACC-HELD-TOKEN");
    open(&bus, &account, "INS-AAPL").await;
    write_once(&bus, &account, 1).await.unwrap();
    let partition = blocking(|| store.partition_now(&account)).unwrap().unwrap();
    // Read while the record's head row says the same mark, and only then.
    let read = |epoch: u64, sequence: i64| {
        let row = "UPDATE book_partition_head SET generation = $1, epoch = $2, sequence = $3 \
                   WHERE partition = $4";
        let put = |(generation, epoch, sequence): (i32, i64, i64)| {
            let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            let is =
                "SELECT generation, epoch, sequence FROM book_partition_head WHERE partition = $1";
            let was = admin.query_one(is, &[&partition]).unwrap();
            (admin.execute(row, &[&generation, &epoch, &sequence, &partition])).unwrap();
            (was.get(0), was.get(1), was.get(2))
        };
        let was = blocking(|| put((1, epoch as i64, sequence)));
        let mark = meridian_pb::v1::PartitionSequence {
            partition: partition.clone(),
            generation: 1,
            epoch,
            sequence: sequence as u64,
        };
        let read = read_marked(&bus, &writer, &account, Some(mark));
        blocking(|| put(was));
        read
    };
    let (held, _) = in_store(&url, &store, &account, &partition);
    assert_eq!(read(5, 1_000), held);
    write_once(&beside.0, &account, 2).await.unwrap();
    assert_eq!(read(5, 1_000), held, "the book held has reached it");
    let (all, at) = in_store(&url, &store, &account, &partition);
    assert_eq!((all.len(), read(6, at)), (held.len() + 1, all.clone()));

    // Held at the later token now, past every mark of the one before.
    write_once(&beside.0, &account, 3).await.unwrap();
    assert_eq!((read(6, at), read(5, 1_000)), (all.clone(), all));
    blocking(move || drop((bus, store, writer, beside, first, url)));
}

/// The writer's database on a new timeline that lost `account`'s entries
/// after its `kept`-th, met by a read's look at the heads and not by the
/// timer's: that read raised the epoch, and the timer finds nothing moved.
fn failed_over(url: &str, store: &PostgresStore, writer: &Writer, account: &str, kept: usize) {
    use meridian_changes::timeline::Timeline;
    lose_tail(url, account, kept);
    let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let another = "UPDATE book_partition_head SET database_identity = 'another/00000001' \
                   WHERE partition = 'control'";
    admin.execute(another, &[]).unwrap();
    let before = store.epoch();
    store.known_by("another/00000001");
    store.timeline_watch().unsettled();
    writer.heads().unwrap();
    assert_eq!(store.epoch(), before + 1, "raised by the read's look");
    assert_eq!(writer.follow_timeline().unwrap(), Timeline::Same);
}

/// A book held of what a store failover lost answers no read once the epoch
/// is raised, whichever call met the new timeline: one a commit here
/// decided, for a read that names the later token; one a read put, naming
/// no mark; and one whose read was under way. Before, only the timer's own
/// look dropped them, and a read's left them all.
#[tokio::test(flavor = "multi_thread")]
async fn no_held_book_of_lost_entries_outlives_a_timeline_a_read_met_first() {
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    blocking(|| store.stamp_generation(1)).unwrap();
    blocking(|| store.adopt()).unwrap();
    blocking(|| store.follow_timeline()).unwrap();
    let account = unique("ACC-HELD-FAILED-OVER");
    open(&bus, &account, "INS-AAPL").await;
    for n in 1..=3 {
        write_once(&bus, &account, n).await.unwrap();
    }
    let partition = blocking(|| store.partition_now(&account)).unwrap().unwrap();
    let written = blocking(|| entries_of(&url, &account)).len();

    // Decided by a commit here.
    blocking(|| failed_over(&url, &store, &writer, &account, written - 1));
    let (stored, at) = in_store(&url, &store, &account, &partition);
    let under = blocking(|| store.heads_of(std::slice::from_ref(&partition))).unwrap()[&partition];
    assert!(
        under.generation > 0 && under.epoch == store.epoch(),
        "{under}"
    );
    let later = meridian_pb::v1::PartitionSequence {
        partition: partition.clone(),
        generation: under.generation,
        epoch: under.epoch,
        sequence: at as u64,
    };
    let read = read_marked(&bus, &writer, &account, Some(later));
    assert_eq!(read, stored, "a commit's");

    // Read, naming no mark.
    blocking(|| writer.rebuild()).unwrap();
    assert_eq!(read_after(&bus, &writer, &account, None), stored);
    blocking(|| failed_over(&url, &store, &writer, &account, written - 2));
    let (stored, _) = in_store(&url, &store, &account, &partition);
    let read = read_after(&bus, &writer, &account, None);
    assert_eq!(read, stored, "a read's, of no mark");

    // Under way as the timeline moved: answered to its own caller, not held.
    let (go, under_way) = parked_read(&writer, &account);
    blocking(|| failed_over(&url, &store, &writer, &account, written - 3));
    let (stored, _) = in_store(&url, &store, &account, &partition);
    go.send(()).unwrap();
    blocking(|| under_way.join()).unwrap();
    let read = read_after(&bus, &writer, &account, None);
    assert_eq!(read, stored, "one under way");

    // Decided by a commit that a raise came beside: held at its commit by a
    // trigger waiting on this session's lock, while the count moves.
    blocking(|| writer.rebuild()).unwrap();
    let mut admin = blocking(|| postgres::Client::connect(&url, postgres::NoTls)).unwrap();
    let waits = "CREATE FUNCTION held_commit() RETURNS trigger LANGUAGE plpgsql AS $$ \
                 BEGIN PERFORM pg_advisory_xact_lock(7107); RETURN NULL; END $$; \
                 CREATE CONSTRAINT TRIGGER held_commit AFTER INSERT ON book_entry \
                 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION held_commit(); \
                 SELECT pg_advisory_lock(7107)";
    blocking(|| admin.batch_execute(waits)).unwrap();
    let beside = async {
        blocking(|| loop {
            let waiting = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' \
                           AND NOT granted AND objid = 7107";
            if admin.query_one(waiting, &[]).unwrap().get::<_, i64>(0) > 0 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        });
        meridian_changes::timeline::count_raised();
        blocking(|| admin.batch_execute("SELECT pg_advisory_unlock(7107)")).unwrap();
    };
    let (written, ()) = tokio::join!(write_once(&bus, &account, 4), beside);
    written.unwrap();
    assert_eq!(writer.held().0, 0, "one decided as the timeline moved");
    blocking(move || drop((admin, bus, store, writer, first, url)));
}

/// An act answered by a failure may have landed: the book held is dropped,
/// and the next read is the store's. Before, it went on answering without
/// the entry. Another member's entry stands for the one that landed.
#[tokio::test(flavor = "multi_thread")]
async fn a_held_book_is_dropped_where_an_acts_answer_is_lost() {
    let (url, first) = blocking(isolated);
    let broker = broker();
    let (bus, store, writer) = blocking(|| held_member(&url, None, &broker));
    let beside = blocking(|| held_member(&url, None, &self::broker()));
    let account = unique("ACC-HELD-LOST");
    open(&bus, &account, "INS-AAPL").await;
    write_once(&bus, &account, 1).await.unwrap();
    write_once(&beside.0, &account, 2).await.unwrap();
    let renamed = |from: &str, to: &str| {
        blocking(|| {
            let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            (admin.batch_execute(&format!("ALTER TABLE {from} RENAME TO {to}"))).unwrap();
        });
    };
    renamed("book_entry", "book_entry_away");
    let failed = write_once(&bus, &account, 3).await;
    renamed("book_entry_away", "book_entry");
    failed.expect_err("its database failed");
    let written: Vec<String> = blocking(|| entries_of(&url, &account))
        .into_iter()
        .map(|entry| entry.0)
        .collect();
    assert_eq!(ids(&blocking(|| writer.book(&account)).unwrap()), written);
    blocking(move || drop((bus, store, writer, beside, first, url)));
}

/// What `writer` reads of `account` for a read that names `after`, a
/// partition and its sequence; for one that names none, what it holds.
fn read_after(
    bus: &Bus,
    writer: &Writer,
    account: &str,
    after: Option<(&str, i64)>,
) -> Vec<String> {
    use meridian_pb::v1::PartitionSequence;
    let named = after.map(|(partition, sequence)| PartitionSequence {
        partition: partition.to_string(),
        sequence: sequence as u64,
        ..Default::default()
    });
    read_marked(bus, writer, account, named)
}

fn read_marked(
    bus: &Bus,
    writer: &Writer,
    account: &str,
    named: Option<meridian_pb::v1::PartitionSequence>,
) -> Vec<String> {
    let asked = meridian_pb::v1::Watermark {
        partitions: named.into_iter().collect(),
    };
    let topic = meridian_bor::service::LIST_LIFECYCLE_EVENTS;
    let book = blocking(|| {
        (bus.reads_after()).answer(topic, &asked, || {
            writer.book(account).map_err(|failed| failed.to_string())
        })
    });
    ids(&book.unwrap())
}

/// `account`'s entries as the store's own book has them, in order, and the
/// last sequence of those in `partition`.
fn in_store(
    url: &str,
    store: &PostgresStore,
    account: &str,
    partition: &str,
) -> (Vec<String>, i64) {
    let written = blocking(|| entries_of(url, account)).into_iter();
    let there = written.filter(|entry| entry.1 == partition);
    let last = there.map(|entry| entry.2).max().unwrap();
    (ids(&blocking(|| store.book(account)).unwrap()), last)
}

/// A read of `account` through `writer`, which holds nothing of it, stopped
/// once the store has answered: let go by what is sent, and joined.
fn parked_read(
    writer: &Arc<Writer>,
    account: &str,
) -> (
    std::sync::mpsc::Sender<()>,
    std::thread::JoinHandle<Vec<String>>,
) {
    use std::{sync::mpsc, time::Duration};
    let wait = Duration::from_secs(60);
    blocking(|| writer.rebuild()).unwrap();
    let (reached, is_reached) = mpsc::channel();
    let (go, let_go) = mpsc::channel();
    let parks = std::sync::Mutex::new(Some((reached, let_go)));
    let point = "book.held.read";
    let park = move |_: &str| {
        let first = parks.lock().unwrap().take();
        if let Some((reached, let_go)) = first {
            reached.send(()).unwrap();
            let_go.recv_timeout(wait).expect("let go in time");
        }
        Ok(())
    };
    meridian_changes::moves::points::arm(point, account, Arc::new(park));
    let (writer, parked) = (Arc::clone(writer), account.to_string());
    let account = parked.clone();
    let read = std::thread::spawn(move || ids(&writer.book(&account).unwrap()));
    blocking(|| is_reached.recv_timeout(wait)).expect("the read reached the store");
    meridian_changes::moves::points::disarm(point, &parked);
    (go, read)
}

/// One member that writes every partition of a database of eight, another
/// beside it that does too, and an account in the first partition with its
/// entries, whose sequences are past any of the second's.
async fn two_partitions(tag: &str) -> (Scratch, [HeldMember; 2], String, String) {
    let url = blocking(|| {
        let (url, migrated) = isolated();
        migrated.make_partitions(8).unwrap();
        url
    });
    let every = Some(Groups::new(0, 1).unwrap());
    let [member, beside] = [(), ()].map(|()| blocking(|| held_member(&url, every, &broker())));
    let account = accounts_in(tag, &partition_of(0, 0), 1, &member.0, member.1.as_ref())
        .await
        .remove(0);
    for n in 1..=4 {
        write_once(&member.0, &account, n).await.unwrap();
    }
    (url, [member, beside], account, partition_of(1, 0))
}

type HeldMember = (Arc<Bus>, Arc<PostgresStore>, Arc<Writer>);

async fn moved(bus: &Bus, account: &str, to: &str) {
    let request = MoveAccountRequest {
        account_id: account.to_string(),
        target_partition: to.to_string(),
        reason: "to another partition".into(),
        idempotency_key: String::new(),
    };
    send(
        bus,
        meridian_bor::moves::MOVE_ACCOUNT,
        &request,
        Some(PERSON),
    )
    .await
    .expect("moved");
}

/// A book read from the store before its account moved to another partition
/// of the same member, and held after, isn't held: the sequences of two
/// partitions say nothing of which is newer. Before, the old partition's
/// higher sequence put it over the new book, and a read naming the move's
/// own entry was answered without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_read_before_its_account_moved_is_not_held_after_it() {
    let (url, members, account, away) = two_partitions("ACC-HELD-SLOW").await;
    let (bus, store, writer) = &members[0];
    let (go, read) = parked_read(writer, &account);
    let before = blocking(|| entries_of(&url, &account));
    moved(bus, &account, &away).await;
    go.send(()).unwrap();
    let answered = blocking(|| read.join()).unwrap();
    assert_eq!(answered.len(), before.len(), "it answers with what it read");
    let (all, at) = in_store(&url, store, &account, &away);
    assert!(
        at < before.last().unwrap().2,
        "the old partition is further"
    );
    assert_eq!(read_after(bus, writer, &account, Some((&away, at))), all);
    assert_eq!(read_after(bus, writer, &account, None), all);
    blocking(move || drop((members, url)));
}

/// A book read from the store before an act whose answer was lost isn't
/// held after it: the act may have landed, and nothing is held to compare
/// it with. Before, reads that name no sequence missed the act until the
/// account's next one. Another member's entry stands for the one landed.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_read_before_an_act_whose_answer_was_lost_is_not_held_after_it() {
    let (url, members, account, _) = two_partitions("ACC-HELD-LOST-SLOW").await;
    let (bus, _, writer) = &members[0];
    let (go, read) = parked_read(writer, &account);
    write_once(&members[1].0, &account, 5).await.unwrap();
    let renamed = |from: &str, to: &str| {
        blocking(|| {
            let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
            (admin.batch_execute(&format!("ALTER TABLE {from} RENAME TO {to}"))).unwrap();
        });
    };
    renamed("book_entry", "book_entry_away");
    let failed = write_once(bus, &account, 6).await;
    renamed("book_entry_away", "book_entry");
    failed.expect_err("its database failed");
    go.send(()).unwrap();
    blocking(|| read.join()).unwrap();
    let written = blocking(|| entries_of(&url, &account));
    let all: Vec<String> = written.into_iter().map(|entry| entry.0).collect();
    assert_eq!(read_after(bus, writer, &account, None), all);
    blocking(move || drop((members, url)));
}

/// A book held of one partition is passed over by a read that names
/// another, and the store's is held in its place, whichever sequence is
/// higher; and so is the book of the account's next act. The move is
/// another member's, which this one isn't told of. Before, the held book
/// was asked for its own partition's sequence, of which nothing was named.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_naming_another_partition_than_the_held_books_is_the_stores() {
    let (url, members, account, away) = two_partitions("ACC-HELD-ELSEWHERE").await;
    let (bus, store, writer) = &members[0];
    read_after(bus, writer, &account, None);
    moved(&members[1].0, &account, &away).await;
    let (all, at) = in_store(&url, store, &account, &away);
    assert_eq!(read_after(bus, writer, &account, Some((&away, at))), all);
    assert_eq!(read_after(bus, writer, &account, None), all, "and held");
    blocking(move || drop((members, url)));
}

/// A batch of several waits for its partition's lock for the hold, and not
/// for what its leader's caller has left (M3 4.5, check 5: one short-deadline
/// caller never refuses a batch): led by one whose time is spent, with the
/// lock held elsewhere for 300 ms, the others' acts commit.
#[test]
fn a_batch_led_by_a_spent_caller_waits_for_its_partitions_lock() {
    use meridian_bor::postgres::partition_lock_key;
    use std::thread::{scope, sleep};
    use std::time::{Duration, Instant};
    let (url, store) = isolated();
    let accounts = [1, 2, 3].map(|n| format!("ACC-LED-{n}"));
    let key = partition_lock_key("P0");
    let holds = || {
        let mut holder = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        let taken = holder.execute("SELECT pg_advisory_lock($1)", &[&key]);
        taken.map(|_| holder).unwrap()
    };
    let waiting = |most: usize| {
        let began = Instant::now();
        while store.waiting("P0") < most {
            assert!(began.elapsed() < Duration::from_secs(20), "never {most}");
            sleep(Duration::from_millis(1));
        }
    };
    let acts = |account: &str| super::seats::act_once(store.as_ref(), account);
    let now = Some(Instant::now());
    let spent = || meridian_bus::read_after::within_deadline(now, || acts(&accounts[1]));
    let acted = scope(|threads| {
        let first = holds();
        // One alone at the lock, then the two behind it in its lane, the
        // spent one first, and another session behind it at the lock.
        let alone = threads.spawn(|| acts(&accounts[0]));
        assert_eq!(lock_waits(&url, |waits| waits == 1), 1);
        let spent = threads.spawn(spent);
        waiting(1);
        let behind = threads.spawn(|| acts(&accounts[2]));
        waiting(2);
        let again = threads.spawn(holds);
        assert_eq!(lock_waits(&url, |waits| waits == 2), 2);
        drop(first);
        let again = again.join().unwrap();
        sleep(Duration::from_millis(300));
        drop(again);
        [alone, spent, behind].map(|acted| acted.join().unwrap())
    });
    for (account, acted) in accounts.iter().zip(acted) {
        // The spent one's own act is refused once its batch reads each
        // member's deadline (M3 4.5, check 5), and recorded until then.
        let recorded = match account == &accounts[1] {
            true => usize::from(acted.is_ok()),
            false => acted.map(|_| 1).unwrap(),
        };
        let written = store.journal(account).unwrap().len();
        assert_eq!(written, recorded, "{account}");
    }
}
