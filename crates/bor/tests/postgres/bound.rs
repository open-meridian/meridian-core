//! M2 section 5 rule 5's bound over several store databases: one bound per
//! seat per database (review-b2-part1 F5), each held book gated on the
//! bound of the database it came from, whatever order a takeover raises
//! them in (verify-b2-part1-fixes V1).

use super::*;
use meridian_bor::spread::Spread;
use meridian_bor::writer::{is_command, Writer, INTERNAL_COMMAND};
use meridian_changes::groups::{owner, Groups};
use meridian_changes::held::{Bound, Seat, Shown};
use meridian_changes::token::Token;

/// A head read of one database, as a test arms it.
pub(super) type Head = Box<dyn Fn(Token) -> Result<Shown, String> + Send + Sync>;

/// Writer group 1 of two over two databases: its home the second, its
/// partition `partition` still ahead in the first (the count raised, not
/// yet moved home), where `account` was opened while the book had one
/// database.
pub(super) struct Away {
    broker: Arc<GroupsBroker>,
    pub(super) one: Arc<Spread>,
    pub(super) partition: &'static str,
    pub(super) account: String,
    // Last, so the schemas are dropped after the stores over them.
    urls: Vec<Scratch>,
    /// The ownership record both groups took their seats in, held for its
    /// schema: the stores place their accounts through it (M2 4.5).
    record: Scratch,
}

/// A member of `group` over the first `databases` of `urls`, placing and
/// looking its accounts up in `record` at the group's seat as held.
fn spread_over(urls: &[Scratch], record: &Scratch, group: u32, databases: usize) -> Arc<Spread> {
    let groups = Groups::new(group, 2).unwrap();
    let stores: Vec<Arc<PostgresStore>> = urls[..databases]
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 4)
                .unwrap()
                .with_groups(groups)
                .with_partitions(8);
            store.pin_owners().unwrap();
            Arc::new(store)
        })
        .collect();
    placing::through_record(&stores, record, &placing::held_now(record, group, 2));
    Arc::new(Spread::new(stores, groups))
}

impl Away {
    fn bus(&self, group: u32) -> Arc<Bus> {
        let bus = Arc::new(Bus::single(
            "bor-away-test",
            Arc::clone(&self.broker) as Arc<dyn meridian_bus::Backend>,
            Arc::new(meridian_clock::SystemClock),
        ));
        bus.hand_writes_on(INTERNAL_COMMAND, group, is_command);
        bus.serve_as_writer_of(group).unwrap();
        bus
    }

    pub(super) fn fresh(&self, d: usize) -> PostgresStore {
        PostgresStore::connect(&self.urls[d], 1).unwrap()
    }

    /// Another member of group 1 over database `d` alone, raising its
    /// group's heads there to `epoch` under the generation held.
    fn raise_alone(&self, d: usize, epoch: u64) -> meridian_bor::store::Result<u64> {
        let generation = Store::token(self.one.database(d as u32).as_ref()).generation;
        let other = PostgresStore::connect(&self.urls[d], 1)
            .unwrap()
            .with_groups(Groups::new(1, 2).unwrap())
            .with_partitions(8);
        Store::take_over(&other, &took(generation, epoch))
    }

    /// The epoch of its partition's head in database `d`.
    fn epoch_in(&self, d: usize) -> u64 {
        blocking(|| self.fresh(d).tip(self.partition).unwrap().unwrap().epoch)
    }

    /// A writer over its member, held to a seat of one bound per database
    /// on `clock`, each reading its head by `heads[d]`; the spread confirms
    /// where each act is admitted. Served on the bus it returns.
    pub(super) fn writer(
        &self,
        clock: &Arc<meridian_clock::ManualClock>,
        heads: Vec<Head>,
    ) -> (Arc<Writer>, Arc<Bus>) {
        let bus = self.bus(1);
        let writer = Arc::new(Writer::new(self.one.clone() as Arc<dyn Store>, bus.clone()));
        let seat = Arc::new(Seat::new(
            1,
            heads
                .into_iter()
                .enumerate()
                .map(|(d, head)| {
                    let store = self.one.database(d as u32).clone();
                    Bound::new(
                        clock.clone() as Arc<dyn meridian_clock::Clock>,
                        std::time::Duration::from_secs(6),
                        move || Store::token(store.as_ref()),
                        head,
                    )
                })
                .collect(),
        ));
        self.one.held_to(seat.clone());
        writer.held_to(seat);
        serve(bus.clone(), writer.clone() as Arc<dyn Store>, bus.clock());
        resolving_equities(&bus);
        (writer, bus)
    }
}

fn took(generation: u32, epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(Token { generation, epoch }),
        ..meridian_changes::TookOver::unnamed("another holder of the seat")
    }
}

pub(super) async fn away() -> Away {
    let urls: Vec<Scratch> = blocking(|| {
        (0..2)
            .map(|_| {
                let (url, migrated) = isolated();
                migrated.make_partitions(8).unwrap();
                apart(&url);
                url
            })
            .collect()
    });
    let broker = Arc::new(GroupsBroker {
        inner: MemoryBackend::new(),
        groups: Default::default(),
        handed: AtomicU64::new(0),
    });
    let partition = ["P4", "P5", "P6", "P7"]
        .into_iter()
        .find(|p| owner(p, 2) == 1)
        .unwrap();
    let account = (0..)
        .map(|k| unique(&format!("ACC-AWAY-{k}")))
        .find(|a| meridian_bor::store::placement_of(a, 8) == partition)
        .unwrap();
    // The record names the partition where its head is, every other at its
    // owner's home; each group's seat taken in it by its member.
    let (record, by) = blocking(|| {
        let record = placing::book_record_placing("bor_bound", 2, 2, &[(partition.to_string(), 0)]);
        placing::seat_of(&record, 0, 2);
        let (_, by) = placing::seat_taken(&record, 1, 2);
        (record, by)
    });
    let mut away = Away {
        broker,
        one: blocking(|| spread_over(&urls, &record, 1, 1)),
        partition,
        account,
        urls,
        record,
    };
    // One database: group 1 places the account and opens it there.
    {
        let zero = blocking(|| spread_over(&away.urls, &away.record, 0, 1));
        let (bus_zero, bus_one) = (away.bus(0), away.bus(1));
        serve(bus_zero.clone(), zero.clone(), bus_zero.clock());
        resolving_equities(&bus_zero);
        let one = away.one.clone();
        serve(bus_one.clone(), one.clone(), bus_one.clock());
        resolving_equities(&bus_one);
        blocking(|| one.place_first(&away.account, &away.account)).unwrap();
        open(&bus_one, &away.account, "INS-AAPL").await;
        blocking(move || drop((zero, one, bus_zero, bus_one)));
    }
    // Two databases: group 1's home is the second; its partition is ahead
    // in the first.
    away.one = blocking(|| spread_over(&away.urls, &away.record, 1, 2));
    blocking(|| Store::take_over(away.one.as_ref(), &by)).expect("its seat's items taken over");
    away
}

/// A head read that counts itself in `reads` and answers `answer`.
pub(super) fn counted(reads: &Arc<AtomicU64>, answer: Result<Shown, String>) -> Head {
    let reads = reads.clone();
    Box::new(move |_| {
        reads.fetch_add(1, Ordering::SeqCst);
        answer.clone()
    })
}

/// verify-b2-part1-fixes V1 (M2 section 5 rule 5, "The grain"): a book
/// read in from another database, nothing committed there, is held to that
/// database's bound, not to its own database's alone. Its own database
/// answers its head read; another raises the seat in the other database
/// alone. The next read is the record's at once, that database's head read
/// showing the raise. Before, an item of a database the writer had not
/// committed in was held to its own database's bound alone, and answered
/// from memory with no end while its own database went unraised.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_read_from_another_database_is_held_to_that_databases_bound() {
    let away = away().await;
    let reads: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let there: Head = {
        let (store, reads) = (away.one.database(0).clone(), reads[0].clone());
        Box::new(move |token| {
            reads.fetch_add(1, Ordering::SeqCst);
            Store::head_shows(store.as_ref(), token).map_err(|failed| failed.to_string())
        })
    };
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    let (writer, _bus) = away.writer(&clock, vec![there, counted(&reads[1], Ok(Shown::Held))]);
    blocking(|| Store::book(writer.as_ref(), &away.account)).unwrap();
    assert_eq!(
        writer.held().0,
        1,
        "its book held, read from the first database"
    );
    let raised = away.epoch_in(0) + 10;
    blocking(|| away.raise_alone(0, raised)).unwrap();
    blocking(|| Store::book(writer.as_ref(), &away.account)).unwrap();
    assert_eq!(
        reads[0].load(Ordering::SeqCst),
        1,
        "the database it was read from was asked: its head showed the raise, and the record answered"
    );
    blocking(move || drop(away));
}

/// M2 4.1 step 2: a takeover raises its databases in parallel, so one
/// refused at its own database may have raised another. It is refused all
/// the same, its own database's head as it was, and the attempt given up, its
/// stores told to forget as `seated_and_raised` tells them, none is left
/// holding a token, the one it held before included (4.1.1 (e)): nothing is
/// served under it.
/// What a deposed writer holds from the database raised is held to that
/// database's bound (the test above), whatever the order
/// (verify-b2-part1-fixes V1). A takeover above both raises both.
#[tokio::test(flavor = "multi_thread")]
async fn a_takeover_refused_at_its_own_database_is_refused_whatever_it_raised_elsewhere() {
    let away = away().await;
    let before = away.epoch_in(0);
    let generation = blocking(|| Store::token(away.one.own().as_ref()).generation);
    blocking(|| away.raise_alone(1, before + 100)).unwrap();
    let refused = blocking(|| Store::take_over(away.one.as_ref(), &took(generation, before + 50)));
    assert!(refused.is_err(), "{refused:?}");
    blocking(|| Store::forget_taken(away.one.as_ref()));
    for database in 0..2 {
        assert_eq!(
            blocking(|| Store::token(away.one.database(database).as_ref())),
            Default::default(),
            "no store holds a token where the seat's own database refused it: {database}"
        );
    }
    assert_eq!(away.epoch_in(0), before + 50, "the other raised beside it");
    blocking(|| Store::take_over(away.one.as_ref(), &took(generation, before + 150))).unwrap();
    assert_eq!(away.epoch_in(0), before + 150, "both raised");
    blocking(move || drop(away));
}

/// verify-b2-part1-fixes V2: an act the spread sends to its own database
/// confirms that database's bound. Every head silent, the book held after
/// an act on an account of its own database answers from memory, with no
/// head read anywhere.
#[tokio::test(flavor = "multi_thread")]
async fn a_book_act_admitted_at_its_own_database_confirms_it() {
    let away = away().await;
    let reads: Vec<Arc<AtomicU64>> = (0..2).map(|_| Arc::new(AtomicU64::new(0))).collect();
    let silent = || Err("the database does not answer".to_string());
    let clock = Arc::new(meridian_clock::ManualClock::at(1_757_462_400_000_000_000));
    let (writer, bus) = away.writer(
        &clock,
        vec![counted(&reads[0], silent()), counted(&reads[1], silent())],
    );
    // An account of another of group 1's partitions: none ahead in the
    // first database, so its acts go to its own.
    let home = (0..)
        .map(|k| unique(&format!("ACC-HOME-{k}")))
        .find(|a| {
            let placed = meridian_bor::store::placement_of(a, 8);
            owner(&placed, 2) == 1 && placed != away.partition
        })
        .unwrap();
    blocking(|| away.one.place_first(&home, &home)).unwrap();
    open(&bus, &home, "INS-AAPL").await;
    let placed = meridian_bor::store::placement_of(&home, 8);
    blocking(|| assert!(away.fresh(1).tip(&placed).unwrap().unwrap().head > 0));
    blocking(|| Store::book(writer.as_ref(), &home)).unwrap();
    let read = |d: usize| reads[d].load(Ordering::SeqCst);
    assert_eq!(
        (read(0), read(1)),
        (0, 0),
        "the act confirmed its own database: the book answered from memory, no head read"
    );
    blocking(move || drop(away));
}
