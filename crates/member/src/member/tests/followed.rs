//! A reader of a store in two databases, one of them silent as it starts or
//! as it reconciles (M2 6.2): P0 is in database 0, P1 in database 1.

use meridian_bus::read_after::{Head, Position};
use meridian_changes::not_begun::{heads_answering, Answered, NoneServes, NotBegun, Withheld};

use meridian_changes::CONTROL;

use std::collections::{BTreeMap, BTreeSet};

use super::*;

type Then = Box<dyn FnOnce() + Send>;

/// The record's two databases, as a reader's look reads them.
struct Databases {
    record: Arc<Record>,
    /// Which one falls silent.
    which: u32,
    silent: AtomicBool,
    /// Those under this number answer, and no reader starts from them now:
    /// migrated past its release.
    migrated: AtomicU64,
    /// What database 1 says to a start or a look as it answers, refusing it.
    refuses: Mutex<Option<&'static str>>,
    asked: AtomicU64,
    /// Whether the store's heads name `control`: the book's do.
    names_control: bool,
    /// The token its heads say: none unless given.
    token: Mutex<(u32, u64)>,
    /// The token of a P2 in database 0 beside P0, where it holds one.
    beside: Mutex<Option<(u32, u64)>>,
    /// Done once, after the next look read the heads and before it has them.
    then: Mutex<Option<Then>>,
}

impl Databases {
    fn of(record: &Arc<Record>, silent: bool) -> Arc<Self> {
        Self::with(record, 1, silent)
    }

    fn with(record: &Arc<Record>, which: u32, silent: bool) -> Arc<Self> {
        Arc::new(Self::made(record, which, silent))
    }

    fn of_the_book(record: &Arc<Record>, which: u32, silent: bool) -> Arc<Self> {
        Arc::new(Self {
            names_control: true,
            ..Self::made(record, which, silent)
        })
    }

    fn made(record: &Arc<Record>, which: u32, silent: bool) -> Self {
        Self {
            record: Arc::clone(record),
            which,
            silent: AtomicBool::new(silent),
            migrated: AtomicU64::new(0),
            refuses: Mutex::default(),
            asked: AtomicU64::new(0),
            names_control: false,
            token: Mutex::default(),
            beside: Mutex::default(),
            then: Mutex::default(),
        }
    }

    /// What a start reads, and a look.
    fn to_begin(&self) -> Result<Answered, NoneServes> {
        self.read(|database| {
            if u64::from(database) < self.migrated.load(Ordering::SeqCst) {
                return Err(Withheld::Refused(
                    "its schema is newer than this binary".into(),
                ));
            }
            let refuses = self.refuses.lock().unwrap().filter(|_| database == 1);
            refuses.map_or(Ok(()), |why| Err(Withheld::Refused(why.into())))
        })
    }

    /// What a reconcile reads.
    fn to_reconcile(&self) -> Result<Answered, NoneServes> {
        self.read(|_| Ok(()))
    }

    fn read(
        &self,
        serves: impl Fn(u32) -> Result<(), Withheld> + Sync,
    ) -> Result<Answered, NoneServes> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let mut named: BTreeMap<_, _> =
            [("P0".to_string(), Some(0)), ("P1".to_string(), Some(1))].into();
        let every = self.record.shape.lock().unwrap().heads.clone();
        let (token, beside) = (*self.token.lock().unwrap(), *self.beside.lock().unwrap());
        named.extend(beside.map(|_| ("P2".to_string(), Some(0))));
        let answered = heads_answering(&named, 2, |database| {
            if database == self.which && self.silent.load(Ordering::SeqCst) {
                return Err("no route to it".into());
            }
            serves(database)?;
            let its = format!("P{database}");
            let mut held = every.clone();
            let too = |item: &str| item == CONTROL || (item == "P2" && beside.is_some());
            held.retain(|item, _| *item == its || (database == 0 && too(item)));
            let held = held.into_iter().map(|(item, sequence)| {
                let (generation, epoch) = beside.filter(|_| item == "P2").unwrap_or(token);
                let head = Head {
                    generation,
                    epoch,
                    sequence,
                    ..Head::default()
                };
                (item, head)
            });
            Ok(held.collect::<HashMap<_, _>>())
        });
        // Let go of first: a reconcile reads meanwhile.
        let then = self.then.lock().unwrap().take();
        if let Some(then) = then {
            then();
        }
        match self.names_control {
            true => answered.map(Answered::with_control),
            false => answered,
        }
    }

    /// The position of a reader starting from them.
    fn followed(self: &Arc<Self>, left: Arc<NotBegun>) -> Arc<Followed> {
        let (start, run) = (Arc::clone(self), Arc::clone(self));
        Followed::from_answering(move || start.to_begin(), move || run.to_reconcile(), left)
            .unwrap()
    }
}

/// A reader of `databases`, ready while its lag is under a second.
async fn started(
    name: &str,
    databases: &Arc<Databases>,
) -> (Arc<Bus>, Arc<Followed>, Arc<Applied>) {
    started_from(
        name,
        databases,
        databases.followed(Arc::new(NotBegun::new("bor"))),
    )
    .await
}

/// [`started`], from `followed`.
async fn started_from(
    name: &str,
    databases: &Arc<Databases>,
    followed: Arc<Followed>,
) -> (Arc<Bus>, Arc<Followed>, Arc<Applied>) {
    let bus = Arc::new(Bus::single(
        name,
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let record = &databases.record;
    meridian_changes::serve(&bus, record.domain(), record.clone());
    let applied = Arc::new(Applied::default());
    Member::reader_of("bor", record.domain(), Duration::from_secs(1))
        .read(&bus, followed.clone(), applied.clone(), record.primary())
        .unwrap();
    until("the reader's interest", || {
        meridian_changes::followed(&bus, record.domain())
    })
    .await;
    (bus, followed, applied)
}

/// Its first reconcile, as its writer first answers, read the silent
/// database's heads with the rest, failed, and left it unready for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_reader_started_beside_a_silent_database_serves_the_rest_and_names_what_it_has_not_begun()
{
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, true);
    // Committed as it starts, and heard by nobody: the reconcile's to find.
    let committed = Arc::clone(&record);
    *databases.then.lock().unwrap() = Some(Box::new(move || committed.head("P0", 3)));
    let (_bus, followed, _) = started("member-test-one-silent", &databases).await;

    until("P0 reconciled", || followed.heads().get("P0") == Some(&3)).await;
    tokio::time::sleep(Duration::from_millis(2_200)).await;
    assert!(ready(), "{} ms of lag", said().lag_ms());
    assert_eq!(followed.heads().get("P1"), None);
    let p = |name: &str| [name.to_string()];
    assert!(Position::heads(&*followed, &p("P0")).is_ok());
    let why = Position::heads(&*followed, &p("P1")).unwrap_err();
    assert!(why.contains("P1 is in database 1"), "{why}");

    // Still silent: nothing is begun.
    followed.begin().unwrap();
    assert_eq!(followed.heads().get("P1"), None);
    databases.silent.store(false, Ordering::SeqCst);
    followed.begin().unwrap();
    assert_eq!(Position::heads(&*followed, &p("P1")).unwrap()["P1"], 15);
    let asked = databases.asked.load(Ordering::SeqCst);
    followed.begin().unwrap();
    assert_eq!(databases.asked.load(Ordering::SeqCst), asked, "none left");
}

/// 16 is committed after the look read P1's head, 15, and its page is heard,
/// and let go, before the look begins P1 there. No page after it comes to
/// show the reader it lacks it. Let go, it still changes what is held of
/// another partition; and it is applied once read.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_let_go_while_the_look_begins_its_partition_is_read_from_the_writer() {
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, true);
    let (bus, followed, applied) = started("member-test-begun-meanwhile", &databases).await;
    // Past the reconcile of the writer's first answer.
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    databases.silent.store(false, Ordering::SeqCst);
    let (heard, committed) = (Arc::clone(&followed), Arc::clone(&record));
    *databases.then.lock().unwrap() = Some(Box::new(move || {
        committed.head("P1", 16);
        meridian_changes::publish(&bus, "book", 15, &[committed.change("P1", 16)]);
        // P0's next page behind it on the tail: applied, 16 was handled.
        committed.head("P0", 3);
        meridian_changes::publish(&bus, "book", 2, &[committed.change("P0", 3)]);
        let by = Instant::now() + Duration::from_secs(5);
        while heard.heads().get("P0") != Some(&3) {
            assert!(Instant::now() < by, "P0's page was not taken");
            std::thread::sleep(Duration::from_millis(5));
        }
    }));
    let looking = Arc::clone(&followed);
    tokio::task::spawn_blocking(move || looking.begin())
        .await
        .unwrap()
        .unwrap();

    until("16 read", || followed.heads().get("P1") == Some(&16)).await;
    assert_eq!(*applied.let_go.lock().unwrap(), vec![16]);
    assert_eq!(*applied.changes.lock().unwrap(), vec![3, 16]);
    assert_eq!(
        *applied.resets.lock().unwrap(),
        vec!["P1".to_string()],
        "dropped once, as it was begun, and 16 read after"
    );
    until("ready", || ready() && said().lag_ms() == 0).await;
}

/// P1's database fails over once the look read its head, 100, and comes back
/// at 85: the epoch's rise is handled before P1 is begun, so the begin itself
/// has it read back. Left at 100, its reads would claim pages the record lost,
/// and pass over those it commits in their place.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_begun_from_a_head_its_database_lost_is_held_from_the_records() {
    let record = Record::of(&[("P0", 2), ("P1", 100)]);
    let databases = Databases::of(&record, true);
    let (_bus, followed, _) = started("member-test-begun-lost", &databases).await;
    // Past the reconcile of the writer's first answer.
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    databases.silent.store(false, Ordering::SeqCst);
    let (heard, lost) = (Arc::clone(&followed), Arc::clone(&record));
    *databases.then.lock().unwrap() = Some(Box::new(move || {
        lost.head("P1", 85);
        lost.head("P0", 3);
        lost.shape.lock().unwrap().control_epoch += 1;
        // The rise handled: what P0 lacks is read by the reconcile after it.
        let by = Instant::now() + Duration::from_secs(5);
        while heard.heads().get("P0") != Some(&3) {
            assert!(Instant::now() < by, "the rise was not handled");
            std::thread::sleep(Duration::from_millis(5));
        }
    }));
    let looking = Arc::clone(&followed);
    tokio::task::spawn_blocking(move || looking.begin())
        .await
        .unwrap()
        .unwrap();

    until("P1 read back", || followed.heads().get("P1") == Some(&85)).await;
    until("ready", || ready() && said().lag_ms() == 0).await;
    assert_eq!(followed.heads().get("P1"), Some(&85));
}

/// The record is cut from 100 to 85 under a new epoch after a reader read its
/// heads and before it first asks: no rise is seen, the epoch it hears being
/// the first. Left at 100, it passed over what the record commits in place of
/// what it lost, and answered from it.
async fn a_start_from_a_head_the_record_lost(name: &str, several: bool) {
    let record = Record::of(&[("P0", 2), ("P1", 100)]);
    let databases = Databases::of(&record, false);
    let followed = match several {
        true => databases.followed(Arc::new(NotBegun::new("bor"))),
        false => Followed::from_heads([("P0".to_string(), 2), ("P1".to_string(), 100)]),
    };
    record.head("P1", 85);
    record.shape.lock().unwrap().control_epoch += 1;
    let (_bus, followed, applied) = started_from(name, &databases, followed).await;
    until("P1 read back", || followed.heads().get("P1") == Some(&85)).await;
    assert_eq!(*applied.resets.lock().unwrap(), ["P1"]);
    until("ready", || ready() && said().lag_ms() == 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_started_from_a_head_the_record_lost_is_held_from_the_records() {
    a_start_from_a_head_the_record_lost("member-test-start-lost", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reader_of_several_started_from_a_head_the_record_lost_is_held_from_the_records() {
    a_start_from_a_head_the_record_lost("member-test-start-lost-several", true).await;
}

/// The control database is silent, so every look fails and is tried again ever
/// later, up to a minute: where the record last said its items are is enough
/// to begin database 1's as it answers, at the pace of every begin.
#[tokio::test(start_paused = true)]
async fn a_database_that_answers_is_begun_while_the_control_database_does_not() {
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, true);
    let left = Arc::new(NotBegun::new("bor"));
    let followed = databases.followed(Arc::clone(&left));
    let unread = || Err("the ownership record does not answer".to_string());
    let begins = Arc::clone(&followed);
    tokio::task::spawn_blocking(move || {
        crate::look_every_few_seconds(unread);
        crate::starting::begins_every_few_seconds(&begins);
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_secs(192)).await;
    assert!(!left.is_empty());
    databases.silent.store(false, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(5_100)).await;
    assert!(left.is_empty(), "{:?}", left.names());
    assert_eq!(followed.heads().get("P1"), Some(&15));
}

/// Why a database left is still not begun is said as it changes -- silent as
/// the reader started, then answering and refused for good -- and not at each
/// look, every few seconds, nor again of one it was said of already.
#[test]
fn why_a_database_left_is_not_begun_is_said_once_a_change() {
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, true);
    let warned = Warned::default();
    let to = warned.clone();
    let heard = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || to.clone())
        .finish();
    let of = |why: &str| {
        let said = String::from_utf8(warned.0.lock().unwrap().clone()).unwrap();
        said.matches(why).count()
    };
    tracing::subscriber::with_default(heard, || {
        let followed = databases.followed(Arc::new(NotBegun::new("bor")));
        let look = || (0..3).for_each(|_| followed.begin().unwrap());
        look();
        assert_eq!(of("no route to it"), 1, "at the start");
        *databases.refuses.lock().unwrap() = Some("a login refused");
        databases.silent.store(false, Ordering::SeqCst);
        look();
        assert_eq!(of("a login refused"), 1);
        databases.silent.store(true, Ordering::SeqCst);
        look();
        assert_eq!(of("no route to it"), 1, "silent again: said of it before");
        *databases.refuses.lock().unwrap() = None;
        databases.silent.store(false, Ordering::SeqCst);
        look();
        assert_eq!(followed.heads().get("P1"), Some(&15));
    });
}

/// Two reasons that take turns, as a pool's words with and without the cause
/// do, are each said once, until what is left there is begun.
#[test]
fn reasons_that_take_turns_are_each_said_once_until_the_database_is_begun() {
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, true);
    let warned = Warned::default();
    let to = warned.clone();
    let heard = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(move || to.clone())
        .finish();
    let of = |why: &str| {
        let said = String::from_utf8(warned.0.lock().unwrap().clone()).unwrap();
        said.matches(why).count()
    };
    tracing::subscriber::with_default(heard, || {
        let left = Arc::new(NotBegun::new("bor"));
        let followed = databases.followed(Arc::clone(&left));
        *databases.refuses.lock().unwrap() = Some("a login refused");
        for look in 0..6 {
            databases.silent.store(look % 2 == 1, Ordering::SeqCst);
            followed.begin().unwrap();
        }
        assert_eq!((of("no route to it"), of("a login refused")), (1, 1));

        *databases.refuses.lock().unwrap() = None;
        databases.silent.store(false, Ordering::SeqCst);
        followed.begin().unwrap();
        assert!(left.is_empty());
        let since = meridian_changes::not_begun::Silent {
            database: 1,
            why: "no route to it".into(),
        };
        left.leave("P1", &since, || false);
        databases.silent.store(true, Ordering::SeqCst);
        followed.begin().unwrap();
        assert_eq!(of("no route to it"), 2, "left again since it was begun");
    });
}

/// What it holds of a partition begun may be behind while its database does
/// not answer: unready, as before, and the rest reconciled meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_begun_whose_database_falls_silent_leaves_the_reader_unready_until_it_answers()
{
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, false);
    let (silenced, committed) = (Arc::clone(&databases), Arc::clone(&record));
    *databases.then.lock().unwrap() = Some(Box::new(move || {
        silenced.silent.store(true, Ordering::SeqCst);
        committed.head("P0", 3);
        committed.head("P1", 16);
    }));
    let (_bus, followed, _) = started("member-test-begun-silent", &databases).await;

    until("P0 reconciled", || followed.heads().get("P0") == Some(&3)).await;
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    held_unready(&followed, "P1", 15, Duration::from_secs(1)).await;
    databases.silent.store(false, Ordering::SeqCst);
    until("P1 reconciled", || followed.heads().get("P1") == Some(&16)).await;
    until("ready", ready).await;
}

/// A partition the record came to name in the silent database after the
/// start, which the reader never held: refused and begun as the rest are.
#[tokio::test(flavor = "multi_thread")]
async fn a_partition_placed_in_a_silent_database_since_is_left_to_begin_too() {
    let record = Record::of(&[("P0", 2)]);
    let placed = Arc::new(AtomicBool::new(false));
    let since = Arc::clone(&placed);
    let left = Arc::new(NotBegun::new("bor"));
    let read = move || {
        let mut named = std::collections::BTreeMap::from([("P0".to_string(), Some(0))]);
        if since.load(Ordering::SeqCst) {
            named.insert("P1".into(), Some(1));
        }
        heads_answering(&named, 2, |database| match database {
            0 => Ok([("P0".to_string(), 2)].into()),
            _ => Err("no route to it".into()),
        })
    };
    let applied = Arc::new(Applied::default());
    let following = Following {
        followed: Followed::from_answering(read.clone(), read, Arc::clone(&left)).unwrap(),
        apply: applied.clone(),
        primary: record.primary(),
    };
    assert!(left.is_empty());
    placed.store(true, Ordering::SeqCst);
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    let (heads, whole) = following
        .heads("book", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert!(whole && heads == [("P0".to_string(), 2.into())].into());
    assert!(left.refuses("P1").is_some());
    // Read before it was placed, it was held empty: dropped as it is left,
    // once, or it would answer for the rows there.
    assert_eq!(*applied.resets.lock().unwrap(), ["P1"]);
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    let mut unchecked = BTreeSet::new();
    let again = following.heads("book", &mut at, &mut gaps, &mut unchecked);
    assert!(again.await.is_some());
    assert_eq!(*applied.resets.lock().unwrap(), ["P1"]);
}

/// An upgrade migrates the databases under a running reader, database 0
/// first, and its writer rolls at each: what it committed as it took over is
/// read by the reconcile, and nothing is left as not begun, which this
/// binary's look could never begin.
#[tokio::test(flavor = "multi_thread")]
async fn a_running_reader_reconciles_with_databases_migrated_past_it() {
    let record = Record::of(&[("P0", 2), ("P1", 15)]);
    let databases = Databases::of(&record, false);
    let (_bus, followed, _) = started("member-test-migrated", &databases).await;
    // Past the reconcile of the writer's first answer.
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    let every = ["P0", "P1", CONTROL].map(str::to_string);
    for (migrated, partition, head) in [(1, "P0", 3), (2, "P1", 16)] {
        databases.migrated.store(migrated, Ordering::SeqCst);
        record.head(partition, head);
        record.shape.lock().unwrap().control_epoch += 1;
        until("what the roll missed read", || {
            followed.heads().get(partition) == Some(&head)
        })
        .await;
        Position::heads(&*followed, &every).unwrap();
        until("ready", || ready() && said().lag_ms() == 0).await;
    }
}

/// The lake's reader holds no position for `control`, and database 0 silent
/// at one reconcile is no reason to leave it: migrated past this binary by
/// the time it answers, it could never be begun, and every read of all counts
/// was refused until the reader was replaced.
#[tokio::test(flavor = "multi_thread")]
async fn control_begun_at_the_start_is_not_left_by_a_reconcile_its_database_is_silent_at() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    let databases = Databases::with(&record, 0, false);
    let left = Arc::new(NotBegun::new("lake"));
    let following = Following {
        followed: databases.followed(Arc::clone(&left)),
        apply: Arc::new(Applied::default()),
        primary: record.primary(),
    };
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    databases.silent.store(true, Ordering::SeqCst);
    let (_, whole) = following
        .heads("lake", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert!(!whole, "what is begun there may be behind");

    databases.migrated.store(1, Ordering::SeqCst);
    databases.silent.store(false, Ordering::SeqCst);
    following.followed.begin().unwrap();
    assert_eq!(left.refuses(CONTROL), None);
    let every = ["P0", "P1", CONTROL].map(str::to_string);
    Position::heads(&*following.followed, &every).unwrap();
    let (_, whole) = following
        .heads("lake", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert!(whole);
}

/// P1 is in a database that answers and is not seeded, so a start leaves it
/// out: a reconcile takes no position there, and leaves it to nobody's look,
/// until a start would take it.
#[tokio::test(flavor = "multi_thread")]
async fn a_reconcile_takes_no_position_a_start_would_not() {
    let record = Record::of(&[("P0", 2)]);
    let (placed, seeded) = [(); 2].map(|()| Arc::new(AtomicBool::new(false))).into();
    let read = |starting: bool| {
        let (placed, seeded) = (Arc::clone(&placed), Arc::clone(&seeded));
        move || {
            let named = [("P0".to_string(), Some(0))].into();
            heads_answering(&named, 2, |database| match database {
                0 => Ok([("P0".to_string(), 2)].into()),
                _ if !placed.load(Ordering::SeqCst) => Ok(HashMap::new()),
                _ if starting && !seeded.load(Ordering::SeqCst) => {
                    Err(Withheld::Refused("not seeded".into()))
                }
                _ => Ok([("P1".to_string(), 7)].into()),
            })
        }
    };
    let left = Arc::new(NotBegun::new("bor"));
    let following = Following {
        followed: Followed::from_answering(read(true), read(false), Arc::clone(&left)).unwrap(),
        apply: Arc::new(Applied::default()),
        primary: record.primary(),
    };
    placed.store(true, Ordering::SeqCst);
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    let (heads, whole) = following
        .heads("book", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert!(
        whole && heads == [("P0".to_string(), 2.into())].into(),
        "{heads:?}"
    );
    assert!(left.is_empty());
    seeded.store(true, Ordering::SeqCst);
    let (heads, _) = following
        .heads("book", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert_eq!(heads.get("P1"), Some(&7.into()));
}

/// The reconcile finds P1, placed since, and its database falls silent before
/// it is asked whether a start would take it: that is no refusal, so the
/// reconcile is not whole. Database 2, silent all along, held no head the
/// reconcile found, and changes neither.
#[tokio::test]
async fn an_item_found_in_a_database_that_falls_silent_is_not_taken_for_a_refused_one() {
    const SILENT: u64 = 0;
    const REFUSES: u64 = 1;
    const EVERY_ONE_REFUSES: u64 = 2;
    const SERVES: u64 = 3;
    let record = Record::of(&[("P0", 2)]);
    let says: Arc<AtomicU64> = Arc::new(AtomicU64::new(SERVES));
    let placed = Arc::new(AtomicBool::new(false));
    let read = |starting: bool| {
        let (says, placed) = (Arc::clone(&says), Arc::clone(&placed));
        move || {
            let named = [("P0".to_string(), Some(0)), ("P2".to_string(), Some(2))].into();
            let says = if starting {
                says.load(Ordering::SeqCst)
            } else {
                SERVES
            };
            heads_answering(&named, 3, |database| match database {
                2 => Err("no route to it".into()),
                1 if says == SILENT => Err("no route to it".into()),
                1 if says == REFUSES => Err(Withheld::Refused("not seeded".into())),
                _ if says == EVERY_ONE_REFUSES => Err(Withheld::Refused("not seeded".into())),
                0 => Ok([("P0".to_string(), 2)].into()),
                _ if !placed.load(Ordering::SeqCst) => Ok(HashMap::new()),
                _ => Ok([("P1".to_string(), 7)].into()),
            })
        }
    };
    let left = Arc::new(NotBegun::new("bor"));
    let following = Following {
        followed: Followed::from_answering(read(true), read(false), left).unwrap(),
        apply: Arc::new(Applied::default()),
        primary: record.primary(),
    };
    placed.store(true, Ordering::SeqCst);
    let warned = Warned::default();
    let to = warned.clone();
    let _heard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_ansi(false)
            .with_writer(move || to.clone())
            .finish(),
    );
    let of = |why: &str| {
        let said = String::from_utf8(warned.0.lock().unwrap().clone()).unwrap();
        said.matches(why).count()
    };
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    let refused = "no reader of this release starts from";
    let silent = "did not answer whether a reader starts from it";
    for (said, whole, warnings) in [
        (SILENT, false, (0, 1)),
        (REFUSES, true, (1, 1)),
        (EVERY_ONE_REFUSES, true, (1, 1)),
    ] {
        says.store(said, Ordering::SeqCst);
        for _ in 0..3 {
            let (heads, all) = following
                .heads("book", &mut at, &mut gaps, &mut BTreeSet::new())
                .await
                .unwrap();
            assert_eq!(all, whole, "{said}");
            assert_eq!(heads, [("P0".to_string(), 2.into())].into(), "{said}");
        }
        assert_eq!((of(refused), of(silent)), warnings, "{said}");
    }
    says.store(SERVES, Ordering::SeqCst);
    let (heads, all) = following
        .heads("book", &mut at, &mut gaps, &mut BTreeSet::new())
        .await
        .unwrap();
    assert!(all && heads.get("P1") == Some(&7.into()), "{heads:?}");
}

/// A reader with no record wired, or of one database: every head it starts
/// from is the primary's, nothing is let go or refused, and its look asks
/// nothing. Its reconcile's primary failing whole is held by
/// `a_reconcile_that_cannot_read_the_primarys_heads_keeps_the_reader_behind`.
#[test]
fn a_reader_started_from_every_databases_heads_begins_nothing_later() {
    let followed = Followed::from_heads([("P0".to_string(), 2)]);
    assert!(!followed.let_go("P1", 9, || panic!("let go")));
    let asked = ["P0".to_string(), "P1".to_string()];
    let heads = Position::heads(&*followed, &asked).unwrap();
    assert_eq!(heads, [("P0".to_string(), 2)].into());
    followed.begin().unwrap();
    assert_eq!(followed.heads().len(), 1);
}

/// `control` begun at 0, with a page of it let go before, had the reader
/// read the whole of its log. 41 is committed, and its page let go, after
/// the look read the head, 40.
#[tokio::test(flavor = "multi_thread")]
async fn control_let_go_then_begun_is_read_from_its_own_head_and_no_further_back() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    let databases = Databases::with(&record, 0, true);
    let (bus, followed, applied) = started("member-test-begun-control", &databases).await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;

    databases.silent.store(false, Ordering::SeqCst);
    let (committed, let_go) = (Arc::clone(&record), Arc::clone(&applied));
    *databases.then.lock().unwrap() = Some(Box::new(move || {
        committed.head(CONTROL, 41);
        meridian_changes::publish(&bus, "book", 40, &[committed.change(CONTROL, 41)]);
        let by = Instant::now() + Duration::from_secs(5);
        while let_go.let_go.lock().unwrap().is_empty() {
            assert!(Instant::now() < by, "control's page was not let go");
            std::thread::sleep(Duration::from_millis(5));
        }
    }));
    let looking = Arc::clone(&followed);
    let begun = tokio::task::spawn_blocking(move || looking.begin());
    begun.await.unwrap().unwrap();

    until("41 read", || followed.heads().get(CONTROL) == Some(&41)).await;
    assert_eq!(*applied.changes.lock().unwrap(), [41]);
    let asked = record.shape.lock().unwrap().asked.clone();
    let of_control = asked.iter().filter(|(partition, _)| partition == CONTROL);
    assert!(
        of_control.clone().all(|(_, after)| *after == 40),
        "{asked:?}"
    );
}

/// The lake's: its head is the begin's alone. A reply's watermarks name `control` only
/// once a page of it is applied, as a reader started whole names it.
#[test]
fn controls_head_is_in_no_position_a_reader_answers_with() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    for which in [0, 1] {
        let databases = Databases::with(&record, which, true);
        let left = Arc::new(NotBegun::new("lake"));
        let followed = databases.followed(Arc::clone(&left));
        assert_eq!(left.refuses(CONTROL).is_some(), which == 0);
        assert_eq!(followed.heads().get(CONTROL), None, "at the start");
        databases.silent.store(false, Ordering::SeqCst);
        followed.begin().unwrap();
        assert!(left.is_empty());
        assert_eq!(
            followed.heads(),
            [("P0".into(), 2), ("P1".into(), 15)].into()
        );
    }
}

/// A page of the book naming no account is marked with `control`'s head, and
/// the next read names it. With none in the reader's position, each waited
/// out its bound and was the primary's until a page of `control` was heard.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_naming_controls_head_is_answered_here_by_a_reader_of_the_book() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    let databases = Databases::of_the_book(&record, 1, false);
    let (bus, _followed, applied) = started("member-test-control-named", &databases).await;
    let reads = bus.reads_after();
    // No wait: here at once, or from the primary.
    reads.set_bound(Duration::ZERO);
    let held = |head: u64| {
        let named = meridian_pb::v1::Watermark {
            partitions: vec![meridian_pb::v1::PartitionSequence {
                partition: CONTROL.into(),
                sequence: head,
                ..Default::default()
            }],
        };
        reads.hold("platform.book.query.list-orders", &named)
    };
    assert_eq!(held(40), Ok(meridian_bus::read_after::Held::Here));

    // Committed and heard by nobody: a reconcile's to find.
    record.head(CONTROL, 41);
    record.shape.lock().unwrap().control_epoch += 1;
    until("control reconciled", || {
        held(41) == Ok(meridian_bus::read_after::Held::Here)
    })
    .await;
    assert_eq!(*applied.changes.lock().unwrap(), [41]);
}

/// Begun as database 0 answers, with no page of it heard.
#[test]
fn control_begun_late_is_in_the_position_a_reader_of_the_book_answers_with() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    let databases = Databases::of_the_book(&record, 0, true);
    let followed = databases.followed(Arc::new(NotBegun::new("bor")));
    assert_eq!(followed.heads().get(CONTROL), None);
    databases.silent.store(false, Ordering::SeqCst);
    followed.begin().unwrap();
    assert_eq!(followed.heads().get(CONTROL), Some(&40));
}

/// A page of P0 under a later token brings a look at the rows while P1's
/// database is silent. P1's row, lost behind that token meanwhile, is asked
/// for again: no page and no answer of the writer says its token moved.
#[tokio::test(flavor = "multi_thread")]
async fn a_row_a_pages_look_did_not_read_is_asked_for_again() {
    let record = Record::of(&[("P0", 90), ("P1", 90)]);
    let databases = Databases::of(&record, false);
    *databases.token.lock().unwrap() = (1, 5);
    let (bus, followed, _) = started("member-test-row-unread", &databases).await;
    let stands = |partition: &str| {
        let asked = [partition.to_string()];
        followed
            .heads_under_tokens(&asked)
            .map(|at| at[partition].to_string())
            .ok()
    };
    tokio::time::sleep(Duration::from_millis(1_500)).await;

    databases.silent.store(true, Ordering::SeqCst);
    *databases.token.lock().unwrap() = (1, 6);
    record.head("P0", 91);
    let page = Change {
        epoch: 6,
        ..record.change("P0", 91)
    };
    meridian_changes::publish(&bus, "book", 90, &[page]);
    let at = |sequence| {
        let head = Head {
            generation: 1,
            epoch: 6,
            sequence,
            ..Head::default()
        };
        Some(head.to_string())
    };
    until("P0 held from its row", || stands("P0") == at(91)).await;
    record.head("P1", 85);
    databases.silent.store(false, Ordering::SeqCst);
    until("P1 held from its row", || stands("P1") == at(85)).await;
}

/// P0's page under a later generation has the tail subscribed to again, and
/// P2's page, buffered, goes with the old one, while the database of a third
/// is silent. The rows that were read find it, once for that tail; the
/// member is unready until the silent database's are read too.
#[tokio::test(flavor = "multi_thread")]
async fn a_page_lost_with_the_tail_is_read_beside_a_silent_database() {
    let record = Record::of(&[("P0", 90), ("P1", 90), ("P2", 90)]);
    let databases = Databases::of(&record, false);
    *databases.token.lock().unwrap() = (1, 5);
    *databases.beside.lock().unwrap() = Some((1, 5));
    let (bus, followed, _) = started("member-test-remade-silent", &databases).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    until("ready", ready).await;

    databases.silent.store(true, Ordering::SeqCst);
    *databases.token.lock().unwrap() = (2, 6);
    let written = |partition: &str, epoch| Change {
        epoch,
        ..record.change(partition, 91)
    };
    let (publishes, wrote, lost) = (bus.clone(), record.clone(), written("P2", 5));
    *databases.then.lock().unwrap() = Some(Box::new(move || {
        wrote.head("P2", 91);
        meridian_changes::publish(&publishes, "book", 90, &[lost]);
    }));
    record.head("P0", 91);
    meridian_changes::publish(&bus, "book", 90, &[written("P0", 6)]);
    until("P2 read to its head", || {
        followed.heads().get("P2") == Some(&91)
    })
    .await;

    until("unready, past its bound", || !ready()).await;
    let asked = databases.asked.load(Ordering::SeqCst);
    let began = Instant::now();
    while began.elapsed() < Duration::from_secs(3) {
        assert!(!ready(), "ready, a database's rows unread");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let looks = databases.asked.load(Ordering::SeqCst) - asked;
    assert!((2..=4).contains(&looks), "a look a tick alone: {looks}");

    databases.silent.store(false, Ordering::SeqCst);
    until("ready", ready).await;
    assert_eq!(followed.heads().get("P1"), Some(&90));
}
