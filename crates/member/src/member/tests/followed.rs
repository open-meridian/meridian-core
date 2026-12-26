//! A reader of a store in two databases, one of them silent as it starts or
//! as it reconciles (M2 6.2): P0 is in database 0, P1 in database 1.

use meridian_bus::read_after::Position;
use meridian_changes::not_begun::{heads_answering, Answered, NotBegun};

use meridian_changes::CONTROL;

use super::*;

type Then = Box<dyn FnOnce() + Send>;

/// The record's two databases, as a reader's look reads them.
struct Databases {
    record: Arc<Record>,
    /// Which one falls silent.
    which: u32,
    silent: AtomicBool,
    asked: AtomicU64,
    /// Done once, after the next look read the heads and before it has them.
    then: Mutex<Option<Then>>,
}

impl Databases {
    fn of(record: &Arc<Record>, silent: bool) -> Arc<Self> {
        Self::with(record, 1, silent)
    }

    fn with(record: &Arc<Record>, which: u32, silent: bool) -> Arc<Self> {
        Arc::new(Self {
            record: Arc::clone(record),
            which,
            silent: AtomicBool::new(silent),
            asked: AtomicU64::new(0),
            then: Mutex::default(),
        })
    }

    fn read(&self) -> Result<Answered, String> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let named = [("P0".to_string(), Some(0)), ("P1".to_string(), Some(1))].into();
        let every = self.record.shape.lock().unwrap().heads.clone();
        let answered = heads_answering(&named, 2, |database| {
            if database == self.which && self.silent.load(Ordering::SeqCst) {
                return Err("no route to it".into());
            }
            let its = format!("P{database}");
            let mut held = every.clone();
            held.retain(|item, _| *item == its || (database == 0 && item == CONTROL));
            Ok(held)
        });
        if let Some(then) = self.then.lock().unwrap().take() {
            then();
        }
        answered
    }
}

/// A reader of `databases`, ready while its lag is under a second.
async fn started(
    name: &str,
    databases: &Arc<Databases>,
) -> (Arc<Bus>, Arc<Followed>, Arc<Applied>) {
    let bus = Arc::new(Bus::single(
        name,
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    let record = &databases.record;
    meridian_changes::serve(&bus, record.domain(), record.clone());
    let read = Arc::clone(databases);
    let left = Arc::new(NotBegun::new("bor"));
    let followed = Followed::from_answering(move || read.read(), left).unwrap();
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
    let following = Following {
        followed: Followed::from_answering(read, Arc::clone(&left)).unwrap(),
        apply: Arc::new(Applied::default()),
        primary: record.primary(),
    };
    assert!(left.is_empty());
    placed.store(true, Ordering::SeqCst);
    let (mut at, mut gaps) = (following.followed.heads(), HashMap::new());
    let (heads, whole) = following.heads("book", &mut at, &mut gaps).await.unwrap();
    assert!(whole && heads == [("P0".to_string(), 2)].into());
    assert!(left.refuses("P1").is_some());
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

/// Its head is the begin's alone: a reply's watermarks name `control` only
/// once a page of it is applied, as a reader started whole names it.
#[test]
fn controls_head_is_in_no_position_a_reader_answers_with() {
    let record = Record::of(&[("P0", 2), ("P1", 15), (CONTROL, 40)]);
    for which in [0, 1] {
        let databases = Databases::with(&record, which, true);
        let read = Arc::clone(&databases);
        let left = Arc::new(NotBegun::new("book"));
        let followed = Followed::from_answering(move || read.read(), Arc::clone(&left)).unwrap();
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
