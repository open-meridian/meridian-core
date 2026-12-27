//! What a read waits for of the ownership record: nothing where the map it
//! holds has the datasets, one look in time where it lacks some, however
//! many those are and whatever the record's server does.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc;

use super::super::identity;
use super::super::moves::{item, mover_of, now, opener, record_of};
use super::super::reads::{moved_away, reader};
use super::super::split::{seat_taken, seeded, taken_over, wired, Held};
use super::*;
use meridian_changes::seat::{Retake, Taken, CONTROL_SILENT};
use meridian_changes::timeline::NOT_GOOD_HERE;
use meridian_lake::partition_moves::{Asked, Ended, Mover, OpenRecord, Settings};

/// The record behind a server that can stop answering: it takes sessions
/// then and says nothing to them.
pub(super) struct Record {
    pub(super) open: Arc<OpenRecord>,
    /// The session from which on it says nothing.
    silent_from: Arc<AtomicUsize>,
    opened: Arc<AtomicUsize>,
    _server: std::net::TcpListener,
}

impl Record {
    pub(super) fn behind(record: &Scratch) -> Record {
        let server = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = server.local_addr().unwrap().port();
        let silent_from = Arc::new(AtomicUsize::new(usize::MAX));
        let opened = Arc::<AtomicUsize>::default();
        let (from, counted, answers) = (silent_from.clone(), opened.clone(), opener(record));
        let open = move || {
            if counted.fetch_add(1, Ordering::SeqCst) < from.load(Ordering::SeqCst) {
                return answers();
            }
            let url = format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable");
            postgres::Client::connect(&url, postgres::NoTls).map_err(|failed| failed.to_string())
        };
        Record {
            open: Arc::new(open),
            silent_from,
            opened,
            _server: server,
        }
    }

    pub(super) fn opened(&self) -> usize {
        self.opened.load(Ordering::SeqCst)
    }

    /// Silent once `more` sessions more were answered.
    pub(super) fn hangs_after(&self, more: usize) {
        self.silent_from
            .store(self.opened() + more, Ordering::SeqCst);
    }

    pub(super) fn answers(&self) {
        self.silent_from.store(usize::MAX, Ordering::SeqCst);
    }
}

/// What `act` answers, made on a thread of its own: it has to within 5 s.
pub(super) fn in_time<T: Send + 'static>(act: impl FnOnce() -> T + Send + 'static) -> T {
    let (said, answered) = mpsc::channel();
    std::thread::spawn(move || said.send(act()));
    answered
        .recv_timeout(Duration::from_secs(5))
        .expect("answered in time, the record never answering")
}

/// A read of a dataset the map lacks asks the record, and one that takes the
/// session and never answers held it, and every read after it, for as long
/// as the server did. Each is refused in time, those asking during a look
/// with it; a read the map holds waits for none; and the record answering
/// again, the next read is served.
#[test]
fn a_record_that_never_answers_refuses_a_read_in_time_and_holds_no_other() {
    let (a, record, _mover, seated) = moved_away("lake-record-hangs");
    let record = Record::behind(&record);
    let reader = Arc::new(reader(&a, record.open.clone(), &seated));
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    let before = record.opened();
    record.hangs_after(0);
    let (said, answered) = mpsc::channel();
    let ask = || {
        let (reader, low, said) = (reader.clone(), a.low.clone(), said.clone());
        std::thread::spawn(move || {
            let read = latest_keys(&reader, "lake-record-never-written", &low);
            let _ = said.send(read.map_err(|failed| failed.to_string()));
        });
    };
    ask();
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while record.opened() == before && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(2));
    }
    (0..3).for_each(|_| ask());
    let held = latest_keys(&reader, &a.dataset, &a.low);
    assert_eq!(held.unwrap(), ["l0"], "the map holds it");
    for _ in 0..4 {
        let refused = answered
            .recv_timeout(Duration::from_secs(5))
            .expect("answered in time, the record never answering")
            .expect_err("no map says where it is");
        assert!(refused.contains(CONTROL_SILENT), "{refused}");
        assert!(refused.contains("ask again"), "{refused}");
    }
    assert_eq!(record.opened() - before, 1, "one look, shared");
    record.answers();
    let none = latest_keys(&reader, "lake-record-never-written", &a.low);
    assert_eq!(none.expect("the record answers"), [""; 0]);
}

/// What a read is marked at is the heads of every dataset it may choose
/// from. Those the map lacks were each looked for in the record, a session
/// each, and once more with their heads: they are looked for together,
/// once. The record silent, that one look refuses them and no other.
#[test]
fn the_heads_of_datasets_never_written_cost_one_look_at_the_record() {
    let (a, record, _mover, seated) = moved_away("lake-record-once");
    let record = Record::behind(&record);
    let reader = reader(&a, record.open.clone(), &seated);
    let written = std::slice::from_ref(&a.dataset);
    let head = reader.heads_apart(written).0;
    assert!(head.contains_key(&a.dataset), "{head:?}");
    let never: Vec<String> = (0..5).map(|n| format!("lake-never-{n}")).collect();
    let of = [written, &never[..]].concat();
    let before = record.opened();
    assert_eq!(reader.heads_apart(&of), (head.clone(), BTreeMap::new()));
    assert_eq!(record.opened() - before, 1, "sessions of the record");
    record.hangs_after(0);
    let (heads, unread) = reader.heads_apart(&of);
    assert_eq!(heads, head, "the map holds it");
    assert_eq!(unread.keys().cloned().collect::<Vec<_>>(), never);
    let silent = |why: &String| why.contains(CONTROL_SILENT);
    assert!(unread.values().all(silent), "{unread:?}");
    assert_eq!(record.opened() - before, 2, "sessions of the record");
}

/// A split asks the record for its range's row, and a write for a split its
/// writer still owes there: a record that never answers refuses the first
/// in time, nothing split, and holds the second no longer, the split owed.
#[test]
fn a_split_and_a_write_that_owes_one_wait_in_time_for_a_record_that_never_answers() {
    use meridian_changes::moves::points;
    let (url, zero, _one) = super::super::moved_in::two_groups("lake-record-split");
    let dataset = super::super::moved_in::written_by(&zero, 0, "hangs");
    zero.pin_owners().unwrap();
    let kept = seeded("lake_record_split", 2, &[&dataset]);
    let (record, held) = (Record::behind(&kept), Held::default());
    wired(&zero, record.open.clone(), &held);
    taken_over(&zero, &kept, (0, 2), "lake-0_a1", Some(&held));
    let split = || {
        let (zero, dataset) = (zero.clone(), dataset.clone());
        move || zero.split_partition(&dataset, "tests", "a test", 1_500)
    };
    record.hangs_after(0);
    let refused = in_time(split()).expect_err("its row is not read");
    assert!(refused.to_string().contains(CONTROL_SILENT), "{refused}");
    let state = super::super::moves::range_row(&url, &dataset).3;
    assert_eq!(state, "open", "nothing split");
    record.answers();
    let stopped = Arc::new(|_: &str| Err("a test's writer stopped here".into()));
    points::arm("lake.split.committed", &dataset, stopped);
    let owed = split()();
    points::disarm("lake.split.committed", &dataset);
    owed.expect("split in the store");
    let before = record.opened();
    record.hangs_after(0);
    let row = trade(&dataset, "owes", "BTC-USD", 20);
    let write = move || zero.record(&dataset, vec![row], 2_000).map(|_| ());
    in_time(write).expect("no write is refused for it");
    assert!(record.opened() > before, "the record was asked");
}

/// A sweep asks the record of each range the count would move, under the
/// lock every move takes. Its list answered and nothing after it, the
/// sweep ends in time, nothing moved.
#[test]
fn a_sweep_whose_record_never_answers_of_a_range_ends_in_time() {
    let lake = Lake::new();
    let datasets: Vec<String> = (0..3)
        .map(|n| lake.standing_in(1, &format!("hangs{n}")).0)
        .collect();
    let named: Vec<&str> = datasets.iter().map(String::as_str).collect();
    let kept = seeded("lake_record_hangs_sweep", 2, &named);
    let record = Record::behind(&kept);
    let (stores, _member) = lake.fresh();
    let groups = Groups::new(0, 2).unwrap();
    let mover = Mover::new(stores, groups, Settings::default(), Arc::new(SystemClock))
        .through_record(record.open.clone(), mover_of(&kept));
    record.hangs_after(1);
    let ended = in_time(move || mover.sweep());
    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(record.opened(), 2, "the list, and one range");
}

/// The list a sweep begins with is read under the same lock: the record
/// silent from the first, the sweep ends in time too, and the next move is
/// made.
#[test]
fn a_sweep_whose_record_never_answers_its_list_holds_no_move() {
    let (a, record, _mover, seated) = moved_away("lake-record-hangs-list");
    let record = Record::behind(&record);
    let mover = Arc::new(a.mover().through_record(record.open.clone(), seated));
    record.hangs_after(0);
    let sweeps = mover.clone();
    let ended = in_time(move || sweeps.sweep());
    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(record.opened(), 1, "the list");
    record.answers();
    let home = in_time(move || mover.run(&a.dataset, 0, &Asked::default()));
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
}

/// Each listing of `record`'s items `seconds` longer than it was: one is
/// longer than a record that says nothing is waited for.
fn lists_slowly(record: &Scratch, seconds: u32) {
    postgres::Client::connect(record, postgres::NoTls)
        .unwrap()
        .batch_execute(&format!(
            "ALTER FUNCTION ownership_list_items(text, integer) RENAME TO listed_at_once;
             DO $do$ BEGIN EXECUTE format(
                 'CREATE FUNCTION ownership_list_items(text, integer) RETURNS %s LANGUAGE plpgsql
                  AS $$BEGIN PERFORM pg_sleep({seconds});
                       RETURN QUERY SELECT * FROM listed_at_once($1, $2); END$$',
                 pg_get_function_result('listed_at_once'::regproc)); END $do$",
        ))
        .unwrap();
}

/// A record that answers and takes longer to list the lake's items than a
/// silent one is waited for is given the time: given up on, each look would
/// begin the listing again and refuse every read that needs the map.
#[test]
fn a_record_slow_to_list_is_waited_for_at_the_first_look() {
    let (a, record, _mover, seated) = moved_away("lake-record-slow");
    lists_slowly(&record, 1);
    let reader = reader(&a, opener(&record), &seated);
    let read = latest_keys(&reader, &a.dataset, &a.low);
    assert_eq!(read.expect("the first listing"), ["l0"]);
}

/// The same of a map held: any change of the lake's lists its items again.
/// Given up on, the map stays as it was, and so does what the next look
/// has to list.
#[test]
fn a_record_slow_to_list_is_waited_for_at_a_change_of_the_lakes() {
    let (a, record, mover, seated) = moved_away("lake-record-slow-change");
    let reader = reader(&a, opener(&record), &seated);
    let read = |dataset: &str| latest_keys(&reader, dataset, &a.low);
    assert_eq!(read(&a.dataset).unwrap(), ["l0"]);
    lists_slowly(&record, 1);
    let home = mover.run(&a.dataset, 0, &Asked::default());
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
    let first = read(&a.dataset).map_err(|failed| failed.to_string());
    let second = read(&a.dataset).map_err(|failed| failed.to_string());
    assert_eq!(second, Ok(vec!["l0".to_string()]), "after {first:?}");
    assert_eq!(read("lake-record-never-written").unwrap(), [""; 0]);
}

/// The feed is every store's, and a look at it reads a thousand changes at
/// a time: a range moved behind a thousand of others' is found by the one
/// look its read makes.
#[test]
fn a_range_moved_behind_a_thousand_changes_of_others_is_read_at_once() {
    let (a, record, mover, seated) = moved_away("lake-record-behind");
    let reader = reader(&a, opener(&record), &seated);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    let mut others = postgres::Client::connect(&record, postgres::NoTls).unwrap();
    others
        .batch_execute("SELECT ownership_seed_seat('bor', 1, 0, 1)")
        .unwrap();
    for n in 0..1_001 {
        let item = meridian_changes::assignment::Item {
            store: "bor".into(),
            item: format!("0000-{n:04x}"),
        };
        meridian_changes::assignment::seed(&mut others, &item, 0, 0, 1).unwrap();
    }
    let home = mover.run(&a.dataset, 0, &Asked::default());
    assert!(matches!(home, Ok(Ended::Moved(_))), "{home:?}");
    let read = latest_keys(&reader, &a.dataset, &a.low);
    assert_eq!(read.expect("one read"), ["l0"]);
}

/// One that answers and does not end its listing is given up on 5 s after
/// it was asked, in all, and named silent.
#[test]
fn a_record_that_never_ends_its_listing_refuses_a_read_in_five_seconds() {
    let (a, record, _mover, seated) = moved_away("lake-record-endless");
    let reader = reader(&a, opener(&record), &seated);
    assert_eq!(latest_keys(&reader, &a.dataset, &a.low).unwrap(), ["l0"]);
    lists_slowly(&record, 9);
    // A change of the lake's: a seat taken.
    mover_of(&record);
    let began = std::time::Instant::now();
    let refused = latest_keys(&reader, "lake-record-never-written", &a.low);
    let waited = began.elapsed();
    let refused = refused.expect_err("not listed").to_string();
    assert!(refused.contains(CONTROL_SILENT), "{refused}");
    let five = Duration::from_secs(5);
    assert!(
        five <= waited && waited < five + Duration::from_secs(2),
        "{waited:?}"
    );
    // The listing given up on holds the record past this test's end.
    record.drop_now();
}

/// Writer group 1's store of the lake's database 0, away from the group's
/// home, database 1, which holds a dataset of its at three rows: both
/// placing through a record that has not been followed yet
/// ([`PostgresStore::look_out_of_reach`]).
struct Away {
    lake: Lake,
    record: Scratch,
    /// The record takes no session while set.
    unread: Arc<AtomicBool>,
    stores: Vec<Arc<PostgresStore>>,
    /// Its databases linked, and its writes' router.
    member: Spread,
    held: Held,
    dataset: String,
    subject: String,
}

impl Away {
    /// The dataset in the record in database `placed`, one row of it in
    /// database 0 where `began`, and database 0's store taken over. Its seat
    /// is taken again as `component`'s.
    fn of(component: &'static str, began: bool, placed: u32) -> Away {
        let away = Away::recorded(component, began, |dataset| {
            record_of(component, dataset, 2, (1, placed))
        });
        let (store, held) = (&away.stores[0], Some(&away.held));
        taken_over(store, &away.record, (1, 2), "lake-1", held);
        store.follow_timeline().unwrap();
        away
    }

    /// The same with the record `recorded` makes for the dataset, and
    /// nothing taken over.
    fn recorded(
        component: &'static str,
        began: bool,
        recorded: impl FnOnce(&str) -> Scratch,
    ) -> Away {
        let lake = Lake::new();
        let groups = Groups::new(1, 2).unwrap();
        let dataset = (0..)
            .map(|n| unique(&format!("coinbase-1:{component}{n}")))
            .find(|dataset| owner(dataset, 2) == 1)
            .unwrap();
        let subject = unique("LCL-BTC");
        for (d, held) in [(1, 1..4), (0, 1..1 + i64::from(began))] {
            let before = PostgresStore::connect(&lake.urls[d], 1)
                .unwrap()
                .with_groups(groups);
            before.adopt().unwrap();
            for n in held {
                before
                    .record(&dataset, vec![day(&dataset, &subject, n)], 1_000 + n)
                    .unwrap();
            }
        }
        let record = recorded(&dataset);
        let unread = Arc::<AtomicBool>::default();
        let (silent, answers) = (Arc::clone(&unread), opener(&record));
        let open: Arc<OpenRecord> = Arc::new(move || match silent.load(Ordering::SeqCst) {
            true => Err("connection refused".into()),
            false => answers(),
        });
        let held = Held::default();
        // A pool of one, as `identity`'s: a connection opened after a
        // failover looks before the write it carries.
        let stores: Vec<_> = (0..2)
            .map(|d| {
                let url = &lake.urls[d as usize];
                let joined = if url.contains('?') { '&' } else { '?' };
                let bounded = format!("{url}{joined}options=-c%20statement_timeout%3D1000");
                let store = PostgresStore::connect(&bounded, 1)
                    .unwrap()
                    .with_groups(groups)
                    .with_databases(2)
                    .in_database(d)
                    .retaking_as(component);
                wired(&store, Arc::clone(&open), &held);
                Arc::new(store)
            })
            .collect();
        let member = Spread::new(stores.clone(), groups);
        Away {
            lake,
            record,
            unread,
            stores,
            member,
            held,
            dataset,
            subject,
        }
    }

    /// The refusal of a write to the dataset in database 0.
    fn refused(&self, n: i64) -> StoreError {
        let rows = vec![day(&self.dataset, &self.subject, n)];
        let answered = self.stores[0].record(&self.dataset, rows, 1_000 + n);
        answered.expect_err("the home holds the dataset further on")
    }

    /// The dataset's rows in each database.
    fn rows(&self) -> [i64; 2] {
        [0, 1].map(|d| self.lake.rows(d, &self.dataset))
    }
}

/// A store away from its group's home, the home silent and the record never
/// followed: the home's silence says nothing of a dataset not begun here,
/// and the record answers of it, or refuses it by its own silence. No head
/// of it is made here.
#[test]
fn a_dataset_the_record_places_at_a_silent_home_is_never_begun_away() {
    let away = Away::of("away-first", false, 1);
    let silence = away.lake.silent(1);
    away.unread.store(true, Ordering::SeqCst);
    let unread = away.refused(4);
    assert!(matches!(unread, StoreError::RecordUnread(_)), "{unread:?}");
    away.unread.store(false, Ordering::SeqCst);
    let words = away.refused(4).to_string();
    assert!(
        words.contains("cannot be begun in the lake's database 0")
            && words.contains("places it in database 1"),
        "{words}"
    );
    drop(silence);
    assert_eq!(away.lake.heads(0, &away.dataset), 0, "no head made here");
    assert_eq!(away.rows(), [0, 3]);
}

/// The same of a dataset with a head here below the writer's token, which
/// its take left as it was.
#[test]
fn a_head_below_the_token_is_never_written_away_from_a_silent_home() {
    let away = Away::of("away-below", true, 1);
    let silence = away.lake.silent(1);
    away.unread.store(true, Ordering::SeqCst);
    let unread = away.refused(4);
    assert!(matches!(unread, StoreError::RecordUnread(_)), "{unread:?}");
    assert_eq!(away.rows(), [1, 3]);
    away.unread.store(false, Ordering::SeqCst);
    let refused = away.refused(4);
    let words = refused.to_string();
    assert!(
        matches!(refused, StoreError::Unavailable(_)) && words.contains("database 1"),
        "{words}"
    );
    drop(silence);
    assert_eq!(away.rows(), [1, 3]);
}

/// The same of a head at the writer's token: raised here, moved home since,
/// and its row brought back open by a failover that lost the let-go. The
/// token is not good on the new timeline, and the look that would raise it
/// again asks the record first: silent, nothing is raised; answered, the
/// dataset is held here unserved.
#[test]
fn a_head_a_failover_brought_back_at_the_token_is_never_written_away_from_a_silent_home() {
    let component = "away-reopened";
    let away = Away::of(component, true, 0);
    let by = mover_of(&away.record)().unwrap();
    let set = |change| {
        assignment::set(
            &Default::default(),
            &opener(&away.record),
            &item(&away.dataset),
            &change,
            &by,
        )
        .unwrap()
    };
    set(assignment::Change::Intent {
        read: now(&away.record, &away.dataset),
        to: (1, 1),
        why: "a test's move home".into(),
    });
    set(assignment::Change::Switch {
        read: now(&away.record, &away.dataset),
        kind: assignment::Moved::Partition,
        closed_sequence: 1,
    });
    // The seat taken again names no item, so the look itself has to ask of
    // the dataset.
    let record = away.record.clone();
    let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
        let seat = Seat {
            store: "lake".into(),
            writer_group: 1,
            writer_groups: 2,
        };
        let why = "a test's failover";
        let taken = meridian_changes::seat::take_items(&*opener(&record), &seat, "lake-1", why)
            .map_err(|failed| failed.to_string())?;
        Ok(Taken {
            token: taken.token,
            items: Vec::new(),
        })
    });
    meridian_changes::seat::retake_through(component, retake);
    let mut admin = postgres::Client::connect(&away.lake.urls[0], postgres::NoTls).unwrap();
    identity::failed_over(&away.stores[0], &mut admin);
    let silence = away.lake.silent(1);
    away.unread.store(true, Ordering::SeqCst);

    let words = away.refused(4).to_string();
    assert!(words.contains(NOT_GOOD_HERE), "{words}");
    assert_eq!(away.rows(), [1, 3]);
    let words = away.refused(4).to_string();
    assert!(words.contains("nothing is raised"), "{words}");
    assert_eq!(away.rows(), [1, 3]);
    away.unread.store(false, Ordering::SeqCst);
    let words = away.refused(4).to_string();
    assert!(
        words.contains("places it in") && words.contains("database 1"),
        "{words}"
    );
    drop(silence);
    assert_eq!(away.rows(), [1, 3]);
    // The retake kept for this process holds the record past this test's end.
    away.record.drop_now();
}

/// An open range the record holds no row of is raised here unasked, so this
/// store alone would write it. The member's router refuses its write, to be
/// sent again, while the home does not say how far on it holds the range,
/// and sends it home once it does. Database 0 is raised at all for another
/// dataset of the group's, which the record places there.
#[test]
fn a_range_the_record_holds_no_row_of_is_never_written_away_from_a_silent_home() {
    let component = "away-no-row";
    let away = Away::recorded(component, true, |_| {
        let another = unique("coinbase-1:placed-away");
        record_of(component, &another, 2, (1, 0))
    });
    let by = seat_taken(&away.record, (1, 2), "lake-1", Some(&away.held));
    away.member.take_over(&by).unwrap();
    let mut asked = postgres::Client::connect(&away.record, postgres::NoTls).unwrap();
    let recorded = assignment::now(&mut asked, &item(&away.dataset)).unwrap();
    assert_eq!(recorded, None, "the record holds no row of it");
    let silence = away.lake.silent(1);
    let refused = write(&away.member, &away.dataset, &away.subject, 4);
    drop(silence);
    assert_eq!(away.rows(), [1, 3], "{refused:?}");
    let refused = refused.expect_err("its home may hold it further on");
    let words = refused.to_string();
    assert!(
        matches!(refused, StoreError::Unavailable(_))
            && words.contains("is written is not known")
            && words.contains("lake database 1"),
        "{words}"
    );
    write(&away.member, &away.dataset, &away.subject, 4).expect("the home answers");
    assert_eq!(away.rows(), [1, 4], "written at its home alone");
}
