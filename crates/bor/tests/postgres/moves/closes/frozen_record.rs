//! M2 2.3, 4.2, 6.1: the record silent on a change's session, as a control
//! database that took the call and answers nothing. The change is given up
//! on in time as not known, whether it landed or not, and the next move is
//! not held.

use super::not_known::{intent, mover_opened_by, mover_set, not_known};
use super::*;
use meridian_changes::scratch::unanswered::Frozen;
use meridian_changes::seat::CONTROL_SILENT;

/// A change's time and its read-back's, 5.75 s, with room for a few reads
/// of the record after it, 750 ms each.
const IN_TIME: std::time::Duration = std::time::Duration::from_secs(12);

/// What `act` says, in time.
fn in_time(act: impl FnOnce() -> String + Send + 'static) -> String {
    let (say, said) = std::sync::mpsc::channel();
    std::thread::spawn(move || say.send(super::looks::said_by(act)));
    said.recv_timeout(IN_TIME).expect("held by a silent record")
}

/// `partition` moved, the record silent from `function` on; then, the
/// record answering again, undone or finished by the next sweep.
fn frozen(tag: &str, function: &str, settings: Settings, landed: bool) {
    let m = written_in_the_first(tag, 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let frozen = Frozen::at(&record, function);
    let mover = Arc::new(mover_set(&m, frozen.open(), by.clone(), settings));
    let run = |mover: &Arc<Mover>| {
        let (mover, partition) = (Arc::clone(mover), partition.clone());
        in_time(move || format!("{:?}", mover.run(&partition, 1, &Asked::default())))
    };
    not_known(&run(&mover));
    // The lock every move takes is let go of: refused as the record is
    // silent, and in time.
    assert!(run(&mover).contains(CONTROL_SILENT));
    frozen.answers();
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (u32::from(landed), None));
}

#[test]
fn a_moves_intent_on_a_frozen_record_is_not_known_and_holds_no_move() {
    frozen(
        "bor_frozen_intent",
        "ownership_move_intent",
        Settings::default(),
        false,
    );
}

#[test]
fn a_moves_switch_on_a_frozen_record_is_not_known_and_holds_no_move() {
    frozen(
        "bor_frozen_switch",
        "ownership_move_switch",
        Settings::default(),
        true,
    );
}

#[test]
fn a_moves_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let differ = std::env::temp_dir().join(unique("bor-frozen-digest"));
    std::fs::write(&differ, "differ").unwrap();
    let settings = Settings {
        digest_file: Some(differ.clone()),
        ..Default::default()
    };
    frozen("bor_frozen_abort", "ownership_move_abort", settings, false);
    let _ = std::fs::remove_file(&differ);
}

/// The sweep's own abort holds the lock every move takes, no longer.
#[test]
fn a_sweeps_abort_on_a_frozen_record_is_not_known_and_holds_no_move() {
    let m = written_in_the_first("bor_frozen_undo", 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    intent(&record, &partition, (1, 1), &by);
    let frozen = Frozen::at(&record, "ownership_move_abort");
    let mover = mover_opened_by(&m, frozen.open(), by.clone());
    not_known(&in_time(move || format!("{:?}", mover.finish_or_undo())));
    frozen.answers();
    m.sweep("bor-0-last");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
}

/// The product's loop run over `mover`, as the book's binary runs it, its
/// moves by hand asked over `bus`: what each sweep says it left standing, and
/// did.
struct Looping {
    runtime: tokio::runtime::Runtime,
    bus: Arc<Bus>,
    said: std::sync::mpsc::Receiver<(Option<usize>, String)>,
}

const A_MINUTE: std::time::Duration = std::time::Duration::from_secs(60);

impl Looping {
    fn over(tag: &str, m: &MovedAcross, mover: Mover) -> Self {
        let (mover, store) = (Arc::new(mover), Arc::clone(&m.stores[0]));
        let bus = Arc::new(Bus::single(
            tag,
            Arc::new(MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        ));
        let serving: Arc<dyn Store> = store.clone();
        meridian_bor::partition_moves::serve(&bus, &serving, &mover);
        let (say, said) = std::sync::mpsc::channel();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let hold = std::time::Duration::from_secs(meridian_changes::moves::HOLD_SECONDS);
        let (on, wake) = (Arc::clone(&bus), mover.wake());
        let looks = meridian_changes::moves::looks::sweep_forever(hold, wake, move || {
            let swept = meridian_bor::partition_moves::look(&on, store.as_ref(), &mover);
            let _ = say.send((swept.standing, format!("{swept:?}")));
            swept.standing
        });
        runtime.spawn(looks);
        Self { runtime, bus, said }
    }

    /// The next sweep's, waited for through a minute's wait.
    fn swept(&self) -> (Option<usize>, String) {
        self.said.recv_timeout(A_MINUTE * 2).expect("swept")
    }

    /// The sweep that leaves none standing, and how long after `since` it
    /// ended.
    fn none_left(&self, since: std::time::Instant) -> (String, std::time::Duration) {
        loop {
            let (standing, said) = self.swept();
            if standing == Some(0) {
                return (said, since.elapsed());
            }
        }
    }
}

/// A live mover's move toward the count, the record silent from its switch
/// on, its source let go: the sweep that ran it says it left one standing,
/// and the loop finishes it within a few seconds of the record's answering.
#[test]
fn a_live_movers_move_left_by_a_silent_record_is_finished_as_it_answers() {
    left_by_the_sweep("bor_frozen_live", 0);
}

/// The record silent at the sweep after it too, two writer groups' partitions
/// to ask it of: still within the hold, as that sweep asks it once.
#[test]
fn a_record_silent_at_the_second_sweep_too_keeps_the_next_one_soon() {
    left_by_the_sweep("bor_frozen_again", 1);
}

/// A move the sweep ran, left standing, the record silent for `more` sweeps
/// after it: finished within the hold of its answering.
fn left_by_the_sweep(tag: &str, more: usize) {
    let (m, _) = super::takes::opened_and_written(tag);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let frozen = Frozen::at(&record, "ownership_move_switch");
    let mover = mover_set(&m, frozen.open(), by, Settings::default());
    let looping = Looping::over(tag, &m, mover);
    let first = looping.swept();
    assert_eq!(first.0, Some(1), "{first:?}");
    let row = now(&record, &partition);
    assert!(row.moving_to.is_some(), "{row:?}");
    assert_eq!(head(&m.urls[1], &partition).3, "let-go");
    for _ in 0..more {
        let silent = looping.swept();
        assert_eq!(silent.0, None, "{silent:?}");
    }
    frozen.answers();
    let (next, took) = looping.none_left(std::time::Instant::now());
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None), "{next}");
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
}

/// A move asked by hand in the minute's wait, the record silent from its
/// switch on, its source let go: the thread that ran it wakes the sweep,
/// and the loop ends the move within the hold of the record's answering.
#[test]
fn a_move_by_hand_left_by_a_silent_record_is_ended_as_it_answers() {
    use meridian_bor::partition_moves::MOVE_PARTITION;
    let tag = "bor_frozen_by_hand";
    let m = written_in_the_first(tag, 2);
    let (record, partition) = (m.record.clone(), m.partition.clone());
    let by = mover_of(&record);
    super::super::movers::take_raised(&m.stores, &record, &by);
    let frozen = Frozen::at(&record, "ownership_move_switch");
    let mover = mover_set(&m, frozen.open(), by, Settings::default());
    let looping = Looping::over(tag, &m, mover);
    let first = looping.swept();
    assert_eq!(first.0, Some(0), "{first:?}");
    let request = MoveBookPartitionRequest {
        partition: partition.clone(),
        target_group: 1,
        reason: "group 0 is being serviced".into(),
    };
    let asked = send(&looping.bus, MOVE_PARTITION, &request, Some(PERSON));
    looping.runtime.block_on(asked).expect("the move is begun");
    // Woken as the move ended, the record silent still.
    let woken = looping.swept();
    assert_eq!(woken.0, None, "{woken:?}");
    let row = now(&record, &partition);
    assert!(row.moving_to.is_some(), "{row:?}");
    assert_eq!(head(&m.urls[0], &partition).3, "let-go");
    frozen.answers();
    let (next, took) = looping.none_left(std::time::Instant::now());
    let row = now(&record, &partition);
    assert_eq!(row.moving_to, None, "{next}");
    let hold = std::time::Duration::from_secs(meridian_changes::moves::HOLD_SECONDS);
    assert!(took < hold, "{took:?} {next}");
}

/// With several writer groups, a sweep against a record that does not answer
/// asks it once, and ends within that one ask's wait, not one for each
/// partition.
#[test]
fn a_sweep_asks_a_silent_record_once() {
    use meridian_changes::as_read::ANSWERS_WITHIN;
    use meridian_changes::scratch::silence::Silence;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let tag = "bor_silent_once";
    let m = written_in_the_first(tag, 2);
    let by = mover_of(&m.record);
    super::super::movers::take_raised(&m.stores, &m.record, &by);
    let silence = Silence::before(&m.record);
    let (through, asked) = (silence.through(&m.record), Arc::new(AtomicUsize::new(0)));
    let asks = Arc::clone(&asked);
    let open = move || {
        asks.fetch_add(1, Ordering::SeqCst);
        postgres::Client::connect(&through, postgres::NoTls).map_err(|failed| failed.to_string())
    };
    let mover = mover_opened_by(&m, Arc::new(open), by);
    let bus = Bus::single(
        tag,
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    silence.falls();
    let began = std::time::Instant::now();
    let swept = meridian_bor::partition_moves::look(&bus, m.stores[0].as_ref(), &mover);
    let took = began.elapsed();
    silence.ends();
    assert_eq!(swept.standing, None, "{swept:?}");
    assert_eq!(asked.load(Ordering::SeqCst), 1, "{took:?}");
    assert!(took < ANSWERS_WITHIN * 2, "{took:?}");
}

/// Two of group 0's partitions, in the record's order, each row open and its
/// head let go: each owed its open; and the mover's seat.
fn two_owed_opens(
    tag: &str,
) -> (
    MovedAcross,
    [String; 2],
    meridian_changes::assignment::Mover,
) {
    let m = written_in_the_first(tag, 2);
    let owed = [m.partition.clone(), group_zeros(&m.record, 1)];
    let by = mover_of(&m.record);
    super::super::movers::take_raised(&m.stores, &m.record, &by);
    for partition in &owed {
        super::looks::set(&m.urls[0], partition, "state = 'let-go'");
    }
    (m, owed, by)
}

/// One sweep by `mover`: what it left standing, and all it said.
fn one_sweep(tag: &str, m: &MovedAcross, mover: Mover) -> (Option<usize>, String) {
    let (say, standing) = std::sync::mpsc::channel();
    let (store, bus) = (Arc::clone(&m.stores[0]), a_bus(tag));
    let said = super::looks::said_by(move || {
        let swept = meridian_bor::partition_moves::look(&bus, store.as_ref(), &mover);
        let _ = say.send(swept.standing);
        format!("{swept:?}")
    });
    (standing.recv().expect("swept"), said)
}

fn a_bus(tag: &str) -> Bus {
    Bus::single(
        tag,
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    )
}

/// The record silent from the first of two owed opens on, none seen moving:
/// how many moves stand is not known, never none; and the sweep says once
/// that it stopped asking, and why.
#[test]
fn a_sweep_cut_short_by_a_silent_record_does_not_say_none_stands() {
    let tag = "bor_silent_owed";
    let (m, owed, by) = two_owed_opens(tag);
    let frozen = Frozen::at(&m.record, "ownership_item_now");
    let mover = mover_opened_by(&m, frozen.open(), by);
    let (standing, said) = one_sweep(tag, &m, mover);
    frozen.answers();
    assert_eq!(standing, None, "{said}");
    assert_eq!(
        said.matches("this sweep asks it no more").count(),
        1,
        "{said}"
    );
    for partition in &owed {
        assert_eq!(head(&m.urls[0], partition).3, "let-go");
    }
}

/// Another's lock on the record's row of one partition: what asks for that
/// row is not answered in time, and the record is not silent, so the other
/// partition's owed open is made in the same sweep.
#[test]
fn a_locked_row_of_one_partition_hides_no_other() {
    let tag = "bor_locked_row";
    let (m, [locked, other], by) = two_owed_opens(tag);
    let mut holding = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    let mut held = holding.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_assignment WHERE store = 'bor' AND item = $1 FOR UPDATE",
        &[&locked],
    )
    .unwrap();
    let (standing, said) = one_sweep(tag, &m, mover_opened_by(&m, opener(&m.record), by));
    assert_eq!(head(&m.urls[0], &locked).3, "let-go", "{said}");
    assert_eq!(head(&m.urls[0], &other).3, "open", "{said}");
    assert_eq!(standing, Some(0), "{said}");
}

/// Two of group 0's partitions, the first moving `to` with its head as
/// `state` and its row locked by another, the other owed its open: the sweep
/// leaves the first as it is, told as locked, and makes the other's open,
/// having waited as a read does, not as a change.
fn a_locked_row_of_a_move_hides_no_other(tag: &str, to: (u32, u32), state: &str) {
    use meridian_changes::as_read::{LISTS_WITHIN, ROW_LOCKED};
    let (m, [locked, other], by) = two_owed_opens(tag);
    super::looks::set(&m.urls[0], &locked, &format!("state = '{state}'"));
    intent(&m.record, &locked, to, &by);
    if state == "let-go" {
        // Short of its last move's close: never finished there, undone.
        postgres::Client::connect(&m.record, postgres::NoTls)
            .and_then(|mut record| {
                let closed = "UPDATE ownership_assignment SET closed_sequence = 9999
                               WHERE store = 'bor' AND item = $1";
                record.execute(closed, &[&locked])
            })
            .unwrap();
    }
    let mut holding = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    let mut held = holding.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_assignment WHERE store = 'bor' AND item = $1 FOR UPDATE",
        &[&locked],
    )
    .unwrap();
    let mover = mover_opened_by(&m, opener(&m.record), by);
    let began = std::time::Instant::now();
    let (standing, said) = one_sweep(tag, &m, mover);
    let took = began.elapsed();
    drop(held);
    assert_eq!(head(&m.urls[0], &locked).3, state, "{said}");
    assert!(now(&m.record, &locked).moving_to.is_some(), "{said}");
    assert_eq!(head(&m.urls[0], &other).3, "open", "{took:?} {said}");
    assert!(
        said.contains(ROW_LOCKED) && !said.contains(CONTROL_SILENT),
        "{said}"
    );
    assert_eq!(standing, Some(1), "{said}");
    assert!(took < LISTS_WITHIN, "{took:?} {said}");
}

/// The move's source not let go: undone by the record's abort alone.
#[test]
fn a_locked_row_of_a_move_not_let_go_hides_no_other() {
    a_locked_row_of_a_move_hides_no_other("bor_locked_moving", (1, 1), "open");
}

/// The move let go within its database, and short of its last one's close:
/// undone with no act under its head's lock before the abort.
#[test]
fn a_locked_row_of_a_move_let_go_within_its_database_hides_no_other() {
    a_locked_row_of_a_move_hides_no_other("bor_locked_let_go", (1, 0), "let-go");
}

/// A row locked as the sweep's change of it is under way, and locked still
/// at its read-back: whether the change landed is not known, and the record
/// is not silent, so the other partition's owed open is made.
#[test]
fn a_row_locked_at_a_changes_read_back_hides_no_other() {
    use meridian_changes::as_read::ROW_LOCKED;
    let tag = "bor_locked_read_back";
    let (m, [undone, other], by) = two_owed_opens(tag);
    super::looks::set(&m.urls[0], &undone, "state = 'open'");
    intent(&m.record, &undone, (1, 1), &by);
    let locks = format!(
        "BEGIN; SELECT 1 FROM ownership_assignment WHERE store = 'bor' AND item = '{undone}' \
         FOR UPDATE"
    );
    let (swept, over) = std::sync::mpsc::channel::<()>();
    let lost = meridian_changes::scratch::unanswered::once(
        &m.record,
        "ownership_move_abort",
        move |client| {
            client.batch_execute(&locks).expect("locked");
            let _ = over.recv_timeout(IN_TIME * 2);
            client.batch_execute("ROLLBACK").expect("let go of");
        },
    );
    let (_, said) = one_sweep(tag, &m, mover_opened_by(&m, lost.open(), by));
    drop(swept);
    assert!(
        said.contains("not known whether it landed") && said.contains(ROW_LOCKED),
        "{said}"
    );
    assert_eq!(head(&m.urls[0], &other).3, "open", "{said}");
}

/// A change whose answer is lost and whose read-back answers, its row changed
/// meanwhile: its words name the record's silence, and it is not silent. The partition after
/// it has its owed open made in the same sweep.
#[test]
fn a_change_read_back_is_no_silent_record() {
    let tag = "bor_read_back";
    let (m, [undone, other], by) = two_owed_opens(tag);
    super::looks::set(&m.urls[0], &undone, "state = 'open'");
    intent(&m.record, &undone, (1, 1), &by);
    let a_second = std::time::Duration::from_secs(1);
    let raised = format!(
        "UPDATE ownership_assignment SET epoch = epoch + 1 WHERE store = 'bor' AND item = '{undone}'"
    );
    let lost = meridian_changes::scratch::unanswered::once(
        &m.record,
        "ownership_move_abort",
        move |client| {
            client.batch_execute(&raised).expect("changed");
            // Past the time a change has: given up on, its session open.
            std::thread::sleep(meridian_changes::as_read::LISTS_WITHIN + a_second);
        },
    );
    let (_, said) = one_sweep(tag, &m, mover_opened_by(&m, lost.open(), by));
    assert!(said.contains("has changed since it was read"), "{said}");
    assert!(said.contains(CONTROL_SILENT), "{said}");
    assert_eq!(head(&m.urls[0], &other).3, "open", "{said}");
}

/// Another's lock on writer group 1's seat, which the token of each of its
/// partitions reads: three of them are left as they are, told as locked,
/// and waited for once in all. The partition of group 0 after them in the
/// record's order has its owed open made in the same sweep, which ends
/// within one ask's time and a margin.
#[test]
fn a_locked_seat_of_one_group_is_waited_for_once_in_a_sweep() {
    use meridian_changes::as_read::ANSWERS_WITHIN;
    let tag = "bor_locked_seat";
    let m = written_in_the_first(tag, 2);
    let by = mover_of(&m.record);
    super::super::movers::take_raised(&m.stores, &m.record, &by);
    let ones: Vec<String> = (0..8)
        .map(meridian_bor::store::partition_named)
        .filter(|partition| meridian_changes::groups::owner(partition, 2) == 1)
        .take(3)
        .collect();
    assert!(ones.iter().all(|one| *one < m.partition), "{ones:?}");
    let mut client = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    for one in &ones {
        assignment::seed(&mut client, &item(one), 1, 1, 1).unwrap();
        super::looks::set(&m.urls[1], one, "state = 'let-go'");
    }
    super::looks::set(&m.urls[0], &m.partition, "state = 'let-go'");
    let mut held = client.transaction().unwrap();
    held.query_one(
        "SELECT 1 FROM ownership_seat WHERE store = 'bor' AND writer_group = 1 FOR UPDATE",
        &[],
    )
    .unwrap();
    let mover = mover_opened_by(&m, opener(&m.record), by);
    let began = std::time::Instant::now();
    let (standing, said) = one_sweep(tag, &m, mover);
    let took = began.elapsed();
    assert_eq!(head(&m.urls[0], &m.partition).3, "open", "{said}");
    for one in &ones {
        assert_eq!(head(&m.urls[1], one).3, "let-go", "{said}");
    }
    assert!(
        said.contains(meridian_changes::as_read::ROW_LOCKED),
        "{said}"
    );
    assert!(!said.contains(CONTROL_SILENT), "{said}");
    assert_eq!(standing, Some(0), "{said}");
    assert!(took < ANSWERS_WITHIN * 2, "{took:?} {said}");
}

/// The bound a sweep's read puts on its wait for a locked row is that read's
/// alone, answered or refused: its session, used next by another act, waits
/// for a lock as its server says.
#[test]
fn a_sweeps_read_leaves_its_sessions_lock_timeout_as_the_server_says() {
    use meridian_changes::as_read::{in_one_sweep, in_time, ROW_LOCKED};
    use meridian_changes::seat::{self, Seat};
    let m = written_in_the_first("bor_lock_timeout", 2);
    let waits = |client: &mut postgres::Client| -> String {
        client.query_one("SHOW lock_timeout", &[]).unwrap().get(0)
    };
    let mut holding = postgres::Client::connect(&m.record, postgres::NoTls).unwrap();
    let servers = waits(&mut holding);
    let mut held = holding.transaction().unwrap();
    let (open, of) = (opener(&m.record), item(&m.partition));
    let read = move |refused: bool| {
        let (open, of) = (Arc::clone(&open), of.clone());
        let group_zeros = Seat {
            store: "bor".into(),
            writer_group: 0,
            writer_groups: 2,
        };
        in_time(move || {
            let mut client = open()?;
            let row = assignment::now(&mut client, &of);
            let after_the_row = waits(&mut client);
            seat::now(&mut client, &group_zeros)?;
            let locked = row.is_err_and(|why| why.contains(ROW_LOCKED));
            assert_eq!(locked, refused);
            Ok([after_the_row, waits(&mut client)])
        })
        .expect("answered")
    };
    let each = [servers.clone(), servers];
    in_one_sweep(|| {
        assert_eq!(read(false), each);
        held.query_one(
            "SELECT 1 FROM ownership_assignment WHERE store = 'bor' AND item = $1 FOR UPDATE",
            &[&m.partition],
        )
        .unwrap();
        // The first waits its time, the next 1 ms.
        assert_eq!(read(true), each);
        assert_eq!(read(true), each);
    });
}
