//! A member's transactions held to its share of its server's lock table
//! (v32; the lake's lock budget, `gate.rs`): one there is no room for waits
//! before it is begun, holding no session and no head's lock, and is
//! answered as it would have been.

use super::*;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::JoinHandle;
use std::time::Duration;

use meridian_changes::answering;
use meridian_clock::Deadline;
use meridian_lake::store::StoreError;
use meridian_lake::LockTables;

#[path = "lock_room/named.rs"]
mod named;
#[path = "lock_room/pages.rs"]
mod pages;
#[path = "lock_room/retention.rs"]
mod retention;
#[path = "lock_room/runs.rs"]
mod runs;
#[path = "lock_room/timers.rs"]
mod timers;
#[path = "lock_room/unanswered.rs"]
mod unanswered;
#[path = "lock_room/ungated.rs"]
mod ungated;
#[path = "lock_room/waits.rs"]
mod waits;
#[path = "lock_room/windows.rs"]
mod windows;

/// The months of a dataset here, and the locks a read of them and a write
/// beside them are counted at.
const MONTHS: u64 = 10;
const A_READ: u64 = 14 * MONTHS;
const A_WRITE: u64 = 16 * (MONTHS + 8);
const FROM_NS: i64 = 631_152_000 * 1_000_000_000;

/// A database of `datasets`, each of one row and [`MONTHS`] months.
struct Lake {
    url: Scratch,
    datasets: Vec<String>,
}

impl Lake {
    fn of(datasets: usize) -> Self {
        Self::on(databases(1).remove(0), datasets)
    }

    fn on(url: Scratch, datasets: usize) -> Self {
        let lake = Self {
            url,
            datasets: (0..datasets).map(|_| unique("coinbase-1:room")).collect(),
        };
        let store = lake.member(4);
        for dataset in &lake.datasets {
            store
                .record(dataset, vec![trade(dataset, "m0", "INS-1", FROM_NS)], 1)
                .unwrap();
            lake.made(dataset, 1..MONTHS);
        }
        lake
    }

    fn raw(&self) -> postgres::Client {
        postgres::Client::connect(&self.url, postgres::NoTls).unwrap()
    }

    fn made(&self, dataset: &str, months: std::ops::Range<u64>) {
        let mut raw = self.raw();
        for m in months {
            let month = format!("{:04}-{:02}", 1990 + m / 12, m % 12 + 1);
            raw.execute("SELECT lake_make_month($1, $2)", &[&dataset, &month])
                .unwrap();
        }
    }

    fn member(&self, sessions: u32) -> PostgresStore {
        let joined = if self.url.contains('?') { "&" } else { "?" };
        let url = format!("{}{joined}application_name=lake_room", &*self.url);
        PostgresStore::connect(&url, sessions).unwrap()
    }

    /// A member of `share`, one of a hundred alike: a write past it fits the
    /// budget.
    fn member_of(&self, share: u64) -> PostgresStore {
        self.member(4).among(400).with_lock_budget(100 * share)
    }

    /// The member's sessions, by the server's own names for them.
    fn sessions(&self) -> Vec<i32> {
        let found = self.raw().query(
            "SELECT pid FROM pg_stat_activity
              WHERE application_name = 'lake_room' AND datname = current_database()",
            &[],
        );
        found.unwrap().iter().map(|row| row.get(0)).collect()
    }

    /// The member's sessions in a transaction, as the server has them.
    fn begun(&self) -> i64 {
        self.raw()
            .query_one(
                "SELECT count(*) FROM pg_stat_activity
                  WHERE application_name = 'lake_room' AND datname = current_database()
                    AND xact_start IS NOT NULL",
                &[],
            )
            .unwrap()
            .get(0)
    }
}

/// `true` once `is` is, looked at for ten seconds at most.
fn soon(is: impl Fn() -> bool) -> bool {
    let end = Deadline::after(Duration::from_secs(10));
    while !end.left().is_zero() {
        if is() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

fn read(store: &PostgresStore, dataset: &str) -> Result<Vec<String>, StoreError> {
    let rows = store.read(&latest_query(dataset, "INS-1", true))?;
    Ok(keys_of(&rows))
}

/// A read of `dataset` stopped at its first row, its transaction open until
/// it is let go.
fn held(store: &Arc<PostgresStore>, dataset: &str) -> (Sender<()>, JoinHandle<()>) {
    let (go, stopped): (_, Receiver<()>) = channel();
    let (began, at_its_row) = channel();
    let (store, query) = (Arc::clone(store), latest_query(dataset, "INS-1", true));
    let reading = std::thread::spawn(move || {
        store
            .read_each(&query, &mut |_| {
                began.send(()).unwrap();
                stopped.recv().unwrap();
                Ok(())
            })
            .unwrap();
    });
    at_its_row
        .recv_timeout(Duration::from_secs(10))
        .expect("the read began");
    (go, reading)
}

/// The first row kept of one range, looked for once a range in the answer to
/// a read after a watermark: it reads that range's months, and has room
/// beside another read where the whole dataset has none.
#[test]
fn a_ranges_lowest_kept_is_counted_at_its_own_months() {
    let lake = Lake::of(2);
    let [split, other] = &lake.datasets[..] else {
        panic!("two")
    };
    let member = lake.member(4);
    member.split_partition(split, "a", "halves", 2).unwrap();
    let half = format!("{split}/0000-7fff");
    for range in [&half, &format!("{split}/8000-ffff")] {
        let sql = "SELECT lake_make_range($1)";
        lake.raw().execute(sql, &[range]).unwrap();
        lake.made(range, 0..MONTHS);
    }
    let store = lake.member(4).with_waits(Duration::from_millis(300));
    let store = Arc::new(store.with_lock_budget(3 * A_READ));
    let (go, reading) = held(&store, other);
    let whole = read(&store, split).map(drop);
    let kept = [split, &half].map(|range| store.lowest_kept(range));
    go.send(()).unwrap();
    reading.join().unwrap();
    assert!(
        matches!(whole, Err(StoreError::Unavailable(_))),
        "{whole:?}"
    );
    let kept = kept.map(|kept| kept.expect("it had room"));
    assert_eq!(kept, [Some(1), None]);
}

#[test]
fn two_reads_past_the_share_go_one_after_the_other_and_both_are_answered() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let store = Arc::new(lake.member(2).with_lock_budget(A_READ + A_READ / 2));
    let (go, first) = held(&store, dataset);
    assert_eq!(store.locks_in_flight().1, A_READ);

    let second = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || read(&store, &dataset))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    // It holds no snapshot, no head's lock, and not the other session of
    // the member's two.
    assert_eq!(lake.begun(), 1, "the first alone is begun");
    let other = answering::until(Deadline::after(Duration::from_secs(2)), || store.heads());
    other.expect("the other session is free");
    lake.raw()
        .execute("SELECT 1 FROM lake_partition FOR UPDATE NOWAIT", &[])
        .expect("no head is held");

    go.send(()).unwrap();
    first.join().unwrap();
    assert_eq!(second.join().unwrap().unwrap(), ["m0"]);
    assert_eq!(store.locks_in_flight().1, 0);
}

#[test]
fn a_write_asked_while_a_read_waits_is_recorded_before_it() {
    let lake = Lake::of(1);
    let dataset = lake.datasets[0].clone();
    let store = Arc::new(lake.member_of(A_READ + A_READ / 2));
    let (go, first) = held(&store, &dataset);
    let waits = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        std::thread::spawn(move || read(&store, &dataset))
    };
    assert!(
        soon(|| store.locks_in_flight().2 == 1),
        "the read never waited"
    );
    let writes = {
        let (store, dataset) = (Arc::clone(&store), dataset.clone());
        let row = trade(&dataset, "w", "INS-1", FROM_NS + 1);
        std::thread::spawn(move || store.record(&dataset, vec![row], 2))
    };
    assert!(
        soon(|| store.locks_in_flight().2 == 2),
        "the write never waited"
    );
    lake.raw()
        .execute("SELECT 1 FROM lake_partition FOR UPDATE NOWAIT", &[])
        .expect("the write that waits holds no head");
    go.send(()).unwrap();
    first.join().unwrap();
    writes.join().unwrap().unwrap();
    // The read asked first began after the write committed.
    assert_eq!(waits.join().unwrap().unwrap(), ["w"]);
    assert_eq!(store.locks_in_flight().1, 0);
}

#[test]
fn a_place_is_given_back_after_an_error_a_panic_and_a_caller_that_gave_up() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let store = Arc::new(lake.member_of(A_READ));
    let query = latest_query(dataset, "INS-1", true);
    // Its epoch adopted, which no ask with an end does.
    let again = vec![trade(dataset, "m0", "INS-1", FROM_NS)];
    store.record(dataset, again, 2).unwrap();

    let failed = store.read_each(&query, &mut |_| {
        assert_eq!(store.locks_in_flight().1, A_READ);
        Err(StoreError::Unavailable("its caller's".into()))
    });
    assert!(failed.is_err());
    assert_eq!(store.locks_in_flight().1, 0, "after an error");

    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        store.read_each(&query, &mut |_| panic!("its caller's"))
    }));
    assert!(panicked.is_err());
    assert_eq!(store.locks_in_flight().1, 0, "after a panic");

    // One given up on as its statement waits for the table.
    let mut raw = lake.raw();
    let mut locks = raw.transaction().unwrap();
    locks
        .batch_execute("LOCK TABLE lake_latest IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let ended = answering::until(Deadline::after(Duration::from_millis(300)), || {
        read(&store, dataset)
    });
    assert!(ended.is_err(), "{ended:?}");
    assert_eq!(store.locks_in_flight().1, 0, "after its caller gave up");
    locks.rollback().unwrap();

    // One given up on as it waits its turn: refused for load, not begun.
    let (go, first) = held(&store, dataset);
    let ended = answering::until(Deadline::after(Duration::from_millis(100)), || {
        read(&store, dataset)
    });
    let said = ended.unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert!(said.contains("no room yet"), "{said}");
    let row = trade(dataset, "w", "INS-1", FROM_NS + 1);
    let ended = answering::until(Deadline::after(Duration::from_millis(100)), || {
        store.record(dataset, vec![row], 2)
    });
    assert!(matches!(ended, Err(StoreError::Overloaded(_))), "{ended:?}");
    assert_eq!(store.locks_in_flight(), (Some(A_READ), A_READ, 0));
    go.send(()).unwrap();
    first.join().unwrap();
    assert_eq!(read(&store, dataset).unwrap(), ["m0"]);
}

#[test]
fn a_read_that_finds_more_months_than_were_known_is_counted_at_them() {
    let lake = Lake::of(2);
    let (grew, other) = (&lake.datasets[0], &lake.datasets[1]);
    let store = Arc::new(lake.member(4).with_lock_budget(3 * A_READ));
    assert_eq!(read(&store, grew).unwrap(), ["m0"]);
    lake.made(grew, MONTHS..2 * MONTHS);

    // Room for them: taken as the read finds them, and it is answered.
    let (go, first) = held(&store, grew);
    assert_eq!(store.locks_in_flight().1, 2 * A_READ);
    go.send(()).unwrap();
    first.join().unwrap();

    // None: not waited for in its snapshot, and the next asks for them all.
    lake.made(grew, 2 * MONTHS..3 * MONTHS);
    let (go, first) = held(&store, other);
    let said = read(&store, grew).unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert_eq!(store.locks_in_flight().1, A_READ);
    let again = {
        let (store, grew) = (Arc::clone(&store), grew.clone());
        std::thread::spawn(move || read(&store, &grew))
    };
    assert!(soon(|| store.locks_in_flight().2 == 1), "it never waited");
    go.send(()).unwrap();
    first.join().unwrap();
    assert_eq!(again.join().unwrap().unwrap(), ["m0"]);
}

/// One this member knew at no month, whose history another member wrote
/// since: counted at what its read finds, and never past the share.
#[test]
fn a_read_of_a_dataset_known_empty_is_counted_at_the_months_it_finds() {
    let lake = Lake::of(1);
    let (other, empty) = (&lake.datasets[0], unique("coinbase-1:room"));
    let store = Arc::new(lake.member(4).with_lock_budget(A_READ));
    assert!(read(&store, &empty).unwrap().is_empty());
    let its = vec![trade(&empty, "m0", "INS-1", FROM_NS)];
    lake.member(2).record(&empty, its, 1).unwrap();

    let (go, first) = held(&store, other);
    let said = read(&store, &empty).unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    go.send(()).unwrap();
    first.join().unwrap();
    assert_eq!(read(&store, &empty).unwrap(), ["m0"]);
}

#[test]
fn a_write_to_a_range_made_since_it_was_counted_is_counted_at_its_lineage() {
    let lake = Lake::of(2);
    let (split, other) = (&lake.datasets[0], &lake.datasets[1]);
    let store = Arc::new(lake.member_of(A_READ + A_WRITE));
    let row = |key: &str, at: i64| vec![trade(split, key, "INS-1", FROM_NS + at)];
    store.record(split, row("a", 1), 2).unwrap();
    // Split and given months by another member, unknown to this one.
    lake.member(2)
        .split_partition(split, "test", "its size", 3)
        .unwrap();
    let child: String = lake
        .raw()
        .query_one(
            "SELECT dataset FROM lake_partition
              WHERE closed_at IS NULL AND starts_with(dataset, $1 || '/')
                AND lo <= $2 AND hi >= $2",
            &[split, &i32::from(meridian_lake::range::hash("INS-1"))],
        )
        .unwrap()
        .get(0);
    lake.made(&child, 0..MONTHS);

    let (go, first) = held(&store, other);
    let refused = store.record(split, row("b", 2), 4);
    assert!(
        matches!(refused, Err(StoreError::Overloaded(_))),
        "{refused:?}"
    );
    assert_eq!(store.locks_in_flight().1, A_READ);
    go.send(()).unwrap();
    first.join().unwrap();
    store.record(split, row("b", 2), 5).unwrap();
    assert_eq!(read(&store, split).unwrap(), ["b"]);
    assert_eq!(store.locks_in_flight().1, 0);
}

#[test]
fn a_read_of_few_months_by_its_window_waits_for_nothing() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let store = Arc::new(lake.member(4).with_lock_budget(A_READ));
    let (go, first) = held(&store, dataset);
    let mut query = latest_query(dataset, "INS-1", false);
    query.when = When::Range {
        from_ns: FROM_NS,
        until_ns: FROM_NS + 86_400 * 1_000_000_000,
    };
    assert_eq!(keys_of(&store.read(&query).unwrap()), ["m0"]);
    assert!(store.rows_in_force().is_ok(), "the catalogue's figure");
    assert_eq!(store.locks_in_flight().1, A_READ);
    go.send(()).unwrap();
    first.join().unwrap();
}

/// A write that needs more than the whole budget is refused before anything
/// of it is sent: to be asked again, never for good, naming the setting that
/// lets it through.
#[test]
fn a_write_past_the_whole_budget_is_refused_before_it_is_sent() {
    use meridian_pb::v1::RefusalReason::Overloaded;
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let short = lake.member(1).with_lock_budget(A_WRITE - 1);
    let row = || vec![trade(dataset, "w", "INS-1", FROM_NS + 1)];
    let parts = |store: &PostgresStore| store.record_parts(dataset, vec![row(), row()], &[], 2);
    // One that was sent would wait here for the head.
    let mut raw = lake.raw();
    let (locked, is_locked) = std::sync::mpsc::channel();
    let head = std::thread::spawn(move || {
        let mut head = raw.transaction().unwrap();
        head.execute("SELECT 1 FROM lake_partition FOR UPDATE", &[])
            .unwrap();
        locked.send(()).unwrap();
        std::thread::sleep(Duration::from_secs(3));
    });
    is_locked.recv().unwrap();
    let alone = short.record(dataset, row(), 2);
    for refused in parts(&short).into_iter().chain([alone]) {
        let said = refused.expect_err("it never fits").on_the_bus();
        let reason = meridian_bus::read_refusal(&said).map(|(reason, _)| reason);
        assert_eq!(reason, Some(Overloaded as i32), "{said}");
        assert_eq!(meridian_bus::refusal_retry_after(&said), Some(60));
        assert!(said.contains("max_locks_per_transaction"), "{said}");
        assert!(said.contains("the ha profile"), "{said}");
    }
    assert!(!head.is_finished(), "refused, and never sent");
    head.join().unwrap();
    assert_eq!(short.locks_in_flight(), (Some(A_WRITE - 1), 0, 0));
    let raised = lake.member(1).with_lock_budget(A_WRITE);
    assert_eq!(read(&raised, dataset).unwrap(), ["m0"], "nothing was kept");
    raised.record(dataset, row(), 2).unwrap();
}

/// A request's rows of one dataset are recorded before its rows of the next
/// are refused for good: it is told that not all of it is recorded, never
/// that none is.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_past_the_whole_budget_does_not_deny_what_its_request_recorded() {
    use prost::Message as _;
    let off = tokio::task::block_in_place(|| {
        let made = Lake::of(2);
        let last = made.datasets.iter().max().unwrap();
        made.made(last, MONTHS..4 * MONTHS);
        let store = Arc::new(made.member(4).with_lock_budget(2 * A_WRITE));
        let groups = store.groups();
        let (bus, lake) = ha_lake_and_bus(store.clone(), groups, "coinbase-1", last);
        let both: Vec<_> = made.datasets.iter().map(|its| &its[..]).collect();
        lake.configured(&kept(&both));
        OffRuntime::new((made, store, bus))
    });
    let (made, store, bus) = &*off;
    let written = made.datasets.iter().map(|its| {
        let Observation::Trade(trade) = trade(its, "w", "INS-1", FROM_NS + 1) else {
            unreachable!()
        };
        *trade
    });
    let write = meridian_domain::v1::RecordTradesRequest {
        trades: written.collect(),
        want_id: String::new(),
    };
    let refused = super::silent::sent_rows(bus, write.encode_to_vec()).await;
    let said = refused.expect_err("its last dataset's rows never fit");
    let (first, last) = (made.datasets.iter().min(), made.datasets.iter().max());
    let its = |dataset: Option<&String>| read(store, dataset.unwrap()).unwrap();
    let now = tokio::task::block_in_place(|| (its(first), its(last)));
    assert_eq!(now, (vec!["w".to_string()], vec!["m0".to_string()]));
    assert!(said.contains("max_locks_per_transaction"), "{said}");
    assert!(said.contains("did not record all of it"), "{said}");
    assert!(!said.contains("nothing"), "{said}");
}

/// Published already, so refused it would only stop every write behind it:
/// recorded once, in this member's own database and in another its ranges
/// are in. The same write sent directly is refused.
#[test]
fn a_write_from_the_stream_past_the_whole_budget_goes_alone() {
    use meridian_lake::store::{WriteAheadBatch, WriteAheadPosition};
    let lakes: Vec<Lake> = databases(2)
        .into_iter()
        .map(|url| Lake::on(url, 1))
        .collect();
    let member = |lake: &Lake| Arc::new(lake.member(2).with_lock_budget(A_WRITE - 1));
    let stores: Vec<_> = lakes.iter().map(member).collect();
    let spread = meridian_lake::spread::Spread::new(stores.clone(), stores[0].groups());
    let mut after = None;
    for (at, (lake, store)) in lakes.iter().zip(&stores).enumerate() {
        let dataset = &lake.datasets[0];
        let row = |key: &str, at| vec![trade(dataset, key, "INS-1", FROM_NS + at)];
        let taken = |after: Option<WriteAheadPosition>, sequence: u64| WriteAheadBatch {
            stream: "room".to_string(),
            after,
            through: WriteAheadPosition { sequence, at_ns: 1 },
            parts: vec![(dataset.clone(), row("w", 1))],
            ..Default::default()
        };
        for recorded in [1, 0] {
            let next = taken(after, after.map_or(1, |at| at.sequence + 1));
            after = Some(next.through);
            let mut done = spread.record_write_ahead(next, 2).unwrap();
            let done = done.pop().unwrap().unwrap();
            assert_eq!(done.recorded, recorded, "database {at}: recorded once");
        }
        let direct = store.record(dataset, row("d", 2), 2);
        let refused = matches!(direct, Err(StoreError::PastLockBudget(_)));
        assert!(refused, "database {at}: {direct:?}");
        assert_eq!(store.locks_in_flight(), (Some(A_WRITE - 1), 0, 0));
        assert_eq!(read(&lake.member(1), dataset).unwrap(), ["w"]);
    }
    assert_eq!(spread.write_ahead_position("room").unwrap(), after);
}

#[test]
fn a_write_ahead_batch_is_cut_where_its_datasets_pass_the_share() {
    let lake = Lake::of(3);
    let [a, b, c] = [0, 1, 2].map(|at| lake.datasets[at].as_str());
    let store = lake.member(4);
    let cut = |store: &PostgresStore, of: &[&str]| store.writes_a_transaction(of).unwrap();
    assert_eq!(
        cut(&store.with_lock_budget(A_WRITE - 1), &[a, b]),
        1,
        "one at least"
    );
    let two = lake.member(4).with_lock_budget(A_WRITE + 16 * MONTHS);
    assert_eq!(cut(&two, &[a, b, c]), 2);
    assert_eq!(cut(&two, &[a, b, a, b, c, a]), 4, "a dataset counted once");
    assert_eq!(cut(&two, &[c, "", c]), 3);
}

/// The writer cuts what it took from the stream there, and the rest is the
/// next transaction's, in the stream's order.
#[tokio::test(flavor = "multi_thread")]
async fn the_write_ahead_writer_records_a_cut_batch_in_the_streams_order() {
    use meridian_lake::write_ahead::{cut, Taken};
    tokio::task::block_in_place(|| {
        let made = Lake::of(3);
        let store = made.member(4).with_lock_budget(A_WRITE + 16 * MONTHS);
        let lake = ha_lake(&Arc::new(store), "lake-1", &made.datasets[0]);
        let taken = |n: u64| Taken {
            sequence: n,
            at_ns: n as i64,
            topic: meridian_lake::service::RECORD_TRADES.into(),
            reply_to: None,
            after: None,
            envelope: meridian_bus::Envelope::default(),
            dataset: made.datasets[(n as usize - 1) % 3].clone(),
            timeout_ms: None,
        };
        let mut batch: Vec<Taken> = (1..=7).map(taken).collect();
        let mut cuts = Vec::new();
        while !batch.is_empty() {
            let left = tokio::runtime::Handle::current().block_on(cut(&lake, &mut batch));
            cuts.push(batch.iter().map(|w| w.sequence).collect::<Vec<_>>());
            batch = left;
        }
        assert_eq!(cuts, [vec![1, 2], vec![3, 4], vec![5, 6], vec![7]]);
    });
}

/// The share is by the server's own figures, read as a connection to it is
/// opened, and nothing is held back where it has none to share.
#[test]
fn a_members_share_is_read_from_its_server() {
    let lake = Lake::of(1);
    let row = lake
        .raw()
        .query_one(
            "SELECT current_setting('max_locks_per_transaction')::bigint,
                    current_setting('max_connections')::bigint",
            &[],
        )
        .unwrap();
    let (setting, connections): (i64, i64) = (row.get(0), row.get(1));
    let budget = ((setting - 64).max(0) * (connections + 22) / 2) as u64;
    let share = |store: &PostgresStore| store.locks_in_flight().0;
    let store = lake.member(4);
    assert_eq!(share(&store), Some(budget).filter(|budget| *budget > 0));
    let store = store.among(16);
    assert_eq!(
        share(&store),
        Some(budget / 4).filter(|share| *share > 0),
        "4 of the lake's 16"
    );
}

/// The count a read is held to beside what its transaction is seen to hold.
#[test]
fn a_reads_count_is_what_its_months_lock() {
    let lake = Lake::of(1);
    let store = Arc::new(lake.member(2).with_lock_budget(1_000_000));
    let (go, first) = held(&store, &lake.datasets[0]);
    let locked: i64 = lake
        .raw()
        .query_one(
            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
               JOIN pg_class c ON c.oid = l.relation
              WHERE a.application_name = 'lake_room'
                AND a.datname = current_database() AND l.locktype = 'relation'
                AND c.relname ~ '^lake_row_[0-9a-f]{16}_'",
            &[],
        )
        .unwrap()
        .get(0);
    go.send(()).unwrap();
    first.join().unwrap();
    assert_eq!(locked as u64, A_READ);
}

/// The months' tables of `dataset`'s own ranges, or of any other's, the
/// member's session in a transaction holds a lock on.
fn months_locked(lake: &Lake, dataset: &str, its: bool) -> i64 {
    lake.raw()
        .query_one(
            "SELECT count(DISTINCT c.oid) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
               JOIN pg_class c ON c.oid = l.relation
               JOIN pg_inherits m ON m.inhrelid = c.oid
               JOIN pg_inherits r ON r.inhrelid = m.inhparent
                AND r.inhparent = 'lake_row'::regclass
              WHERE a.application_name = 'lake_room' AND a.datname = current_database()
                AND l.granted
                AND $2 = (m.inhparent = to_regclass('lake_row_' ||
                          left(encode(sha256(convert_to($1, 'UTF8')), 'hex'), 16)))",
            &[&dataset, &its],
        )
        .unwrap()
        .get(0)
}

pub(super) fn place_of(row: &Observation) -> (String, u64, u32) {
    let key = meridian_lake::range::key_hash(&row.meta().row_key);
    (row.dataset().to_string(), row.meta().sequence, key)
}

/// A page's rows read again by their places lock the months of the page's
/// datasets alone, and are counted at them.
#[test]
fn a_pages_rows_lock_the_months_of_its_datasets_alone() {
    let lake = Lake::of(3);
    let dataset = &lake.datasets[0];
    let store = Arc::new(lake.member(2).with_lock_budget(100 * A_READ));
    let more = (1..4).map(|n| trade(dataset, &format!("m{n}"), "INS-1", FROM_NS + n));
    store.record(dataset, more.collect(), 2).unwrap();
    let chosen = store.read(&latest_query(dataset, "INS-1", false)).unwrap();
    let mut places: Vec<_> = chosen.iter().map(place_of).collect();
    places.reverse();
    assert_eq!(places.len(), 4);

    // Stopped past its rows, their locks held, at what was said of them.
    let mut raw = lake.raw();
    let mut held = raw.transaction().unwrap();
    held.batch_execute("LOCK TABLE lake_closed_day IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let page = {
        let (store, places) = (Arc::clone(&store), places.clone());
        std::thread::spawn(move || store.rows_at(DataType::Trade, &places, 0))
    };
    assert!(
        soon(|| months_locked(&lake, dataset, true) == MONTHS as i64),
        "its rows were never read"
    );
    assert_eq!(months_locked(&lake, dataset, false), 0, "another's months");
    assert_eq!(store.locks_in_flight().1, A_READ);
    held.rollback().unwrap();
    let rows = page.join().unwrap().unwrap();
    assert_eq!(rows.iter().map(place_of).collect::<Vec<_>>(), places);
    assert_eq!(store.locks_in_flight().1, 0);
}

/// Asked six times on one session, a page's rows lock their own datasets'
/// months each time: a statement prepared once is planned for any ranges
/// from its sixth run on where that looks no dearer, and locks every range's.
#[test]
fn a_page_read_six_times_on_one_session_locks_its_own_months_each_time() {
    let lake = Lake::of(3);
    let store = Arc::new(lake.member(1).with_lock_budget(100 * A_READ));
    let mut sessions = std::collections::BTreeSet::new();
    let mut raw = lake.raw();
    for time in 1..=6 {
        let dataset = &lake.datasets[time % 2];
        let chosen = store.read(&latest_query(dataset, "INS-1", false)).unwrap();
        let places: Vec<_> = chosen.iter().map(place_of).collect();
        // Stopped past its rows, their locks held, at what was said of them.
        let mut held = raw.transaction().unwrap();
        held.batch_execute("LOCK TABLE lake_closed_day IN ACCESS EXCLUSIVE MODE")
            .unwrap();
        let page = {
            let (store, places) = (Arc::clone(&store), places.clone());
            std::thread::spawn(move || store.rows_at(DataType::Trade, &places, 0))
        };
        assert!(
            soon(|| months_locked(&lake, dataset, true) == MONTHS as i64),
            "time {time}: its rows were never read"
        );
        let others = months_locked(&lake, dataset, false);
        assert_eq!(others, 0, "time {time}: another's months");
        sessions.extend(lake.sessions());
        held.rollback().unwrap();
        let rows = page.join().unwrap().unwrap();
        assert_eq!(rows.iter().map(place_of).collect::<Vec<_>>(), places);
    }
    assert_eq!(sessions.len(), 1, "one session read them all");
}

/// The rows after a watermark lock the months of their datasets alone, and
/// are counted at them, whichever way they are chosen: in force, as published by a time, and every version of an outcome.
#[test]
fn rows_after_a_watermark_lock_the_months_of_their_datasets_alone() {
    let lake = Lake::of(4);
    let (trades, outcomes) = (&lake.datasets[0], &lake.datasets[1]);
    let store = lake.member(2).with_lock_budget(100 * A_READ);
    let again = vec![trade(trades, "m1", "INS-1", FROM_NS + 1)];
    store.record(trades, again, 2).unwrap();
    for stage in [1, 2] {
        let said = vec![outcome(outcomes, "INS-1", stage, 100)];
        store.record(outcomes, said, 2 + stage as i64).unwrap();
    }
    let after = |dataset: &str, data_type: DataType, published: i64| {
        let mut query = latest_query(dataset, "INS-1", false);
        query.data_type = data_type;
        query.when = When::After([(dataset.to_string(), 0)].into());
        query.published_as_of_ns = published;
        query
    };
    let (row, twice) = (["m0", "m1"], ["KXFED-26OCT"; 2]);
    for (query, keys) in [
        (after(trades, DataType::Trade, 0), row),
        (after(trades, DataType::Trade, i64::MAX), row),
        (after(outcomes, DataType::Outcome, 0), twice),
    ] {
        let (dataset, mut found) = (&query.datasets[0], Vec::new());
        store
            .read_each(&query, &mut |row| {
                found.push(row.meta().row_key.clone());
                // The last one read as published by a time is answered once
                // its transaction ended.
                if found.len() == 1 {
                    let its = months_locked(&lake, dataset, true);
                    assert!(its >= MONTHS as i64, "{its}");
                    assert_eq!(months_locked(&lake, dataset, false), 0, "another's");
                    assert_eq!(store.locks_in_flight().1, 14 * its as u64);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(found, keys);
    }
}

/// A session keeps in its own memory what it read of each table for as long
/// as it lives: one that read past the member's share is not kept.
#[test]
fn a_session_is_closed_after_a_transaction_past_the_share_and_kept_after_another() {
    let lake = Lake::of(3);
    let [narrow, wide, grew] = &lake.datasets[..] else {
        panic!("three")
    };
    lake.made(wide, MONTHS..3 * MONTHS);
    // A share of one write, of a budget with room for each read here.
    let store = lake.member(1).among(4).with_lock_budget(4 * A_WRITE);
    let only = || match lake.sessions()[..] {
        [one] => Some(one),
        _ => None,
    };
    let row = |dataset: &str| vec![trade(dataset, "m1", "INS-2", FROM_NS)];
    let first = only().expect("the member's one session");
    assert_eq!(read(&store, narrow).unwrap(), ["m0"]);
    assert_eq!(read(&store, grew).unwrap(), ["m0"]);
    store.record(narrow, row(narrow), 2).unwrap();
    assert_eq!(only(), Some(first), "kept within the share");

    // Closed as it is given back, and none opened in its place: a pool keeps
    // none idle (2026-12-28), where it opened the next unasked and this only
    // waited for it. Nothing it proved is lost: the closed session is gone,
    // and the one the next ask within the share is served by is another.
    let another = |than: i32| {
        let gone = soon(|| lake.sessions().is_empty());
        read(&store, narrow).unwrap();
        gone && only().is_some_and(|now| now != than)
    };
    assert_eq!(read(&store, wide).unwrap(), ["m0"]);
    assert!(another(first), "kept after a read past the share");
    let second = only().unwrap();
    store.record(wide, row(wide), 2).unwrap();
    assert!(another(second), "kept after a write past the share");

    // One found to pass it only as it was read.
    let third = only().unwrap();
    lake.made(grew, MONTHS..3 * MONTHS);
    assert_eq!(read(&store, grew).unwrap(), ["m0"]);
    assert!(another(third), "kept after a read that grew past the share");
    assert_eq!(store.locks_in_flight().1, 0);
}

/// Two of the lake's databases on one server, as a firm's own may be: they
/// have the one lock table, and a member counts its locks in both together.
#[test]
fn a_member_on_two_databases_of_one_server_counts_them_at_one_gate() {
    let lakes: Vec<Lake> = databases(2)
        .into_iter()
        .map(|url| Lake::on(url, 1))
        .collect();
    let tables = LockTables::default();
    let member = |of: &Lake, tables: &LockTables| {
        let store = of.member(2).sharing(tables);
        Arc::new(store.with_lock_budget(A_READ + A_READ / 2))
    };
    let first = member(&lakes[0], &tables);
    let second = member(&lakes[1], &tables);
    // A read replica answers its primary's identifier: its stores are not
    // counted with the written ones.
    let replica = member(&lakes[1], &LockTables::default());

    let (go, reading) = held(&first, &lakes[0].datasets[0]);
    assert_eq!(second.locks_in_flight().1, A_READ, "one count");
    let other = {
        let (second, dataset) = (Arc::clone(&second), lakes[1].datasets[0].clone());
        std::thread::spawn(move || read(&second, &dataset))
    };
    assert!(soon(|| first.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(lakes[1].begun(), 0, "begun in the other database");
    assert_eq!(read(&replica, &lakes[1].datasets[0]).unwrap(), ["m0"]);
    assert_eq!(first.locks_in_flight().1, A_READ, "the replica's own");

    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(other.join().unwrap().unwrap(), ["m0"]);
    assert_eq!(first.locks_in_flight(), second.locks_in_flight());
    assert_eq!(first.locks_in_flight().1, 0);
}

/// A reader's store made whether its database answers or not knows no server
/// until it has a session: its first read is counted with its member's others
/// all the same.
#[test]
fn the_first_read_of_a_store_made_without_waiting_is_counted_at_its_members_gate() {
    let lake = Lake::of(2);
    let tables = LockTables::default();
    let first = lake.member(2).sharing(&tables);
    let first = Arc::new(first.with_lock_budget(A_READ + A_READ / 2));
    let (go, reading) = held(&first, &lake.datasets[0]);

    let made = PostgresStore::connect_without_waiting(&lake.url, 2).unwrap();
    let made = Arc::new(made.sharing(&tables));
    let other = {
        let (made, dataset) = (Arc::clone(&made), lake.datasets[1].clone());
        std::thread::spawn(move || read(&made, &dataset))
    };
    assert!(soon(|| first.locks_in_flight().2 == 1), "it never waited");
    assert_eq!(made.locks_in_flight(), first.locks_in_flight());

    go.send(()).unwrap();
    reading.join().unwrap();
    assert_eq!(other.join().unwrap().unwrap(), ["m0"]);
    assert_eq!(first.locks_in_flight().1, 0);
}

/// A store whose share is half its budget, `budget` and no more than what a
/// transaction of the test may take: any lock another session of the server
/// holds, and `other` holds one, leaves it no room.
struct Narrowed {
    store: Arc<PostgresStore>,
    tables: LockTables,
    other: postgres::Client,
}

impl Narrowed {
    fn at(lake: &Lake, budget: u64) -> Self {
        let tables = LockTables::default();
        let store = lake.member(1).among(2).sharing(&tables);
        let mut other = lake.raw();
        other
            .batch_execute("BEGIN; SELECT pg_advisory_xact_lock(1)")
            .unwrap();
        Self {
            store: Arc::new(store.with_lock_budget(budget)),
            tables,
            other,
        }
    }

    /// Room on the server for anything it asks from here on.
    fn widened(&self, lake: &Lake) -> PostgresStore {
        let beside = lake.member(1).sharing(&self.tables);
        beside.with_lock_budget(1_000_000)
    }

    fn refuses(&self, ask: impl FnOnce() -> Result<(), StoreError>) {
        let ended = answering::until(Deadline::after(Duration::from_millis(400)), ask);
        let said = ended.unwrap_err().to_string();
        assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
        assert!(said.contains("its server's other sessions hold"), "{said}");
        assert_eq!((self.store.locks_in_flight().1, self.waiting()), (0, 0));
    }

    fn waiting(&self) -> usize {
        self.store.locks_in_flight().2
    }
}

/// One past the member's share is begun once the server's other sessions
/// leave it room, which only the server knows. It waits holding neither the
/// member's one session nor a head's lock, and a write goes ahead of it.
#[test]
fn a_read_past_the_share_waits_for_room_among_its_servers_other_sessions() {
    let lake = Lake::of(2);
    let [narrow, wide] = &lake.datasets[..] else {
        panic!("two")
    };
    lake.made(wide, MONTHS..5 * MONTHS);
    let member = Narrowed::at(&lake, 5 * A_READ);
    let store = &member.store;
    member.refuses(|| read(store, wide).map(drop));
    // Within the share, the server is not asked.
    assert_eq!(read(store, narrow).unwrap(), ["m0"]);

    let waits = {
        let (store, wide) = (Arc::clone(store), wide.clone());
        std::thread::spawn(move || read(&store, &wide))
    };
    assert!(soon(|| member.waiting() == 1), "it never waited");
    let row = vec![trade(narrow, "w", "INS-1", FROM_NS + 1)];
    store.record(narrow, row, 2).unwrap();
    assert_eq!(member.waiting(), 1, "the write went ahead of it");
    lake.raw()
        .execute("SELECT 1 FROM lake_partition FOR UPDATE NOWAIT", &[])
        .expect("no head is held");

    let _beside = member.widened(&lake);
    assert_eq!(waits.join().unwrap().unwrap(), ["m0"]);
    assert_eq!(store.locks_in_flight().1, 0);
}

/// One that finds itself past the share once begun asks once, and is refused
/// for load where there is no room: it never waits holding its snapshot.
#[test]
fn a_read_that_grows_past_the_share_is_begun_only_where_its_server_has_room() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let mut member = Narrowed::at(&lake, 5 * A_READ);
    assert_eq!(read(&member.store, dataset).unwrap(), ["m0"]);
    lake.made(dataset, MONTHS..5 * MONTHS);
    let asked = std::time::Instant::now();
    let said = read(&member.store, dataset).unwrap_err().to_string();
    assert!(asked.elapsed() < Duration::from_secs(2), "it waited");
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    assert_eq!(member.store.locks_in_flight().1, 0);
    // Known now, it waits its turn as any does.
    member.refuses(|| read(&member.store, dataset).map(drop));
    member.other.batch_execute("ROLLBACK").unwrap();

    let _beside = member.widened(&lake);
    assert_eq!(read(&member.store, dataset).unwrap(), ["m0"]);
}

/// The datasets' listing's counts name no range: they lock every month the
/// lake keeps, and are counted at them however many.
#[test]
fn the_listings_counts_past_the_share_wait_for_room_too() {
    let lake = Lake::of(3);
    let member = Narrowed::at(&lake, 3 * A_READ);
    let store = &member.store;
    member.refuses(|| store.quality_counts().map(drop));
    let _beside = member.widened(&lake);
    assert_eq!(store.quality_counts().unwrap().len(), 3);
}

/// One dataset past the whole budget alone is refused for good, with what it
/// asked and the server's setting that says so, before a row is handed on or
/// a transaction begun: beside another it is refused as it is alone. The
/// member's own reads of it go.
#[test]
fn a_dataset_past_the_budget_alone_is_refused_too_wide_before_anything_is_sent() {
    let lake = Lake::of(2);
    let [narrow, wide] = &lake.datasets[..] else {
        panic!("two")
    };
    lake.made(wide, MONTHS..5 * MONTHS);
    let store = lake.member(1).with_lock_budget(4 * A_READ);
    let mut both = latest_query(narrow, "INS-1", true);
    both.datasets.push(wide.clone());
    for query in [latest_query(wide, "INS-1", true), both.clone()] {
        let mut handed = 0;
        let refused = store.read_each(&query, &mut |_| {
            handed += 1;
            Ok(())
        });
        let said = refused.unwrap_err().to_string();
        let (reason, _) = meridian_bus::read_refusal(&said).expect("a reason");
        assert_eq!(
            reason,
            meridian_pb::v1::RefusalReason::TooWide as i32,
            "{said}"
        );
        let facts = meridian_bus::refusal_facts(&said).and_then(|facts| facts.kind);
        let Some(meridian_pb::v1::refusal_facts::Kind::TooWide(facts)) = facts else {
            panic!("{said}")
        };
        assert_eq!((facts.asked, facts.budget), (5 * A_READ, 4 * A_READ));
        assert_eq!(facts.rule, "max_locks_per_transaction");
        assert_eq!((handed, store.locks_in_flight().1), (0, 0));
    }
    assert!(store.listing(&both.datasets, &both.subjects, 0).is_err());
    assert_eq!(read(&store, narrow).unwrap(), ["m0"]);
    store.dated_range(wide).expect("a member's own read");
    let named = store.row_version(wide, "m0", 1).expect("an act's look");
    assert_eq!(named.len(), 1);

    // A server with nothing to share out holds nothing back.
    let store = store.with_lock_budget(0);
    assert_eq!(store.read(&both).unwrap().len(), 2);
}

/// One that grew past the budget since it was counted is asked again, and is
/// told so then.
#[test]
fn a_read_that_grew_past_the_budget_is_refused_and_then_too_wide() {
    let lake = Lake::of(1);
    let dataset = &lake.datasets[0];
    let store = lake.member(1).with_lock_budget(4 * A_READ);
    assert_eq!(read(&store, dataset).unwrap(), ["m0"]);
    lake.made(dataset, MONTHS..5 * MONTHS);
    let said = read(&store, dataset).unwrap_err().to_string();
    assert!(said.contains(meridian_bus::OUT_OF_LOCKS), "{said}");
    let said = read(&store, dataset).unwrap_err().to_string();
    assert!(meridian_bus::refusal_facts(&said).is_some(), "{said}");
}
