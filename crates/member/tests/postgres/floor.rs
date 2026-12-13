//! A member's 6.4 raise (the restore orchestrator 5.2-5.4) against the
//! control database's real record, on a tokio runtime as the member runs it:
//! the floor in memory, the record in a migrated configuration store. And a
//! standby's read of the record's writer-group count (`Seats::newer`).
//!
//! Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use meridian_changes::scratch::Scratch;
use meridian_changes::seat::Seat;
use meridian_member::floor::{
    raise_for_new_timeline, ControlRecord, Floor, Floors, Raised, Reconnecting,
};
use meridian_member::lease::Wrote;
use meridian_member::record::Seats;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// The floor in memory, written by version.
struct Held(Mutex<Floor>);

impl Floors for Held {
    async fn get(&self) -> Result<Option<Floor>, String> {
        Ok(Some(self.0.lock().unwrap().clone()))
    }

    async fn update(&self, floor: &Floor) -> Result<Wrote, String> {
        let mut held = self.0.lock().unwrap();
        if held.resource_version != floor.resource_version {
            return Ok(Wrote::Conflict);
        }
        let version = (held.resource_version.parse::<u64>().unwrap() + 1).to_string();
        *held = Floor {
            resource_version: version.clone(),
            ..floor.clone()
        };
        Ok(Wrote::Done(version))
    }
}

/// A configuration store's schema, migrated: the control database's record.
fn record_at(tag: &str) -> Scratch {
    meridian_changes::set_clock(std::sync::Arc::new(meridian_clock::SystemClock));
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let url = Scratch::schema(&base_url(), &format!("floor_{tag}_{nanos}_{seq}"));
    let store = meridian_config::PostgresStore::connect(&url, 1).expect("connects");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    url
}

/// review-b1-pr1 F2: the raise runs on the member's runtime, and the
/// record's client is a blocking one. Each of its calls is made off the
/// runtime; before, the first one panicked ("Cannot start a runtime from
/// within a runtime").
#[test]
fn a_members_raise_on_its_runtime_raises_the_real_record() {
    let url = record_at("runtime");
    let floors = Held(Mutex::new(Floor {
        resource_version: "1".into(),
        ..Floor::default()
    }));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let raised = runtime.block_on(async {
        let mut record = Reconnecting::at(&url).unwrap();
        raise_for_new_timeline(
            &floors,
            &mut record,
            "7350000000000000001/00000002",
            "bor-0",
            "2026-12-12T00:00:00Z",
        )
        .await
    });
    drop(runtime);
    assert_eq!(raised, Ok(Raised::Won(2)), "one above the record's 1");
    assert_eq!(floors.0.lock().unwrap().floor, 2, "the floor written first");
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let held: i32 = client
        .query_one("SELECT generation FROM ownership_generation", &[])
        .unwrap()
        .get(0);
    assert_eq!(held, 2, "the record raised");
}

/// review-b1-pr1 N2: every call on the record is bounded. A read-back
/// while another session holds the record's row (a raise whose COMMIT
/// waits on a standby that is gone) answers within its statement timeout,
/// naming the statement; before, it waited for ever.
#[test]
fn a_read_back_on_a_row_held_elsewhere_answers_within_its_bound() {
    let url = record_at("bounded");
    let mut holding = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut held = holding.transaction().unwrap();
    held.execute("SELECT 1 FROM ownership_generation FOR UPDATE", &[])
        .unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let answered = runtime.block_on(async {
        let mut record = Reconnecting::at(&url).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(30), record.landed(2)).await
    });
    // Let go before the runtime waits for its blocking threads.
    held.rollback().unwrap();
    drop(runtime);
    let answered = answered.expect("the read-back answered within 30 s");
    let refused = answered.expect_err("not known while the row is held");
    assert!(
        refused.contains("statement timeout") && refused.contains("FOR SHARE"),
        "names the statement that timed out: {refused}"
    );
}

/// The record's seat for `store`'s `writer_group` of `writer_groups`, read
/// through sessions on `url`.
fn seats_at(url: &str, store: &str, writer_group: u32, writer_groups: u32) -> Seats {
    let url = url.to_string();
    Seats::through(
        Seat {
            store: store.into(),
            writer_group,
            writer_groups,
        },
        move || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
    )
}

/// The store's count seeded in the record at `writer_groups`, as its migrate
/// does.
fn seeded(url: &str, store: &str, writer_groups: u32) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let seat = Seat {
        store: store.into(),
        writer_group: 0,
        writer_groups,
    };
    meridian_changes::seat::seed(&mut client, &seat, 0).unwrap();
}

/// The coordinator's ruling (2026-12-13), in place of the member-row
/// inference ruled 2026-11-16: a standby defers its free lease where its
/// writer-group count is not the record's, and only there. Where the rows
/// could not tell a raise from a lowering (run 46082830508), the record
/// can: after a raise the member at the count before it defers at its first
/// look, there or not when the new members came (the old hole 1), whichever
/// group's member is at the raised count (hole 3); after a lowering, the
/// member at the higher count defers. A store the record has no count for
/// yet is no member's count.
#[test]
fn a_member_at_a_count_not_the_records_defers_and_one_at_it_does_not() {
    let url = record_at("newer");
    let (one, two) = (seats_at(&url, "bor", 0, 1), seats_at(&url, "bor", 0, 2));
    let group_one = seats_at(&url, "bor", 1, 2);
    assert_eq!(one.newer(), Ok(true), "no count seeded yet");
    seeded(&url, "bor", 1);
    assert_eq!(one.newer(), Ok(false), "at the record's count");
    assert_eq!(
        two.newer(),
        Ok(true),
        "at a count the record has not got to"
    );
    // The raise.
    seeded(&url, "bor", 2);
    assert_eq!(
        one.newer(),
        Ok(true),
        "a member at the count before the raise took a free lease from one at the record's"
    );
    assert_eq!(two.newer(), Ok(false));
    assert_eq!(group_one.newer(), Ok(false));
    // Another store's count is not this one's.
    assert_eq!(seats_at(&url, "lake", 0, 1).newer(), Ok(true));
    // The lowering: the rows read alike, the record does not.
    seeded(&url, "bor", 1);
    assert_eq!(
        two.newer(),
        Ok(true),
        "after a lowering, the higher count defers"
    );
    assert_eq!(one.newer(), Ok(false));
}

/// ... and a read of the record that fails is an error, never "not newer":
/// the standby defers on it (fails closed; `stand_by`).
#[test]
fn a_read_of_the_records_count_that_fails_is_an_error() {
    let seats = Seats::through(
        Seat {
            store: "bor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        || Err("the connect to the record: refused".to_string()),
    );
    let failed = seats.newer().expect_err("the record not reached");
    assert!(failed.contains("refused"), "{failed}");
}
