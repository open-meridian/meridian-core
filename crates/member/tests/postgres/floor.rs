//! A member's 6.4 raise (the restore orchestrator 5.2-5.4) against the
//! control database's real record, on a tokio runtime as the member runs it:
//! the floor in memory, the record in a migrated configuration store.
//!
//! Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use meridian_changes::scratch::Scratch;
use meridian_member::floor::{
    raise_for_new_timeline, ControlRecord, Floor, Floors, Raised, Reconnecting,
};
use meridian_member::lease::Wrote;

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
