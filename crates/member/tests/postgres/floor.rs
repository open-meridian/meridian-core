//! A member's 6.4 raise (the restore orchestrator 5.2-5.4) against the
//! control database's real record, on a tokio runtime as the member runs it:
//! the floor in memory, the record in a migrated configuration store. And a
//! standby's read of the record's writer-group count (`Seats::newer`). The
//! look each session of a take takes first is [`super::control_timeline`]'s.
//!
//! Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use meridian_changes::scratch::Scratch;
use meridian_changes::seat::Seat;
use meridian_member::floor::{
    raise_for_new_timeline, ControlRecord, Floor, Floors, Look, Raised, Reconnecting,
};
use meridian_member::lease::Wrote;
use meridian_member::member::Count;
use meridian_member::record::Seats;

use super::control_timeline::DroppedAfter;

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// The floor in memory, written by version.
pub(super) struct Held(pub(super) Mutex<Floor>);

/// One floor two members' looks share, as two pods share the ConfigMap.
#[derive(Clone)]
pub(super) struct Shared(pub(super) std::sync::Arc<Held>);

impl Floors for Shared {
    async fn get(&self) -> Result<Option<Floor>, String> {
        self.0.get().await
    }

    async fn update(&self, floor: &Floor) -> Result<Wrote, String> {
        self.0.update(floor).await
    }
}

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
pub(super) fn record_at(tag: &str) -> Scratch {
    meridian_changes::set_clock(std::sync::Arc::new(meridian_clock::SystemClock));
    let seq = COUNTER.fetch_add(1, Ordering::SeqCst);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let url = Scratch::schema(
        &base_url(),
        &format!("floor_{tag}_{nanos}_{}_{seq}", std::process::id()),
    );
    let store = meridian_config::PostgresStore::connect(&url, 1).expect("connects");
    store
        .migrate(&meridian_clock::SystemClock)
        .expect("migrates");
    // As a deployment's first raise leaves the record: every seat take
    // compares with the identity it names (DL 2026-12-21).
    meridian_changes::scratch::answered_here(
        &mut postgres::Client::connect(&url, postgres::NoTls).unwrap(),
    );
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
        never_looked(),
    )
}

/// A look these tests of a standby's read never reach: `newer` reads, and
/// takes nothing.
fn never_looked() -> Look {
    Look::planted(
        |_| Err("not looked at in this test".into()),
        |_| Err("not looked at in this test".into()),
    )
}

/// The store's count seeded in the record at `writer_groups`, as its migrate
/// does.
pub(super) fn seeded(url: &str, store: &str, writer_groups: u32) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let seat = Seat {
        store: store.into(),
        writer_group: 0,
        writer_groups,
    };
    meridian_changes::seat::seed(&mut client, &seat, 0).unwrap();
    meridian_changes::seat::pass_seed(&mut client, store).unwrap();
}

/// The coordinator's ruling (2026-12-13), in place of the member-row
/// inference ruled 2026-11-16: a standby defers its free lease where its
/// writer-group count is not the record's, and only there. Where the rows
/// could not tell a raise from a lowering (run 46082830508), the record
/// can: after a raise the member at the count before it defers at its first
/// look, there or not when the new members came (the old hole 1), whichever
/// group's member is at the raised count (hole 3); after a lowering, the
/// member at the higher count defers. A store the record has no count for
/// yet answers none, which is not another count (DL 2026-12-24, "PR 254:
/// what the third review found, ruled", 1).
#[test]
fn a_member_at_a_count_not_the_records_defers_and_one_at_it_does_not() {
    let url = record_at("newer");
    let (one, two) = (seats_at(&url, "bor", 0, 1), seats_at(&url, "bor", 0, 2));
    let group_one = seats_at(&url, "bor", 1, 2);
    assert_eq!(one.newer(), Ok(Count::NoneYet), "no count seeded yet");
    seeded(&url, "bor", 1);
    assert_eq!(one.newer(), Ok(Count::Own), "at the record's count");
    assert_eq!(
        two.newer(),
        Ok(Count::Another),
        "at a count the record has not got to"
    );
    // The raise.
    seeded(&url, "bor", 2);
    assert_eq!(
        one.newer(),
        Ok(Count::Another),
        "a member at the count before the raise took a free lease from one at the record's"
    );
    assert_eq!(two.newer(), Ok(Count::Own));
    assert_eq!(group_one.newer(), Ok(Count::Own));
    // Another store's count is not this one's: it has none yet.
    assert_eq!(seats_at(&url, "lake", 0, 1).newer(), Ok(Count::NoneYet));
    // The lowering: the rows read alike, the record does not.
    seeded(&url, "bor", 1);
    assert_eq!(
        two.newer(),
        Ok(Count::Another),
        "after a lowering, the higher count defers"
    );
    assert_eq!(one.newer(), Ok(Count::Own));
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
        never_looked(),
    );
    let failed = seats.newer().expect_err("the record not reached");
    assert!(failed.contains("refused"), "{failed}");
}

/// The control database's identity as a test plants it: what the look reads
/// on every session in place of the database's own.
#[derive(Clone)]
pub(super) struct Planted(pub(super) std::sync::Arc<Mutex<String>>);

impl Planted {
    pub(super) fn at(identity: &str) -> Self {
        Self(std::sync::Arc::new(Mutex::new(identity.into())))
    }

    pub(super) fn set(&self, identity: &str) {
        *self.0.lock().unwrap() = identity.into();
    }
}

/// An empty floor, the chart's.
pub(super) fn empty_floor() -> Shared {
    Shared(std::sync::Arc::new(Held(Mutex::new(Floor {
        resource_version: "1".into(),
        ..Floor::default()
    }))))
}

/// `by`'s conductor seat on the record at `url`, looked at through `floor`,
/// the identity read from `identity`.
pub(super) fn conductor_seat(url: &str, floor: &Shared, identity: &Planted, by: &str) -> Seats {
    let planted = identity.clone();
    let look = Look::at(url, floor.clone(), by.into())
        .unwrap()
        .reading_identity(move |_| Ok(planted.0.lock().unwrap().clone()));
    let url = url.to_string();
    Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string()),
        look,
    )
}

/// `f` as a member's take makes it: off a multi-threaded runtime's threads
/// (`block_in_place`), where the look's raise runs on that runtime.
pub(super) fn as_a_member<T>(f: impl FnOnce() -> T) -> T {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let out = runtime.block_on(async { tokio::task::block_in_place(f) });
    drop(runtime);
    out
}

/// The record's generation, and the cause of its newest raise.
pub(super) fn generation_and_cause(url: &str) -> (i32, Option<String>) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let generation: i32 = client
        .query_one("SELECT generation FROM ownership_generation", &[])
        .unwrap()
        .get(0);
    let cause = client
        .query_opt(
            "SELECT cause FROM ownership_change WHERE what = 'generation' ORDER BY sequence DESC LIMIT 1",
            &[],
        )
        .unwrap()
        .map(|row| row.get(0));
    (generation, cause)
}

pub(super) fn account(id: &str) -> meridian_domain::v1::AccountRecord {
    meridian_domain::v1::AccountRecord {
        account_id: id.into(),
        name: id.into(),
        state: meridian_domain::v1::AccountState::Open as i32,
        created_at_ns: 7,
        ..Default::default()
    }
}

pub(super) fn handed(
    member: &str,
    token: meridian_changes::token::Token,
) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        member: member.to_string(),
        token: Some(token),
        ..meridian_changes::TookOver::unnamed("the writer's lease lapsed")
    }
}

/// A login of this test's own on `url`'s schema that holds no seat: what a
/// serving role standing in for a seat holder's login not made is. Let use
/// the schema, never the record's functions. Dropped with what it holds.
struct Seatless {
    name: String,
    url: String,
}

impl Seatless {
    fn on(url: &str) -> Self {
        let name = format!("floor_seatless_{}", std::process::id());
        let schema = schema_of(url);
        let mut admin = postgres::Client::connect(url, postgres::NoTls).unwrap();
        admin
            .batch_execute(&format!(
                "CREATE ROLE {name} LOGIN PASSWORD 'seatless-test' NOSUPERUSER; \
                 GRANT USAGE ON SCHEMA \"{schema}\" TO {name}",
            ))
            .unwrap();
        let config: postgres::Config = url.parse().unwrap();
        let user = config.get_user().unwrap().to_string();
        let password = String::from_utf8(config.get_password().unwrap().to_vec()).unwrap();
        Self {
            url: url.replacen(
                &format!("{user}:{password}@"),
                &format!("{name}:seatless-test@"),
                1,
            ),
            name,
        }
    }
}

/// The schema `url`'s search_path names.
fn schema_of(url: &str) -> String {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    client
        .query_one("SELECT current_schema()::text", &[])
        .unwrap()
        .get(0)
}

impl Drop for Seatless {
    fn drop(&mut self) {
        if let Ok(mut admin) = postgres::Client::connect(&base_url(), postgres::NoTls) {
            let _ = admin.batch_execute(&format!(
                "DROP OWNED BY {name}; DROP ROLE IF EXISTS {name}",
                name = self.name
            ));
        }
    }
}

/// A take on a session that holds no seat -- the serving role, standing in
/// for a seat holder's own login not made on a database somebody else runs
/// (debug-245-r2 cause 4; the coordinator and the CTO, 2026-12-13) -- is
/// refused by name: which login is not made, whose the session is, and the
/// SQL that makes it; not a bare permission error.
#[test]
fn a_take_on_a_session_holding_no_seat_names_the_login_not_made() {
    let url = record_at("seatless");
    let seatless = Seatless::on(&url);
    // Whatever looks first, passing, waiting or raising (the take-over
    // review's finding 2): told by SQLSTATE 42501, typed, and named.
    let planted = |_: &str| Ok(Raised::Won(1));
    let passed = Look::planted(planted, |_| Ok("7350000000000000001/00000001".into()));
    let raising = Look::at(&seatless.url, empty_floor(), "conductor-a".into()).unwrap();
    for looked in [passed, Look::waiting(), raising] {
        let at = seatless.url.clone();
        let seats = Seats::through(
            Seat {
                store: "bor".into(),
                writer_group: 0,
                writer_groups: 1,
            },
            move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
            looked,
        );
        let refused = as_a_member(|| seats.take("bor-0", "a test's take"))
            .map(|taken| taken.token)
            .expect_err("a session holding no seat takes none");
        assert!(refused.no_right() && !refused.refused(), "{refused:?}");
        let refused = refused.to_string();
        assert!(
            refused.contains("meridian_bor")
                && refused.contains(&seatless.name)
                && refused.contains("CREATE ROLE meridian_bor LOGIN")
                && refused.contains(&format!("IN ROLE {}", seatless.name)),
            "the take names the bor's own login, the session's role and the SQL: {refused}"
        );
    }
}

/// T12 (M2 6.1): while the control database does not answer, a take of a
/// seat -- a failover, or a re-take on a new timeline -- is refused naming
/// the control database, and the token the writer took before stays the
/// one it holds: the record is off the commit path, so its writes go on
/// under it. Once the database answers, it re-takes from that token.
#[test]
fn a_take_while_the_control_database_is_silent_is_refused_naming_it() {
    let url = record_at("control_silent");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000001");
    let planted = identity.clone();
    let look = Look::at(&url, floor.clone(), "conductor-a".into())
        .unwrap()
        .reading_identity(move |_| Ok(planted.0.lock().unwrap().clone()));
    let silent = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    // A port nothing listens on: the record's database does not answer.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let (at, cut) = (url.to_string(), silent.clone());
    let seats = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || {
            let to = if cut.load(Ordering::SeqCst) {
                format!("postgres://meridian@127.0.0.1:{closed}/meridian?connect_timeout=2")
            } else {
                at.clone()
            };
            postgres::Client::connect(&to, postgres::NoTls).map_err(|e| e.to_string())
        },
        look,
    );
    let first = as_a_member(|| seats.take("writer-a", "the writer's lease lapsed"))
        .expect("taken while the record answers")
        .token;

    silent.store(true, Ordering::SeqCst);
    for refused in [
        as_a_member(|| {
            seats
                .take("writer-b", "the writer's lease lapsed")
                .map(|_| ())
        })
        .expect_err("a failover while the record is silent"),
        as_a_member(|| {
            seats
                .take_again("writer-a", "a new database timeline", first.epoch)
                .map(|_| ())
        })
        .expect_err("a re-take while the record is silent"),
    ] {
        let words = refused.to_string();
        assert!(
            words.contains(meridian_changes::seat::CONTROL_SILENT),
            "names the control database: {words}"
        );
    }
    // Nothing changed: once the database answers, the writer re-takes from
    // the token it held through the silence.
    silent.store(false, Ordering::SeqCst);
    let again = as_a_member(|| seats.take_again("writer-a", "a new database timeline", 0))
        .expect("re-taken from what it held, once the record answers")
        .token;
    assert!(again > first, "{again:?} after {first:?}");
}

/// T12 (M2 6.1; DL 2026-12-14, "RULING (A) on v32-b1-rows-part3a's
/// questions" (2)): a statement on an open session to the record that runs
/// past its statement timeout is the control database not answering too.
/// The take is refused with the same words as a session not opened, and
/// the writer keeps what it holds; once the record answers, it takes.
#[test]
fn a_take_whose_statement_on_the_record_times_out_is_refused_naming_the_control_database() {
    let url = record_at("control_timed_out");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000001");
    let planted = identity.clone();
    let look = Look::at(&url, floor.clone(), "conductor-a".into())
        .unwrap()
        .reading_identity(move |_| Ok(planted.0.lock().unwrap().clone()));
    let at = url.to_string();
    let seats = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || {
            let mut client =
                postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())?;
            // The serving session's bound, made short for the test.
            client
                .batch_execute("SET statement_timeout = 500")
                .map_err(|e| e.to_string())?;
            Ok(client)
        },
        look,
    );
    let first = as_a_member(|| seats.take("writer-a", "the writer's lease lapsed"))
        .expect("taken while the record answers")
        .token;

    // Another session holds the seat's row: every read of it, FOR SHARE,
    // waits past the session's bound.
    let mut holding = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let mut held = holding.transaction().unwrap();
    held.execute(
        "SELECT 1 FROM ownership_seat WHERE store = 'conductor' AND writer_group = 0 FOR UPDATE",
        &[],
    )
    .unwrap();
    let refusals = [
        as_a_member(|| {
            seats
                .take("writer-b", "the writer's lease lapsed")
                .map(|_| ())
        })
        .expect_err("a failover while the record's statements time out"),
        as_a_member(|| {
            seats
                .take_again("writer-a", "a new database timeline", first.epoch)
                .map(|_| ())
        })
        .expect_err("a re-take while the record's statements time out"),
    ];
    held.rollback().unwrap();
    for refused in refusals {
        assert!(!refused.refused(), "not the record's refusal: {refused}");
        let words = refused.to_string();
        assert!(
            words.contains(meridian_changes::seat::CONTROL_SILENT),
            "names the control database: {words}"
        );
        assert!(
            words.contains("statement timeout"),
            "and what it ran past: {words}"
        );
    }
    let again = as_a_member(|| seats.take_again("writer-a", "a new database timeline", 0))
        .expect("re-taken from what it held, once the record answers")
        .token;
    assert!(again > first, "{again:?} after {first:?}");
}

/// The record's answered identity set to `identity`, none where `None`: as
/// a raise on another identity, or one made before the record kept it,
/// leaves it.
pub(super) fn plant_named(url: &str, identity: Option<&str>) {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .execute(
            "UPDATE ownership_generation SET last_answered_identity = $1",
            &[&identity],
        )
        .unwrap();
}

/// The floor's raises, newest last: each one's generation and cause.
fn listed(floor: &Shared) -> Vec<(u64, String)> {
    floor
        .0
         .0
        .lock()
        .unwrap()
        .raises
        .iter()
        .map(|raise| {
            (
                raise["generation"].as_u64().unwrap(),
                raise["cause"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// DL 2026-12-21, condition 2 (the CTO's red 6): the floor lists the
/// identity and the record names none -- its raise came before the record
/// kept the identity, the dev deployment's case at its upgrade. A raiser
/// raises once more, and takes; the next raiser finds it answered. Before,
/// the floor's entry alone answered it, the record named nothing, and a
/// member that does not raise would wait for ever.
#[test]
fn a_floor_listing_the_identity_the_record_does_not_name_is_raised_once_more() {
    let url = record_at("own_unnamed");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000002");
    let a = conductor_seat(&url, &floor, &identity, "conductor-a");
    let first = as_a_member(|| a.take("writer-a", "a start").map(|taken| taken.token)).unwrap();
    assert_eq!(first.generation, 2);
    plant_named(&url, None);

    let b = conductor_seat(&url, &floor, &identity, "conductor-b");
    let second = as_a_member(|| b.take("writer-b", "a start").map(|taken| taken.token)).unwrap();
    assert_eq!(second.generation, 3, "raised once more");
    assert_eq!(
        listed(&floor),
        vec![
            (2, "control-first-identity".to_string()),
            (3, "control-timeline".to_string())
        ]
    );

    let c = conductor_seat(&url, &floor, &identity, "conductor-c");
    let third = as_a_member(|| c.take("writer-c", "a start").map(|taken| taken.token)).unwrap();
    assert_eq!(third.generation, 3, "answered: nothing raised again");
    assert_eq!(listed(&floor).len(), 2);
}

/// The CTO's red 5: a 6.4 raise lost with its tail. The floor holds its
/// generation; the record, on the next timeline, holds the generation
/// before it and names the identity before it. A member that raises
/// nothing is refused by the take's own compare and takes nothing; the
/// raiser raises above the floor, and the member then takes.
#[test]
fn a_raise_lost_with_its_tail_holds_takes_until_the_raiser_raises_above_the_floor() {
    let url = record_at("own_lost_tail");
    seeded(&url, "conductor", 1);
    let old = "7350000000000000009/00000001";
    postgres::Client::connect(&url, postgres::NoTls)
        .unwrap()
        .execute("UPDATE ownership_generation SET generation = 2", &[])
        .unwrap();
    plant_named(&url, Some(old));
    let floor = empty_floor();
    {
        let mut held = floor.0 .0.lock().unwrap();
        held.floor = 3;
        held.raises = vec![
            serde_json::json!({"generation": 2, "cause": "control-first-identity",
                               "database_identity": old, "at": "t", "by": "x"}),
            serde_json::json!({"generation": 3, "cause": "control-timeline",
                               "database_identity": "7350000000000000009/00000002",
                               "at": "t", "by": "x"}),
        ];
    }
    let at = url.clone();
    let waiter = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
        Look::planted(|_| Ok(Raised::Answered(2)), |_| Ok("passed".into())),
    );
    let refused = as_a_member(|| waiter.take("waiter-a", "a start"))
        .expect_err("the record names the identity before the tail's");
    assert!(
        refused.to_string().contains(&format!("names {old}")),
        "{refused}"
    );

    let identity = Planted::at("7350000000000000001/00000003");
    let raiser = conductor_seat(&url, &floor, &identity, "conductor-a");
    let raised =
        as_a_member(|| raiser.take("writer-a", "a start").map(|taken| taken.token)).unwrap();
    assert_eq!(raised.generation, 4, "above the floor's 3");
    // Its lease, granted again: writer-a took the seat since (M2 I5).
    waiter.granted();
    let taken = as_a_member(|| waiter.take("waiter-a", "a start").map(|taken| taken.token))
        .expect("the record names the server's identity now");
    assert_eq!(taken.generation, 4);
}

/// DL 2026-12-21, condition 4 (the 2026-12-20 red): a writer with no lease
/// takes its seat at each start, as the process it is. A restart takes it
/// again at a higher token, one change row a start, and the writer before
/// it is the seat's holder no longer; neither adopts.
#[test]
fn a_writer_with_no_lease_takes_its_seat_again_at_each_start() {
    let url = record_at("own_start");
    seeded(&url, "street", 1);
    let start = |holder: &str| {
        // The URL's text, not a clone of the schema: a take leaves its
        // `Seats` as the process's re-take (`seat::retake_through`), kept
        // for the life of the process, and a clone kept there would never
        // drop the schema.
        let at = url.to_string();
        let seats = Seats::through(
            Seat {
                store: "street".into(),
                writer_group: 0,
                writer_groups: 1,
            },
            move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
            Look::waiting(),
        );
        let (_never, told) = tokio::sync::watch::channel(false);
        let raised = std::sync::Mutex::new(None);
        let epoch = meridian_member::member::Holding::started("street", seats, holder)
            .epoch(
                &told,
                || panic!("a record is named: nothing adopted"),
                || panic!("a record is named: nothing adopted"),
                || Ok(()),
                (
                    |by| {
                        assert_eq!(by.why, meridian_changes::STARTED);
                        *raised.lock().unwrap() = by.token;
                        Ok(by.token.map_or(0, |token| token.epoch))
                    },
                    || {},
                ),
            )
            .unwrap()
            .expect("not told to stop");
        (
            epoch,
            raised.into_inner().unwrap().expect("a token to raise to"),
        )
    };
    let (first, first_token) = start("street-0_1");
    let (second, second_token) = start("street-0_2");
    assert!(
        second > first,
        "a restart's token is higher: {second} after {first}"
    );
    assert_eq!(first_token.generation, second_token.generation);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let holder: Option<String> = client
        .query_one(
            "SELECT holder FROM ownership_seat WHERE store = 'street' AND writer_group = 0",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(holder.as_deref(), Some("street-0_2"));
    let taken: i64 = client
        .query_one(
            "SELECT count(*) FROM ownership_change WHERE what = 'seat:street/0' AND cause = $1",
            &[&meridian_changes::STARTED],
        )
        .unwrap()
        .get(0);
    assert_eq!(taken, 2, "one change row a start");
}

/// M2 2.5 rule 2 ("No member takes a seat, serves or places an account or
/// item in a store until that store's seed has passed. The pass is one
/// state, read from the record"; F2), review-rows-pr1-R2 F1: the book over
/// two databases, its first migrate container's seed written and the
/// second's not. A writer with no lease starting then waits in place,
/// taking nothing, and an account whose journals are in the second
/// database is placed nowhere. Once the second container seeds and checks,
/// the writer takes its seat, after the pass, and the account is where its
/// journals put it. Before, the take succeeded on the first container's
/// shape, and the placement made the account a row of its own choosing.
#[test]
fn a_writer_starting_before_its_stores_seed_has_passed_waits_and_nothing_is_placed() {
    use meridian_changes::account::{self, Placed};
    use meridian_changes::assignment::{self, Head};
    let url = record_at("seed_pass");
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let head = |item: &str| Head {
        item: item.into(),
        writer_group: 0,
        epoch: 5,
        valid_from_ns: None,
        written: true,
        named: true,
    };
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    // Database 0's container: its seat, its partition.
    meridian_changes::seat::seed(&mut record, &seat, 5).unwrap();
    assignment::seed_head(&mut record, "bor", 0, &head("P-zero")).unwrap();

    let refused = account::place(&mut record, "ACC-ONE", "P-zero")
        .expect_err("the book's seed has not passed");
    assert!(refused.contains("seed has not passed"), "{refused}");
    let at = url.to_string();
    let seats = move || {
        let at = at.clone();
        Seats::through(
            Seat {
                store: "bor".into(),
                writer_group: 0,
                writer_groups: 1,
            },
            move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
            Look::waiting(),
        )
    };
    let refused = as_a_member(|| seats().take("bor-0_0", "a start"))
        .expect_err("the book's seed has not passed");
    assert!(
        refused.to_string().contains("seed has not passed"),
        "{refused}"
    );

    let (stop, told) = tokio::sync::watch::channel(false);
    let (said, heard) = std::sync::mpsc::channel();
    let starting = seats();
    let writer = std::thread::spawn(move || {
        let taken = meridian_member::member::Holding::started("bor", starting, "bor-0_1").epoch(
            &told,
            || panic!("a record is named: nothing adopted"),
            || panic!("a record is named: nothing adopted"),
            || Ok(()),
            (|by| Ok(by.token.map_or(0, |token| token.epoch)), || {}),
        );
        let _ = said.send(taken);
    });
    let early = heard.recv_timeout(std::time::Duration::from_secs(4));
    let rows = |record: &mut postgres::Client, sql: &str| -> i64 {
        record.query_one(sql, &[]).unwrap().get(0)
    };
    if early.is_ok() {
        let _ = stop.send(true);
        writer.join().unwrap();
        panic!("it took its seat before the seed passed: {early:?}");
    }
    assert_eq!(
        rows(
            &mut record,
            "SELECT count(*) FROM ownership_account WHERE account_id = 'ACC-ONE'"
        ),
        0,
        "placed before the book's seed passed"
    );
    assert_eq!(
        rows(
            &mut record,
            "SELECT count(*) FROM ownership_seat WHERE store = 'bor' AND holder IS NOT NULL"
        ),
        0,
        "a seat taken before the book's seed passed"
    );

    // Database 1's container, the last: its seat, partition and account,
    // then the check, which passes the seed.
    meridian_changes::seat::seed(&mut record, &seat, 5).unwrap();
    assignment::seed_head(&mut record, "bor", 1, &head("P-one")).unwrap();
    account::seed_valid_from(
        &mut record,
        &[Placed {
            account: "ACC-ONE".into(),
            partition: "P-one".into(),
            valid_from_ns: None,
        }],
    )
    .unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").expect("every database seeded");

    let taken = heard
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("it took its seat once the seed passed");
    let _ = stop.send(true);
    writer.join().unwrap();
    assert!(taken.unwrap().is_some_and(|epoch| epoch > 5));
    assert_eq!(
        account::place(&mut record, "ACC-ONE", "P-zero").unwrap(),
        "P-one"
    );
    // No seat's change row precedes the pass but the seed's own (T23).
    let passed = rows(
        &mut record,
        "SELECT sequence FROM ownership_change WHERE what = 'seed:bor' AND became = 'passed'",
    );
    assert_eq!(
        rows(
            &mut record,
            &format!(
                "SELECT count(*) FROM ownership_change WHERE what LIKE 'seat:bor/%' \
                 AND cause <> 'seed' AND sequence < {passed}"
            ),
        ),
        0
    );
}

/// M2 4.7 step 3, 6.4, 2.5 (DL 2026-12-23, F2): a raise of the generation
/// clears every seat and keeps its epoch, which names its last holder. A
/// seed after it -- the next upgrade's migrate -- keeps it too, whatever
/// epoch it is given, and that holder takes its seat again, above the epoch
/// given. Before, the seed raised the cleared seat, and its holder's
/// re-take was refused at every look from then on.
#[test]
fn a_seat_a_raise_cleared_is_its_last_holders_to_take_again_after_a_seed() {
    let url = record_at("seed_cleared");
    seeded(&url, "bor", 1);
    let seat = Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let connect = {
        let url = url.to_string();
        move || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string())
    };
    let seats = Seats::through(
        seat.clone(),
        connect.clone(),
        Look::at(&url, empty_floor(), "bor-0".into()).unwrap(),
    );
    let first = as_a_member(|| seats.take("bor-0", "a test's take"))
        .expect("taken")
        .token;
    let mut client = connect().unwrap();
    client
        .execute(
            "SELECT ownership_raise_generation('control-timeline', NULL, $1, $2)",
            &[
                &i64::from(first.generation),
                &i64::from(first.generation + 1),
            ],
        )
        .expect("the generation raised");
    let given = first.epoch + 4;
    meridian_changes::seat::seed(&mut client, &seat, given as i64).expect("seeded");
    let cleared = meridian_changes::seat::now(&mut client, &seat).unwrap();
    assert_eq!(
        (cleared.holder, cleared.epoch),
        (None, first.epoch),
        "cleared, at the epoch its last holder took it at"
    );
    let again = as_a_member(|| seats.take_again("bor-0", "a new database timeline", 0))
        .expect("its last holder takes it again")
        .token;
    assert!(
        again.epoch > given,
        "minted above the epoch given: {again:?}"
    );
    let now = meridian_changes::seat::now(&mut client, &seat).unwrap();
    assert_eq!(
        (now.holder.as_deref(), now.epoch, now.generation),
        (Some("bor-0"), again.epoch, first.generation + 1)
    );
}

/// How another member took a writer's seat while the writer's own take was
/// in flight.
#[derive(Clone, Copy)]
pub(super) enum TookMeanwhile {
    /// Between the writer's read of the seat and its compare-and-set: the
    /// record refuses the take, another took it.
    BeforeTheCompare,
    /// After the writer's take, whose answer was lost, and before its
    /// read-back, which finds the seat another's.
    BeforeTheReadBack,
    /// Between the writer's read and its compare-and-set, and the writer's
    /// read of the seat after the refusal fails (R4 F6 b).
    BeforeTheCompareUnread,
    /// No other: the seed ran between the writer's read and its
    /// compare-and-set, given an epoch above the held seat's (R4 F6 a).
    SeededBeforeTheCompare,
}

/// Review rows PR 1 R2 F2 (M2 I5 as ruled 2026-12-20: a writer with no
/// lease deposed "does not take that seat again ... in the same process";
/// the newer start deposes the older one): a writer with no lease starting
/// while another member takes the same seat is answered that another took
/// it. That refusal is final for its process: it stops, takes the seat
/// nothing more, and the other keeps it; the writer's next start takes it.
/// The other's take is planted on the writer's sessions -- a function of
/// the same name earlier on its search path, as the read-back's failover is
/// above. Before, the refusal was waited on as one not settled, and the
/// writer's next look took the seat back, deposing the other.
pub(super) fn deposed_at_its_start_stops_and_never_takes_the_seat_again(
    tag: &str,
    how: TookMeanwhile,
) {
    let url = record_at(tag);
    seeded(&url, "street", 1);
    let seat = Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let mut setup = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let schema: String = setup
        .query_one("SELECT current_schema()", &[])
        .unwrap()
        .get(0);
    let lost = format!("{schema}_lost");
    let _dropped = DroppedAfter((*url).to_string(), lost.clone());
    // A plant that acts once a session: its first read of the seat.
    let once = "coalesce(current_setting('meridian.planted', true), '') = ''";
    let planted = match how {
        TookMeanwhile::SeededBeforeTheCompare | TookMeanwhile::BeforeTheCompareUnread => format!(
            "CREATE FUNCTION {lost}.ownership_seat_now(s text, g integer,
                 OUT holder text, OUT epoch bigint, OUT generation integer,
                 OUT writer_groups integer)
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT {once} AND {unread} THEN
                     RAISE EXCEPTION 'the read after the refusal is lost';
                 END IF;
                 SELECT n.holder, n.epoch, n.generation, n.writer_groups
                   INTO holder, epoch, generation, writer_groups
                   FROM {schema}.ownership_seat_now(s, g) n;
                 IF {once} THEN
                     PERFORM set_config('meridian.planted', '1', false);
                     {act};
                 END IF;
             END $$;",
            unread = matches!(how, TookMeanwhile::BeforeTheCompareUnread),
            act = if matches!(how, TookMeanwhile::SeededBeforeTheCompare) {
                format!("PERFORM {schema}.ownership_seed_seat(s, writer_groups, g, epoch + 5)")
            } else {
                format!(
                    "PERFORM {schema}.ownership_take_seat(s, g, writer_groups, holder, epoch, \
                     'street-0_2', 'another start')"
                )
            },
        ),
        TookMeanwhile::BeforeTheCompare => format!(
            "CREATE FUNCTION {lost}.ownership_seat_now(s text, g integer,
                 OUT holder text, OUT epoch bigint, OUT generation integer,
                 OUT writer_groups integer)
             LANGUAGE plpgsql AS $$
             BEGIN
                 SELECT n.holder, n.epoch, n.generation, n.writer_groups
                   INTO holder, epoch, generation, writer_groups
                   FROM {schema}.ownership_seat_now(s, g) n;
                 PERFORM {schema}.ownership_take_seat(s, g, writer_groups, holder, epoch,
                                                       'street-0_2', 'another start');
             END $$;"
        ),
        TookMeanwhile::BeforeTheReadBack => format!(
            "CREATE FUNCTION {lost}.ownership_take_seat(store text, writer_group integer,
                 writer_groups integer, expected_holder text, expected_epoch bigint,
                 holder text, why text)
             RETURNS TABLE (generation integer, epoch bigint) LANGUAGE sql AS $$
                 SELECT NULL::integer, t.epoch
                   FROM {schema}.ownership_take_seat(store, writer_group, writer_groups,
                        expected_holder, expected_epoch, holder, why) t
             $$;"
        ),
    };
    setup
        .batch_execute(&format!("CREATE SCHEMA {lost}; {planted}"))
        .unwrap();
    if matches!(how, TookMeanwhile::SeededBeforeTheCompare) {
        let connect =
            || postgres::Client::connect(&url, postgres::NoTls).map_err(|e| e.to_string());
        meridian_changes::seat::take_items(&connect, &seat, "street-0_0", "an older start")
            .unwrap();
    }
    let sessions = std::sync::Arc::new(AtomicU64::new(0));
    let (opened, at, other) = (
        std::sync::Arc::clone(&sessions),
        url.to_string(),
        seat.clone(),
    );
    let seats = Seats::through(
        seat,
        move || {
            let connect =
                || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string());
            let mut client = connect()?;
            match opened.fetch_add(1, Ordering::SeqCst) {
                0 => client
                    .batch_execute(&format!("SET search_path = {lost}, {schema}"))
                    .map_err(|e| e.to_string())?,
                1 if matches!(how, TookMeanwhile::BeforeTheReadBack) => {
                    meridian_changes::seat::take_items(
                        &connect,
                        &other,
                        "street-0_2",
                        "another start",
                    )
                    .map_err(|not| not.to_string())?;
                }
                _ => {}
            }
            Ok(client)
        },
        Look::waiting(),
    );
    let (stop, told) = tokio::sync::watch::channel(false);
    let (said, heard) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let taken = meridian_member::member::Holding::started("street", seats, "street-0_1").epoch(
            &told,
            || panic!("a record is named: nothing adopted"),
            || panic!("a record is named: nothing adopted"),
            || Ok(()),
            (|by| Ok(by.token.map_or(0, |token| token.epoch)), || {}),
        );
        let _ = said.send(taken);
    });
    let ended = heard.recv_timeout(meridian_member::WAIT_AGAIN_AFTER * 3);
    let _ = stop.send(true);
    writer.join().unwrap();
    let ended = ended.unwrap_or_else(|_| heard.recv().unwrap());
    let holder: Option<String> = setup
        .query_one(
            "SELECT holder FROM ownership_seat WHERE store = 'street' AND writer_group = 0",
            &[],
        )
        .unwrap()
        .get(0);
    if matches!(how, TookMeanwhile::SeededBeforeTheCompare) {
        assert_eq!(
            holder.as_deref(),
            Some("street-0_1"),
            "a seed leaves a held seat: the writer's take wins; it ended {ended:?}"
        );
        let causes: Vec<String> = setup
            .query(
                "SELECT cause FROM ownership_change WHERE what = 'seat:street/0' \
                 ORDER BY sequence",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert!(
            causes.len() == 2 && causes.iter().all(|cause| cause != "seed"),
            "the two takes, and no seed's raise: {causes:?}"
        );
        return;
    }
    assert_eq!(
        holder.as_deref(),
        Some("street-0_2"),
        "the other keeps the seat; the writer ended {ended:?}"
    );
    let taken: i64 = setup
        .query_one(
            "SELECT count(*) FROM ownership_change WHERE what = 'seat:street/0' \
             AND became LIKE 'street-0\\_1@%'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        taken, 0,
        "the writer took the seat back in the same process"
    );
    let said = ended.expect_err("its start ends refused, final for its process");
    assert!(said.contains("another took it"), "{said}");
}

#[test]
fn a_writer_with_no_lease_refused_another_took_its_seat_at_its_start_stops() {
    deposed_at_its_start_stops_and_never_takes_the_seat_again(
        "deposed_compare",
        TookMeanwhile::BeforeTheCompare,
    );
}

#[test]
fn a_writer_with_no_lease_whose_lost_takes_read_back_finds_another_holder_stops() {
    deposed_at_its_start_stops_and_never_takes_the_seat_again(
        "deposed_read_back",
        TookMeanwhile::BeforeTheReadBack,
    );
}
