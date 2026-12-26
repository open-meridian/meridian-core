//! Each component's own login and its session's bounds, against Postgres
//! (the resilience spec's section 10a, "The database"; ruled 2026-11-11).
//!
//! Run by `make test-store`; fails loudly without a database. A serving
//! process's login and bounds are its whole process's, so each test here
//! runs in a process of its own, as nextest runs every test.

use std::sync::Arc;
use std::time::{Duration, Instant};

use meridian_bus::{Bus, MemoryBackend};

fn base_url() -> String {
    std::env::var("MERIDIAN_TEST_DATABASE_URL").expect(
        "MERIDIAN_TEST_DATABASE_URL is not set. These tests need a real Postgres; \
         run them with `make test-store`.",
    )
}

/// A connection on `url` as a serving component's: through
/// database_config, as every store's pool's is. Off the async runtime's
/// workers, as a handler is.
fn connect(url: &str) -> Result<postgres::Client, String> {
    let config = meridian_changes::database_config(url).map_err(|failed| failed.to_string())?;
    config
        .connect(meridian_changes::tls::database_tls().map_err(|failed| failed.to_string())?)
        .map_err(|failed| meridian_changes::serving::described(&failed))
}

/// A component's query that runs past its statement_timeout is cancelled
/// by the database and answered with that component's own refusal for
/// load, with a retry-after; another component's request is answered all
/// the while.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_query_is_cancelled_with_its_components_own_refusal_and_the_others_answer() {
    meridian_changes::serving::serve_as("lake", Some(256 * 1024 * 1024));
    let (timeout, work_mem, jit) = tokio::task::block_in_place(|| {
        let mut session = connect(&base_url()).unwrap();
        let mut said = |name: &str| -> String {
            session
                .query_one(&format!("SHOW {name}"), &[])
                .unwrap()
                .get(0)
        };
        (said("statement_timeout"), said("work_mem"), said("jit"))
    });
    assert_eq!(timeout, "5s");
    assert_eq!(work_mem, "4MB");
    // Never compiled: a compile is not interrupted, so it would outrun the
    // statement_timeout that bounds the statement.
    assert_eq!(jit, "off");

    let bus = Arc::new(Bus::single(
        "tests-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    bus.serve("platform.lake.query.slow-read", move |_| {
        let mut conn = connect(&base_url())?;
        conn.query_one("SELECT pg_sleep(8)", &[])
            .map_err(|failed| meridian_changes::serving::described(&failed))?;
        Ok(("meridian.v1.Empty".into(), Vec::new()))
    });
    bus.serve("platform.book.query.quick-read", move |_| {
        let mut conn = connect(&base_url())?;
        conn.query_one("SELECT 1", &[])
            .map_err(|failed| meridian_changes::serving::described(&failed))?;
        Ok(("meridian.v1.Empty".into(), Vec::new()))
    });

    let began = Instant::now();
    let asking = {
        let bus = Arc::clone(&bus);
        tokio::spawn(async move {
            bus.call(
                "platform.lake.query.slow-read",
                "meridian.v1.Empty",
                Vec::new(),
                None,
                Some(Duration::from_secs(15)),
            )
            .await
        })
    };
    // Meanwhile another component's read is answered, at once.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let quick_began = Instant::now();
    bus.call(
        "platform.book.query.quick-read",
        "meridian.v1.Empty",
        Vec::new(),
        None,
        Some(Duration::from_secs(5)),
    )
    .await
    .expect("the other component's read is answered");
    assert!(quick_began.elapsed() < Duration::from_secs(2));

    let refused = match asking.await.unwrap() {
        Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => detail,
        other => panic!("the long query is cancelled with a refusal: {other:?}"),
    };
    let took = began.elapsed();
    assert!(
        took >= Duration::from_secs(5) && took < Duration::from_secs(8),
        "cancelled at its statement_timeout, after {took:?}"
    );
    assert!(
        refused.contains("statement_timeout"),
        "the lake's own refusal for load: {refused}"
    );
    assert_eq!(
        meridian_bus::refusal_retry_after(&refused),
        Some(5),
        "{refused}"
    );
}

/// A serving component given the serving role's URL connects as its own
/// login once it is made -- a member of the serving role, its password, the
/// serving session's statement_timeout and `jit` off on it, whatever
/// options its session starts with -- and the preflight names none missing.
#[test]
fn a_component_connects_as_its_own_login_a_member_of_the_serving_role() {
    let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls)
        .expect("could not reach the test database");
    let database: String = admin
        .query_one("SELECT current_database()", &[])
        .unwrap()
        .get(0);
    // Roles are the server's: the rights tests (database_rights.rs) make
    // these at the same moment in other processes, under this lock.
    admin
        .execute("SELECT pg_advisory_lock(7351042)", &[])
        .expect("the provisioning lock");
    admin
        .batch_execute(
            "DO $$ BEGIN
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'meridian_app') THEN
                 CREATE ROLE meridian_app LOGIN PASSWORD 'serving-test';
               END IF;
             END $$;
             ALTER ROLE meridian_app WITH LOGIN PASSWORD 'serving-test';",
        )
        .unwrap();
    meridian_changes::serving::ensure_logins(
        &mut admin,
        "meridian_app",
        "serving-test",
        &format!("\"{database}\""),
    )
    .expect("the components' logins are made");
    admin
        .execute("SELECT pg_advisory_unlock(7351042)", &[])
        .expect("the provisioning lock let go");
    let serving: postgres::Config = base_url()
        .replacen("meridian:meridian@", "meridian_app:serving-test@", 1)
        .parse()
        .unwrap();
    assert_eq!(
        meridian_changes::serving::logins_not_serving(&serving, "meridian_app"),
        Some(Vec::new()),
        "each login serves in the serving role's place"
    );

    meridian_changes::serving::serve_as("bor", Some(512 * 1024 * 1024));
    let url = format!(
        "postgres://meridian_app:serving-test@{}/{database}",
        base_url()
            .rsplit_once('@')
            .map(|(_, rest)| rest.split('/').next().unwrap_or_default().to_string())
            .unwrap()
    );
    let mut conn = connect(&url).unwrap();
    let row = conn
        .query_one(
            "SELECT current_user::text, pg_has_role(current_user, 'meridian_app', 'MEMBER'), \
                    current_setting('statement_timeout')",
            &[],
        )
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "meridian_bor");
    assert!(row.get::<_, bool>(1));
    assert_eq!(row.get::<_, String>(2), "5s");

    // The login's own settings, on a session that names no options: what a
    // login made before `jit` was set on it is given by the next migration.
    let plain = url.replacen("meridian_app", "meridian_bor", 1);
    let mut session = postgres::Client::connect(&plain, postgres::NoTls).unwrap();
    let row = session
        .query_one(
            "SELECT current_setting('statement_timeout'), current_setting('jit')",
            &[],
        )
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "5s");
    assert_eq!(row.get::<_, String>(1), "off");
}

/// A serving role of the test's own, named otherwise than `meridian_app`,
/// as first run lets the wizard name it: a login that may not create, with
/// the serving role's password, each component's login a member of it.
/// Dropped with its memberships.
struct NamedServing {
    name: String,
}

impl NamedServing {
    fn made(admin: &mut postgres::Client, database: &str) -> Self {
        let name = format!("serving_named_{}", std::process::id());
        admin
            .execute("SELECT pg_advisory_lock(7351042)", &[])
            .expect("the provisioning lock");
        admin
            .batch_execute(&format!(
                "CREATE ROLE {name} LOGIN PASSWORD 'serving-test' NOSUPERUSER"
            ))
            .unwrap();
        meridian_changes::serving::ensure_logins(
            admin,
            &name,
            "serving-test",
            &format!("\"{database}\""),
        )
        .expect("the components' logins are made");
        admin
            .execute("SELECT pg_advisory_unlock(7351042)", &[])
            .expect("the provisioning lock let go");
        Self { name }
    }
}

impl Drop for NamedServing {
    fn drop(&mut self) {
        if let Ok(mut admin) = postgres::Client::connect(&base_url(), postgres::NoTls) {
            let _ = admin.execute("SELECT pg_advisory_lock(7351042)", &[]);
            let _ = admin.batch_execute(&format!("DROP ROLE {}", self.name));
            let _ = admin.execute("SELECT pg_advisory_unlock(7351042)", &[]);
        }
    }
}

/// review-b1-pr2-4a F4 (c): a serving role named otherwise than
/// `meridian_app` -- first run lets it be named -- is still the serving
/// role: a serving component given its URL connects as its own login, a
/// member of it.
#[test]
fn a_component_connects_as_its_own_login_under_a_serving_role_named_otherwise() {
    let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls)
        .expect("could not reach the test database");
    let database: String = admin
        .query_one("SELECT current_database()", &[])
        .unwrap()
        .get(0);
    let named = NamedServing::made(&mut admin, &database);

    meridian_changes::serving::serve_as("street", Some(512 * 1024 * 1024));
    let url = format!(
        "postgres://{}:serving-test@{}/{database}",
        named.name,
        base_url()
            .rsplit_once('@')
            .map(|(_, rest)| rest.split('/').next().unwrap_or_default().to_string())
            .unwrap()
    );
    let mut conn = connect(&url).unwrap();
    let row = conn
        .query_one(
            "SELECT current_user::text, pg_has_role(current_user, $1::text::name, 'MEMBER')",
            &[&named.name],
        )
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "meridian_street");
    assert!(row.get::<_, bool>(1));
}

/// A role that may create -- the record's owner, or a deployment's one
/// login for both -- is no serving role: a serving component given its URL
/// connects as it, and is not kept waiting for a login of its own.
#[test]
fn a_component_given_a_role_that_may_create_connects_as_that_role_at_once() {
    meridian_changes::serving::serve_as("lake", Some(256 * 1024 * 1024));
    let began = Instant::now();
    let mut conn = connect(&base_url()).unwrap();
    let user: String = conn
        .query_one("SELECT current_user::text", &[])
        .unwrap()
        .get(0);
    let base: postgres::Config = base_url().parse().unwrap();
    assert_eq!(Some(user.as_str()), base.get_user());
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "connected after {:?}",
        began.elapsed()
    );
}

/// The coordinator and the CTO, 2026-12-13 (A4): each component's login is
/// tried as the component tries it -- the serving role's password, then
/// its membership -- not looked for by name: a login made with another
/// password, or no member of the serving role, fails 60 s into a migrate
/// exactly as one not made does. A role that may create is no serving
/// role, and needs none.
#[test]
fn each_components_login_is_tried_with_the_serving_password_and_its_membership() {
    let mut admin = postgres::Client::connect(&base_url(), postgres::NoTls)
        .expect("could not reach the test database");
    let database: String = admin
        .query_one("SELECT current_database()", &[])
        .unwrap()
        .get(0);
    let named = NamedServing::made(&mut admin, &database);
    let at = |role: &str, password: &str| -> postgres::Config {
        base_url()
            .replacen("meridian:meridian@", &format!("{role}:{password}@"), 1)
            .parse()
            .unwrap()
    };
    assert_eq!(
        meridian_changes::serving::logins_not_serving(
            &at(&named.name, "serving-test"),
            &named.name
        ),
        Some(Vec::new()),
        "each login made a member of the serving role, with its password"
    );

    // A serving role of its own password, no component's login a member.
    let bare = format!("serving_bare_{}", std::process::id());
    admin
        .execute("SELECT pg_advisory_lock(7351042)", &[])
        .expect("the provisioning lock");
    admin
        .batch_execute(&format!(
            "CREATE ROLE {bare} LOGIN PASSWORD 'bare-test' NOSUPERUSER"
        ))
        .unwrap();
    admin
        .execute("SELECT pg_advisory_unlock(7351042)", &[])
        .expect("the provisioning lock let go");
    let missing = meridian_changes::serving::logins_not_serving(&at(&bare, "bare-test"), &bare);
    // And one whose password is the components' but none of them its member.
    admin
        .batch_execute(&format!("ALTER ROLE {bare} PASSWORD 'serving-test'"))
        .unwrap();
    let not_members =
        meridian_changes::serving::logins_not_serving(&at(&bare, "serving-test"), &bare);
    let _ = admin.batch_execute(&format!("DROP ROLE {bare}"));
    let every: Vec<String> = meridian_changes::serving::COMPONENTS
        .iter()
        .map(|c| meridian_changes::serving::login_of(c))
        .collect();
    assert_eq!(missing, Some(every.clone()), "refused: another password");
    assert_eq!(not_members, Some(every), "let in, and no member of it");

    // The test's superuser may create: no serving role, no login needed.
    let base: postgres::Config = base_url().parse().unwrap();
    assert_eq!(
        meridian_changes::serving::logins_not_serving(&base, base.get_user().unwrap()),
        None
    );
}

/// Review rows PR 1 R4 F4 (M2 2.5: "v32 members come up and stand by"): a
/// take refused for what time settles -- the record holding no shape for
/// the store yet, or its seed not passed -- is typed not yet, apart from a
/// final refusal such as a count not the record's. A writer that took its
/// lease gives it back and stands by again on it, and never ends its
/// process. Before, both were refusals like any other, and the leased
/// writer gave its lease back and ended: CrashLoopBackOff through the
/// migrate.
#[test]
fn a_take_refused_for_what_time_settles_is_not_yet_and_a_final_one_is_not() {
    let url = super::floor::record_at("not_yet");
    let take = |groups: u32| {
        super::floor::as_a_member(|| {
            meridian_member::record::Seats::through(
                meridian_changes::seat::Seat {
                    store: "street".into(),
                    writer_group: 0,
                    writer_groups: groups,
                },
                {
                    let at = url.to_string();
                    move || {
                        postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())
                    }
                },
                meridian_member::floor::Look::waiting(),
            )
            .take("street-0_1", "a start")
        })
        .expect_err("refused")
    };
    let no_shape = format!("{:?}", take(1));
    assert!(no_shape.starts_with("NotYet("), "no shape yet: {no_shape}");
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let seat = meridian_changes::seat::Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    meridian_changes::seat::seed(&mut record, &seat, 0).unwrap();
    let not_passed = format!("{:?}", take(1));
    assert!(
        not_passed.starts_with("NotYet("),
        "seed not passed: {not_passed}"
    );
    meridian_changes::seat::pass_seed(&mut record, "street").unwrap();
    let another_count = format!("{:?}", take(2));
    assert!(
        another_count.starts_with("Refused(") && another_count.contains("not the owner"),
        "a count not the record's is final: {another_count}"
    );
}

/// Review rows PR 1 R4 F6 (a), as ruled 2026-12-23 (F1): a seed between a
/// starting writer's read and its compare-and-set leaves a held seat as the
/// writer read it, whatever epoch it is given, and the writer's first take
/// wins. A held seat at a higher epoch is always another's take.
#[test]
fn a_seed_between_a_writers_read_and_its_take_leaves_a_held_seat_and_the_first_take_wins() {
    super::floor::deposed_at_its_start_stops_and_never_takes_the_seat_again(
        "seeded_compare",
        super::floor::TookMeanwhile::SeededBeforeTheCompare,
    );
}

/// Review rows PR 1 R4 F6 (b): a writer whose take was refused and whose
/// read of the seat after it failed does not take from a holder other than
/// the one it first read, until its next start: another took it meanwhile.
/// Before, the refusal was waited on as one not settled, and the next try
/// took the seat from the other.
#[test]
fn a_writer_whose_read_after_a_refused_take_failed_never_takes_from_another_holder() {
    super::floor::deposed_at_its_start_stops_and_never_takes_the_seat_again(
        "deposed_unread",
        super::floor::TookMeanwhile::BeforeTheCompareUnread,
    );
}

/// The CTO's ruling of 2026-12-24 on PR 254, R4, test 5 (M2 4.1 step 4: a
/// member deposed by another's compare-and-set does not take that seat
/// again "under the same Lease grant"): a new Lease grant forgets the seat
/// as a take under the last one read it. A member's take is refused,
/// another having taken the seat between its read and its compare-and-set,
/// and its read of the seat after fails: under that grant it takes from no
/// other holder, as before (R4 F6 b). Its Lease given back and granted
/// anew, it takes the seat. Before, what the lost take read was kept until
/// the process ended, and its next rightful take, perhaps hours later, was
/// answered "another took it" and ended the process.
#[test]
fn a_new_lease_grant_forgets_the_seat_a_lost_take_read() {
    use meridian_changes::seat::{NotTaken, Seat};
    use std::sync::atomic::{AtomicU64, Ordering};
    let url = super::floor::record_at("grant_anew");
    super::floor::seeded(&url, "street", 1);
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
    let _dropped = super::control_timeline::DroppedAfter((*url).to_string(), lost.clone());
    // On the member's first session: its first read of the seat is
    // followed by another member's take, and its second is lost.
    let once = "coalesce(current_setting('meridian.planted', true), '') = ''";
    setup
        .batch_execute(&format!(
            "CREATE SCHEMA {lost};
             CREATE FUNCTION {lost}.ownership_seat_now(s text, g integer,
                 OUT holder text, OUT epoch bigint, OUT generation integer,
                 OUT writer_groups integer)
             LANGUAGE plpgsql AS $$
             BEGIN
                 IF NOT {once} THEN
                     RAISE EXCEPTION 'the read after the refusal is lost';
                 END IF;
                 SELECT n.holder, n.epoch, n.generation, n.writer_groups
                   INTO holder, epoch, generation, writer_groups
                   FROM {schema}.ownership_seat_now(s, g) n;
                 PERFORM set_config('meridian.planted', '1', false);
                 PERFORM {schema}.ownership_take_seat(s, g, writer_groups, holder, epoch,
                                                       'street-0_2', 'another start');
             END $$;"
        ))
        .unwrap();
    let (sessions, at) = (AtomicU64::new(0), url.to_string());
    let seats = meridian_member::record::Seats::through(
        seat,
        move || {
            let mut client =
                postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())?;
            if sessions.fetch_add(1, Ordering::SeqCst) == 0 {
                client
                    .batch_execute(&format!("SET search_path = {lost}, {schema}"))
                    .map_err(|e| e.to_string())?;
            }
            Ok(client)
        },
        meridian_member::floor::Look::waiting(),
    );
    let why = "the writer's lease lapsed";
    let lost_take = seats.take("street-0_1", why);
    assert!(
        matches!(&lost_take, Err(NotTaken::Refused(said)) if said.contains("not read after")),
        "refused, and the seat not read after: {lost_take:?}"
    );
    let same_grant = seats.take("street-0_1", why);
    assert!(
        matches!(same_grant, Err(NotTaken::AnotherTook(_))),
        "under the same grant it takes from no other holder: {same_grant:?}"
    );
    seats.granted();
    let anew = seats.take("street-0_1", why);
    assert!(
        anew.is_ok(),
        "a new Lease grant: the seat is this member's to take: {anew:?}"
    );
    let holder: Option<String> = setup
        .query_one(
            "SELECT holder FROM ownership_seat WHERE store = 'street' AND writer_group = 0",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(holder.as_deref(), Some("street-0_1"));
}

/// The seat the tests below take, the store's one writer group's.
fn the_streets_seat() -> meridian_changes::seat::Seat {
    meridian_changes::seat::Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    }
}

/// The seat's holder in the record at `url`.
fn holder_of_the_seat(url: &str) -> Option<String> {
    let mut record = postgres::Client::connect(url, postgres::NoTls).unwrap();
    meridian_changes::seat::now(&mut record, &the_streets_seat())
        .unwrap()
        .holder
}

/// A record whose store's seed has not passed, and `street-0_1`'s seat on
/// it: its first take is refused not yet, and on its second's session,
/// before the take reads the seat, the seed passes and a newer start,
/// `street-0_2`, takes the seat.
fn refused_not_yet_and_taken_since(
    tag: &str,
) -> (
    meridian_changes::scratch::Scratch,
    String,
    meridian_member::record::Seats,
) {
    let record = super::floor::record_at(tag);
    let url = record.to_string();
    let at = url.clone();
    let connect =
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string());
    meridian_changes::seat::seed(&mut connect().unwrap(), &the_streets_seat(), 0).unwrap();
    let opened = std::sync::atomic::AtomicU64::new(0);
    let seats = meridian_member::record::Seats::through(
        the_streets_seat(),
        move || {
            if opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 1 {
                meridian_changes::seat::pass_seed(&mut connect()?, "street")?;
                let seat = the_streets_seat();
                meridian_changes::seat::take(&connect, &seat, "street-0_2", "a newer start")
                    .map_err(|not| not.to_string())?;
            }
            connect()
        },
        meridian_member::floor::Look::waiting(),
    );
    (record, url, seats)
}

/// Review rows PR 1 R5 F6 (M2 I5 as ruled 2026-12-20: the newer start
/// deposes the older one): a writer with no lease whose take is refused for
/// what time settles never takes the seat from a newer start that took it
/// once that settled. It stops, and the newer start keeps the seat. Before,
/// a take refused so kept nothing of the seat as it read it: the writer's
/// next try read the newer start's seat and took it.
#[test]
fn a_writer_with_no_lease_refused_not_yet_never_takes_the_seat_from_a_newer_start() {
    let (_record, url, seats) = refused_not_yet_and_taken_since("not_yet_since");
    let (stop, told) = tokio::sync::watch::channel(false);
    let (said, heard) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || {
        let _ = said.send(
            meridian_member::member::Holding::started("street", seats, "street-0_1").epoch(
                &told,
                || panic!("a record is named: nothing adopted"),
                || panic!("a record is named: nothing adopted"),
                || Ok(()),
                (|by| Ok(by.token.map_or(0, |token| token.epoch)), || {}),
            ),
        );
    });
    let ended = heard.recv_timeout(meridian_member::WAIT_AGAIN_AFTER * 3);
    let _ = stop.send(true);
    writer.join().unwrap();
    assert_eq!(
        holder_of_the_seat(&url).as_deref(),
        Some("street-0_2"),
        "the newer start keeps the seat; the older ended {ended:?}"
    );
    let refused = ended
        .expect("the older start ends by itself")
        .expect_err("refused, final for its process");
    assert!(refused.contains("another took it"), "{refused}");
}

/// ... and a writer that took its lease again since, under a new grant of
/// it, takes the seat from whoever holds it (M2 I5: "does not take that
/// seat again under the same grant"): what a take refused not yet read
/// bars it no longer, or it would stand by for good on a seat its group's
/// lease names it for.
#[test]
fn a_writer_refused_not_yet_takes_the_seat_from_another_under_a_new_grant_of_its_lease() {
    let (_record, url, seats) = refused_not_yet_and_taken_since("not_yet_granted");
    let refused = seats.take("street-0_1", "its lease").expect_err("not yet");
    assert!(refused.not_yet(), "{refused}");
    seats.granted();
    seats
        .take("street-0_1", "its lease, granted again")
        .expect("the seat, under a new grant");
    assert_eq!(holder_of_the_seat(&url).as_deref(), Some("street-0_1"));
}

/// Review rows PR 1 R5 F7 (M2 I5): a seat its holder's newer start took
/// again since a writer read it is another's take, whatever the seed raised
/// after it. The writer is refused, final for its process. Before, the
/// seat's newest change row alone was read, the seed's: the writer was told
/// to wait, and its next try deposed the newer start.
#[test]
fn a_seat_taken_and_then_raised_by_the_seed_is_another_took_it() {
    let url = super::floor::record_at("retaken_seeded");
    let at = url.to_string();
    let connect =
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string());
    let seat = the_streets_seat();
    let mut record = connect().unwrap();
    meridian_changes::seat::seed(&mut record, &seat, 0).unwrap();
    meridian_changes::seat::pass_seed(&mut record, "street").unwrap();
    meridian_changes::seat::take(&connect, &seat, "street-0_0", "a start").unwrap();
    let read = meridian_changes::seat::now(&mut record, &seat).unwrap();
    let mut first = Some(read);
    let refused = meridian_changes::seat::take_items_since(
        &|| {
            // The holder's newer start, and the seed after it.
            let taken =
                meridian_changes::seat::take(&connect, &seat, "street-0_0", "a newer start")
                    .map_err(|not| not.to_string())?;
            let past = i64::try_from(taken.epoch).unwrap() + 5;
            meridian_changes::seat::seed(&mut connect()?, &seat, past)?;
            connect()
        },
        &seat,
        "street-0_1",
        "an older start",
        &mut first,
    );
    assert_eq!(
        holder_of_the_seat(&url).as_deref(),
        Some("street-0_0"),
        "the newer start keeps the seat: {refused:?}"
    );
    let refused = refused.expect_err("refused");
    assert!(refused.another_took(), "{refused}");
    // Raised by the seed alone since the read: the seat is taken.
    let mut first = Some(meridian_changes::seat::now(&mut record, &seat).unwrap());
    let past = i64::try_from(first.as_ref().unwrap().epoch).unwrap() + 5;
    meridian_changes::seat::seed(&mut record, &seat, past).unwrap();
    meridian_changes::seat::take_items_since(&connect, &seat, "street-0_1", "a start", &mut first)
        .expect("the seed's raise alone is no other's take");
}
