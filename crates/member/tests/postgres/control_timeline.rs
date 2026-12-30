//! The look every session of a seat's take path takes first (M2 6.4; the
//! coordinator and the CTO, 2026-12-13): the first identity raises, a new
//! timeline of the control database raises again before the next take, an
//! identity in recovery takes nothing, and a read-back is looked at too.
//! Against the control database's real record, as [`super::floor`]'s are.
//!
//! Run by `make test-store`; fails loudly without a database.

use std::sync::atomic::{AtomicU64, Ordering};

use meridian_changes::seat::Seat;
use meridian_member::floor::{Look, IN_RECOVERY};
use meridian_member::record::Seats;

use super::floor::{
    account, as_a_member, conductor_seat, empty_floor, generation_and_cause, handed, record_at,
    seeded, Planted,
};

/// M2 6.4 (review-b1-pr2-a F1; the coordinator and the CTO, 2026-12-13),
/// through the members' own take: the first take of a deployment raises the
/// generation for the first identity (1 to 2, under its own cause), and the
/// control database's failover that loses a take's tail -- the same epoch
/// minted again -- is a new identity, raised for (2 to 3, the holders
/// cleared) before the next take is answered. That take is (3, E), not
/// (2, E): the new holder's takeover raises the configuration store's heads
/// past the old holder's token, and a commit under (2, E) is refused.
/// Before, nothing looked: the next take answered (2, E) again, two holders
/// under one token.
#[test]
fn a_new_control_timeline_is_raised_for_before_the_next_take() {
    use meridian_config::store::Store;
    let url = record_at("f1");
    seeded(&url, "conductor", 1);
    let older = meridian_config::PostgresStore::connect(&url, 1).unwrap();
    let newer = meridian_config::PostgresStore::connect(&url, 1).unwrap();
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000001");
    let a = conductor_seat(&url, &floor, &identity, "conductor-a");
    let b = conductor_seat(&url, &floor, &identity, "conductor-b");

    let taken = as_a_member(|| {
        a.take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect("the first take");
    assert_eq!(
        taken.generation, 2,
        "the first identity raised the generation before the first take"
    );
    assert_eq!(
        generation_and_cause(&url),
        (
            2,
            Some(meridian_changes::generation::CONTROL_FIRST_IDENTITY.into())
        ),
        "recorded as the first identity, not a timeline change"
    );
    {
        let held = floor.0 .0.lock().unwrap();
        assert_eq!(held.floor, 2, "the floor written first");
        assert_eq!(held.raises.len(), 1);
        assert_eq!(
            held.raises[0]["cause"],
            meridian_changes::generation::CONTROL_FIRST_IDENTITY
        );
    }
    older.take_over(&handed("writer-a", taken)).unwrap();
    older.put_account(&account("ACC-A")).unwrap();

    // The control database fails over and loses the take's tail: the seat
    // and the sequence as they were before it (the raise had cleared the
    // seat; the sequence's next value the take's epoch), on a new timeline.
    let mut record = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    record
        .batch_execute(&format!(
            "UPDATE ownership_seat SET holder = NULL, epoch = {before}
              WHERE store = 'conductor';
             SELECT setval('ownership_epoch', {taken}, false);",
            before = taken.epoch - 1,
            taken = taken.epoch
        ))
        .unwrap();
    identity.set("7350000000000000001/00000002");

    let again = as_a_member(|| {
        b.take("writer-b", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect("the take on the new timeline");
    assert_eq!(
        (again.generation, again.epoch),
        (3, taken.epoch),
        "the same epoch minted again, at the generation raised for the new timeline"
    );
    assert_eq!(
        generation_and_cause(&url),
        (
            3,
            Some(meridian_changes::generation::CONTROL_TIMELINE.into())
        )
    );
    assert_eq!(
        newer.take_over(&handed("writer-b", again)).unwrap(),
        taken.epoch,
        "the next generation's takeover raises the heads past the older token"
    );
    let refused = older
        .put_account(&account("ACC-B"))
        .expect_err("a commit under the older generation's token");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    // The old holder's own look answers the new identity without raising
    // again: one raise for one timeline.
    let _ = as_a_member(|| a.take_again("writer-a", "a new database timeline", 0));
    assert_eq!(
        generation_and_cause(&url).0,
        3,
        "raised once for the new timeline"
    );
}

/// The CTO's condition 2a (2026-12-13): an empty identity -- the control
/// database in recovery, a session opened on a standby not yet promoted --
/// raises nothing, writes no floor entry and takes nothing; the take
/// waits. Before, nothing looked, and the take was answered there.
#[test]
fn an_identity_in_recovery_raises_nothing_and_takes_nothing() {
    let url = record_at("recovery");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let a = conductor_seat(&url, &floor, &Planted::at(""), "conductor-a");
    let refused = as_a_member(|| {
        a.take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect_err("no take on a control database with no identity")
    .to_string();
    assert!(refused.contains(IN_RECOVERY), "{refused}");
    assert_eq!(generation_and_cause(&url), (1, None), "nothing raised");
    let held = floor.0 .0.lock().unwrap();
    assert!(
        held.raises.is_empty() && held.floor == 0,
        "no floor entry: {held:?}"
    );
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let holder: Option<String> = client
        .query_one(
            "SELECT holder FROM ownership_seat WHERE store = 'conductor'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(holder, None, "the seat not taken");
}

/// A schema a test made beside its scratch one, dropped when the test ends,
/// passing or not: the store tests leave nothing behind (PO 65,
/// check-store-leftovers).
pub(super) struct DroppedAfter(pub(super) String, pub(super) String);

impl Drop for DroppedAfter {
    fn drop(&mut self) {
        if let Ok(mut client) = postgres::Client::connect(&self.0, postgres::NoTls) {
            let _ = client.batch_execute(&format!("DROP SCHEMA IF EXISTS {} CASCADE", self.1));
        }
    }
}

/// The CTO's condition 3a (2026-12-13): a take whose answer is lost is read
/// back on a second session, and the control database failed over in
/// between. The read-back's session is looked at first: the new identity is
/// raised for, the holders cleared, and the read-back finds the seat not
/// this member's -- it takes nothing at the old generation. The lost answer
/// is planted on the take's session only, by a function of the same name
/// earlier on its search path that lands the take and answers no
/// generation. Before, the read-back was not looked at and took (2, E) on a
/// timeline nobody had answered.
#[test]
fn a_read_back_after_a_failover_takes_nothing_at_the_old_generation() {
    let url = record_at("read_back");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000001");
    let mut setup = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let schema: String = setup
        .query_one("SELECT current_schema()", &[])
        .unwrap()
        .get(0);
    let lost = format!("{schema}_lost");
    let _dropped = DroppedAfter((*url).to_string(), lost.clone());
    setup
        .batch_execute(&format!(
            "CREATE SCHEMA {lost};
             CREATE FUNCTION {lost}.ownership_take_seat(store text, writer_group integer,
                 writer_groups integer, expected_holder text, expected_epoch bigint,
                 holder text, why text)
             RETURNS TABLE (generation integer, epoch bigint) LANGUAGE sql AS $$
                 SELECT NULL::integer, t.epoch
                   FROM {schema}.ownership_take_seat(store, writer_group, writer_groups,
                        expected_holder, expected_epoch, holder, why) t
             $$;"
        ))
        .unwrap();
    let sessions = std::sync::Arc::new(AtomicU64::new(0));
    let (opened, planted, at) = (
        std::sync::Arc::clone(&sessions),
        identity.clone(),
        url.clone(),
    );
    let look = Look::at(&url, floor.clone(), "conductor-a".into())
        .unwrap()
        .reading_identity(move |_| Ok(planted.0.lock().unwrap().clone()));
    let failing_over = identity.clone();
    let seats = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || {
            let mut client =
                postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())?;
            if opened.fetch_add(1, Ordering::SeqCst) == 0 {
                // The take's session: its answer is lost.
                client
                    .batch_execute(&format!("SET search_path = {lost}, {schema}"))
                    .map_err(|e| e.to_string())?;
            } else {
                // The read-back's: the control database failed over since.
                failing_over.set("7350000000000000001/00000002");
            }
            Ok(client)
        },
        look,
    );
    let said = as_a_member(|| {
        seats
            .take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect_err("nothing taken at the old generation")
    .to_string();
    assert_eq!(sessions.load(Ordering::SeqCst), 2, "taken, then read back");
    assert!(said.contains("not taken"), "{said}");
    let (generation, _) = generation_and_cause(&url);
    assert_eq!(
        generation, 3,
        "the read-back's look raised for the new timeline"
    );
    let holder: Option<String> = setup
        .query_one(
            "SELECT holder FROM ownership_seat WHERE store = 'conductor'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(
        holder, None,
        "the raise cleared the seat the lost take landed"
    );
}

/// The look as the binaries make it, reading the control database's own
/// identity (`timeline::database_identity`): the first take raises once,
/// and the floor's entry names that identity; the next take finds it
/// answered and raises nothing.
#[test]
fn a_seat_holders_first_take_raises_once_for_the_databases_own_identity() {
    let url = record_at("own_identity");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let look = Look::at(&url, floor.clone(), "conductor-a".into()).unwrap();
    let at = url.clone();
    let seats = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
        look,
    );
    let first = as_a_member(|| {
        seats
            .take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .unwrap();
    assert_eq!(first.generation, 2);
    let mut client = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let own = meridian_changes::timeline::database_identity(&mut client).unwrap();
    assert_eq!(
        floor.0 .0.lock().unwrap().raises[0]["database_identity"],
        own.as_str()
    );
    let second =
        as_a_member(|| seats.take_again("writer-a", "a new database timeline", first.epoch))
            .unwrap()
            .token;
    assert_eq!(second.generation, 2, "answered: nothing raised again");
    assert_eq!(floor.0 .0.lock().unwrap().raises.len(), 1);
}

/// verify-b1-pr2-r3 N1 (M2 4.6, 6.4): a re-take answers for the seat this
/// member last took through its `Seats`, not for the epoch one store's
/// fence holds. A writer on two databases has a fence for each: the re-take
/// for one raises the record's epoch, and the other's fence stays where it
/// was. A raise of the generation then clears the holder, and the lagging
/// store's re-take -- still this member's, the seat's last holder -- takes
/// it. Before, it was refused on every look and that store committed
/// nothing until the member restarted. One deposed before the raise is
/// refused as it was (R5).
#[test]
fn a_re_take_from_a_store_whose_fence_lags_the_record_takes_the_cleared_seat() {
    let url = record_at("n1");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let identity = Planted::at("7350000000000000001/00000001");
    let a = conductor_seat(&url, &floor, &identity, "conductor-a");
    let first = as_a_member(|| {
        a.take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect("taken");
    // One store's database moves timeline: its re-take raises the record.
    let second = as_a_member(|| a.take_again("writer-a", "a new database timeline", first.epoch))
        .expect("its own seat, taken again")
        .token;
    assert!(second.epoch > first.epoch, "{second:?} after {first:?}");
    // The control database moves timeline: the look raises the generation
    // and the holders are cleared, the epochs kept. The other store's
    // re-take holds its own fence's epoch, the first.
    identity.set("7350000000000000001/00000002");
    let third = as_a_member(|| a.take_again("writer-a", "a new database timeline", first.epoch))
        .map_err(|not| not.to_string());
    let third = third
        .expect("the seat's last holder re-takes the cleared seat")
        .token;
    assert_eq!(third.generation, second.generation + 1);
    assert!(third.epoch > second.epoch, "{third:?} after {second:?}");

    // R5 stands: a member deposed before the next raise is refused.
    let b = conductor_seat(&url, &floor, &identity, "conductor-b");
    let over = as_a_member(|| {
        b.take("writer-b", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect("b takes");
    identity.set("7350000000000000001/00000003");
    let refused = as_a_member(|| a.take_again("writer-a", "a new database timeline", third.epoch))
        .expect_err("deposed before the raise: not the seat's last holder");
    assert!(refused.refused(), "{refused:?}");
    let now = as_a_member(|| b.take_again("writer-b", "a new database timeline", over.epoch))
        .expect("the last holder re-takes it")
        .token;
    assert_eq!(now.generation, third.generation + 1);
}

/// review-b1-pr2-r2-b F2: the floor's entry names the identity the raise's
/// own sessions are on. A take's session that read one identity while the
/// raise's sessions reach a database of another -- a stale endpoint, a
/// failover between the look and the raise -- raises nothing, lists
/// nothing on the floor and takes nothing: the take waits. Before, the
/// floor said the take's identity was answered by a raise made on another
/// database.
#[test]
fn a_raise_whose_sessions_are_on_another_identity_answers_nothing() {
    let url = record_at("another_identity");
    seeded(&url, "conductor", 1);
    let floor = empty_floor();
    let look = Look::at(&url, floor.clone(), "conductor-a".into())
        .unwrap()
        .reading_take_identity(|_| Ok("7350000000000000009/00000001".into()));
    let at = url.clone();
    let seats = Seats::through(
        Seat {
            store: "conductor".into(),
            writer_group: 0,
            writer_groups: 1,
        },
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string()),
        look,
    );
    let said = as_a_member(|| {
        seats
            .take("writer-a", "the writer's lease lapsed")
            .map(|taken| taken.token)
    })
    .expect_err("nothing taken")
    .to_string();
    assert!(said.contains("7350000000000000009/00000001"), "{said}");
    assert_eq!(
        floor.0 .0.lock().unwrap().raises,
        Vec::<serde_json::Value>::new(),
        "no entry for an identity the raise's sessions were not on"
    );
    assert_eq!(generation_and_cause(&url).0, 1, "nothing raised");
}

/// M2 4.6 and 4.1 step 4: a writer with no lease, its database on a new
/// timeline and its seat another member's since, is told so by the record
/// at its re-take, and its member sees it as it sees a commit fenced: it
/// steps down. Its own re-take before is not one. Before, the refusal was
/// words alone, logged at every look, and the writer refused every commit
/// for good.
#[test]
fn a_re_take_refused_since_another_member_took_the_seat_is_seen_as_fenced() {
    let url = record_at("retake_deposed");
    seeded(&url, "street", 1);
    let seat = Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    // The URL's text: the process keeps the re-take, and a clone would keep
    // the schema.
    let at = url.to_string();
    let connect =
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string());
    let seats = Seats::through(seat.clone(), connect.clone(), Look::waiting());
    let (_never, told) = tokio::sync::watch::channel(false);
    meridian_member::member::Holding::started("street", seats, "street-0_1")
        .epoch(
            &told,
            || panic!("a record is named: nothing adopted"),
            || panic!("a record is named: nothing adopted"),
            || Ok(()),
            (|by| Ok(by.token.map_or(0, |token| token.epoch)), || {}),
        )
        .expect("taken at its start");
    let retake = meridian_changes::seat::retake_of("street").expect("its re-take");
    let by = meridian_changes::TookOver::unnamed(meridian_changes::timeline::DATABASE_TIMELINE);
    retake(&by, 0).expect("its own seat, taken again");
    assert!(!meridian_changes::fenced_seen(), "nobody deposed it");
    meridian_changes::seat::take_items(&connect, &seat, "street-0_2", "another start").unwrap();
    let refused = retake(&by, 0).expect_err("another member's seat");
    assert!(refused.contains("another took it"), "{refused}");
    assert!(
        meridian_changes::fenced_seen(),
        "its member never steps down"
    );
}

/// A take whose answer was lost, read back as landed, and its seat taken
/// again by `since` before its items are read: planted on the read-back's
/// session, by a function of the same name earlier on its search path. How
/// the member's take again came back.
fn read_back_with_a_take_since(tag: &str, since: &str) -> meridian_changes::seat::NotTaken {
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
    setup
        .batch_execute(&format!(
            "CREATE SCHEMA {lost};
             CREATE FUNCTION {lost}.ownership_take_seat(store text, writer_group integer,
                 writer_groups integer, expected_holder text, expected_epoch bigint,
                 holder text, why text)
             RETURNS TABLE (generation integer, epoch bigint) LANGUAGE sql AS $$
                 SELECT NULL::integer, 0::bigint
             $$;
             CREATE FUNCTION {lost}.ownership_list_items(s text, g integer)
             RETURNS TABLE (watermark bigint, seat_epoch bigint, item text,
                 writer_group integer, database integer, state text, target_group integer,
                 target_database integer, generation integer, epoch bigint,
                 closed_sequence bigint, item_epoch bigint) LANGUAGE plpgsql AS $$
             DECLARE held record;
             BEGIN
                 SELECT * INTO held FROM {schema}.ownership_seat_now(s, g);
                 PERFORM {schema}.ownership_take_seat(s, g, held.writer_groups, held.holder,
                                                      held.epoch, '{since}', 'since');
                 RETURN QUERY SELECT * FROM {schema}.ownership_list_items(s, g);
             END $$;"
        ))
        .unwrap();
    let connect = {
        let at = url.to_string();
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())
    };
    let first = meridian_changes::seat::take(&connect, &seat, "street-0_1", "its start").unwrap();
    let sessions = std::sync::Arc::new(AtomicU64::new(0));
    let (opened, landing) = (std::sync::Arc::clone(&sessions), seat.clone());
    let seats = Seats::through(
        seat,
        move || {
            if opened.fetch_add(1, Ordering::SeqCst) == 1 {
                // The take whose answer was lost, landed.
                meridian_changes::seat::take(&connect, &landing, "street-0_1", "landed")
                    .map_err(|not| not.to_string())?;
            }
            let mut client = connect()?;
            client
                .batch_execute(&format!("SET search_path = {lost}, {schema}"))
                .map_err(|e| e.to_string())?;
            Ok(client)
        },
        Look::waiting(),
    );
    let refused =
        as_a_member(|| seats.take_again("street-0_1", "a new database timeline", first.epoch))
            .expect_err("not the token read back: the seat was taken since");
    assert_eq!(sessions.load(Ordering::SeqCst), 2, "taken, then read back");
    refused
}

/// M2 4.1 step 4, 4.6: only another member's take deposes a writer. A take
/// again whose answer was lost, and the seat taken since by this same member
/// for another of its databases, is a failure to be asked again. Before, the
/// epoch alone was compared, and the seat's own holder stepped down.
#[test]
fn a_seat_this_member_took_again_since_its_read_back_is_not_another_members() {
    let refused = read_back_with_a_take_since("read_back_own", "street-0_1");
    assert!(!refused.another_took(), "{refused}");
    assert!(!refused.refused(), "asked again: {refused}");
    assert!(refused.to_string().contains("ask again"), "{refused}");
    assert!(!meridian_changes::fenced_seen(), "its holder steps down");
}

/// The other side of it: taken since by another member, this one is
/// deposed.
#[test]
fn a_seat_another_member_took_since_its_read_back_is_the_others() {
    let refused = read_back_with_a_take_since("read_back_other", "street-0_2");
    assert!(refused.another_took(), "{refused}");
    assert!(meridian_changes::fenced_seen(), "deposed");
}

/// M2 4.6 beside 6.4: a take again whose answer was lost after its commit,
/// then a raise of the generation: nobody holds the seat, last taken at an
/// epoch this member does not know. It steps down at its next take again,
/// and a start takes the seat from no holder. Before, each was refused alike,
/// for good: its lease renewed, its database neither read nor written.
#[test]
fn a_member_whose_lost_take_a_raise_cleared_steps_down() {
    let url = record_at("lost_cleared");
    seeded(&url, "street", 1);
    let seat = Seat {
        store: "street".into(),
        writer_group: 0,
        writer_groups: 1,
    };
    let connect = {
        let at = url.to_string();
        move || postgres::Client::connect(&at, postgres::NoTls).map_err(|e| e.to_string())
    };
    let seats = |member: &str| {
        let look = Look::at(&url, empty_floor(), member.into()).unwrap();
        Seats::through(seat.clone(), connect.clone(), look)
    };
    let running = seats("street-0");
    let first = as_a_member(|| running.take("street-0_1", "a test's start"))
        .expect("taken")
        .token;
    // Its own, landed, and its answer never read.
    let lost = meridian_changes::seat::take(&connect, &seat, "street-0_1", "a look").unwrap();
    assert!(lost.epoch > first.epoch);
    connect()
        .unwrap()
        .execute(
            "SELECT ownership_raise_generation('control-timeline', NULL, $1, $2)",
            &[
                &i64::from(first.generation),
                &i64::from(first.generation + 1),
            ],
        )
        .expect("the generation raised");
    let refused = as_a_member(|| running.take_again("street-0_1", "a new timeline", first.epoch))
        .expect_err("last taken at an epoch it does not know");
    assert!(refused.refused() && !refused.another_took(), "{refused}");
    assert!(refused.steps_down(), "{refused}");
    assert!(meridian_changes::fenced_seen(), "asked again for good");
    let started = as_a_member(|| seats("street-0").take("street-0_2", "a start"))
        .expect("nobody holds it")
        .token;
    assert!(started.generation > first.generation);
    assert!(started.epoch > lost.epoch);
}
