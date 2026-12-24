//! Between its Lease and its first serve (`taking.rs`; M2 4.1 step 1,
//! 4.1.1; the CTO's ruling of 2026-12-24 on PR 254, R1 to R4, and its
//! tests 1 to 7): a leased member's seat take and raise, and its Lease
//! meanwhile. Over the stand-in Leases, on the chart's 6 s Lease renewed
//! every 2 s, in real time: the take is blocking.

use super::super::taking::{seated_and_raised, Renewals};
use super::standing::{a_bus_whose_writer_answers, seed_not_passed, standing_by_as_the_lake};
use super::*;

type Lease = Arc<tokio::sync::Mutex<Elector<Unreliable>>>;

/// [`seated_and_raised`] with a raise that answers, and renewals that end
/// with it: what the tests of the take alone call.
pub(super) fn seated_holding_its_lease(
    elector: &Lease,
    standing_by: &StandingBy,
    told: &tokio::sync::watch::Receiver<bool>,
    seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
) -> Result<Option<meridian_changes::TookOver>, String> {
    let renewals = Renewals::stepping_down_with("lake", ServingOn::default(), |_, _| {});
    let seated = seated_and_raised(
        elector,
        (standing_by, &renewals),
        told,
        || {},
        seat,
        |_| Ok(0),
    );
    tokio::runtime::Handle::current().block_on(renewals.stop());
    seated.map(|seated| seated.map(|(by, _)| by))
}

/// A member that has just taken its Lease, `bor-a_1`: the Lease, what its
/// renewals stepped down with, and its renewals.
struct Taker {
    api: Unreliable,
    elector: Lease,
    downs: Arc<std::sync::Mutex<Vec<String>>>,
    renewals: Renewals,
}

async fn a_taker() -> Taker {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let downs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let said = Arc::clone(&downs);
    let renewals = Renewals::stepping_down_with("lake", ServingOn::default(), move |_, why| {
        said.lock().unwrap().push(why.to_string())
    });
    Taker {
        api,
        elector,
        downs,
        renewals,
    }
}

impl Taker {
    /// Its seat taken and its store raised, off the runtime's threads.
    fn take(
        &self,
        bus: &str,
        told: &tokio::sync::watch::Receiver<bool>,
        granted: impl FnMut(),
        seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
        raise: impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
    ) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
        let standing_by = standing_by_as_the_lake(a_bus_whose_writer_answers(bus));
        self.take_standing(standing_by, told, granted, seat, raise)
    }

    /// [`Self::take`], standing by again as `standing_by` says.
    fn take_standing(
        &self,
        standing_by: StandingBy,
        told: &tokio::sync::watch::Receiver<bool>,
        granted: impl FnMut(),
        seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
        raise: impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
    ) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
        tokio::task::block_in_place(|| {
            seated_and_raised(
                &self.elector,
                (&standing_by, &self.renewals),
                told,
                granted,
                seat,
                raise,
            )
        })
    }

    /// How often the Lease changed holder, and how many writes of it
    /// landed.
    fn written(&self) -> (u64, usize) {
        let transitions = self.api.held.lock().unwrap().as_ref().unwrap().transitions;
        (transitions, self.api.landed.lock().unwrap().len())
    }

    fn downs(&self) -> Vec<String> {
        self.downs.lock().unwrap().clone()
    }
}

/// A standby `named` beside a taker, ready -- no gate on its take --
/// looking every second: its task, ended when it holds the Lease.
fn a_ready_standby(api: &Unreliable, named: &str) -> tokio::task::JoinHandle<bool> {
    let mut elector = super::refused::a_member(api, named);
    tokio::spawn(async move {
        let (_never, mut told) = tokio::sync::watch::channel(false);
        stand_by(
            &mut elector,
            Duration::from_secs(1),
            "lake",
            &mut told,
            None,
        )
        .await
    })
}

/// A take that reached nothing: its store's database not answering.
fn nothing_reached() -> NotSeated {
    NotSeated::unsettled(
        "lake took nothing: its store's database is not reached, and a seat is taken only while \
         it is: db error: FATAL: the database system is shutting down"
            .into(),
    )
}

const LEASE: Duration = Duration::from_secs(6);

/// R1, test 1 (PR 254's ha upgrade job 159299486607, cause B: l4x8f took
/// its Lease at 47.93, its seat take waited on the database's new primary
/// until 54.35, and 294qt took the Lease "lapsed" at 54.35): a member
/// renews its Lease from its take, through its seat take. A take one
/// second short of the Lease's duration leaves a ready standby nothing to
/// take, then and as it serves, and its renewals tell it of no other
/// holder. Before, nothing renewed the Lease until the take was over and
/// one renew had passed: the standby took it as lapsed, and the taker
/// stepped down at its first renewal.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_take_that_lasts_most_of_its_lease_keeps_it_from_a_ready_standby() {
    let taker = a_taker().await;
    let standby = a_ready_standby(&taker.api, "bor-b_1");
    let (_tell, told) = tokio::sync::watch::channel(false);
    let seated = taker.take(
        "member-test-taking-1",
        &told,
        || {},
        |by| {
            std::thread::sleep(LEASE - Duration::from_secs(1));
            Ok(by)
        },
        |_| Ok(7),
    );
    assert!(matches!(seated, Ok(Some((_, 7)))), "{seated:?}");
    // As it serves: the renewals begun at its take run on.
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        !standby.is_finished(),
        "the standby took the Lease as lapsed, under a take in progress"
    );
    assert_eq!(taker.api.holder(), "bor-a_1");
    assert_eq!(taker.downs(), Vec::<String>::new(), "told another holds it");
    assert!(taker.renewals.running(), "its renewals ended with its take");
    taker.renewals.stop().await;
}

/// R2, test 2 (the same job, cause A: zlmhh took its Lease at 19.54 and
/// ended at 20.65 on "the database system is shutting down", its Lease
/// naming an ended process until it lapsed): an attempt that reached
/// nothing is tried again in place. The member is not ended, and its Lease
/// is kept and renewed between: never released, never taken again.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_take_that_reached_nothing_is_tried_again_in_place_its_lease_kept_and_renewed() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let mut attempts = 0;
    let seated = taker.take(
        "member-test-taking-2",
        &told,
        || {},
        |by| {
            attempts += 1;
            if attempts == 1 {
                // Past its first renewal.
                std::thread::sleep(Duration::from_millis(2_500));
                return Err(nothing_reached());
            }
            Ok(by)
        },
        |_| Ok(7),
    );
    assert!(
        matches!(seated, Ok(Some((_, 7)))),
        "ended, its database not answering once: {seated:?}"
    );
    assert_eq!(attempts, 2);
    let (transitions, landed) = taker.written();
    assert_eq!(transitions, 0, "the Lease was given back and taken again");
    assert!(
        landed >= 2,
        "the Lease was not renewed between its attempts"
    );
    assert_eq!(taker.downs(), Vec::<String>::new());
    taker.renewals.stop().await;
}

/// R2, test 4 (the ruling's third exit; bg7jr's "the book is unavailable"
/// 0.4 s after its Lease may be this): the raise is in the attempt. A
/// raise that fails once after the seat is taken is tried again -- the
/// seat taken again, a new compare-and-set (M2 E4) -- and ends nothing.
/// Before, it ended the process holding the Lease and the seat.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_raise_that_fails_once_is_tried_again_with_its_seat_and_ends_nothing() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let (mut seats, mut raises) = (0, 0);
    let seated = taker.take(
        "member-test-taking-4",
        &told,
        || {},
        |by| {
            seats += 1;
            Ok(by)
        },
        |_| {
            raises += 1;
            if raises == 1 {
                return Err(
                    "the book is unavailable: db error: FATAL: terminating connection \
                            due to administrator command"
                        .into(),
                );
            }
            Ok(9)
        },
    );
    assert!(matches!(seated, Ok(Some((_, 9)))), "{seated:?}");
    assert_eq!((seats, raises), (2, 2));
    assert_eq!(taker.written().0, 0, "the Lease was given back between");
    taker.renewals.stop().await;
}

/// R3, test 3 (M2 4.1.1: a writer without its database for one lease
/// duration releases its Lease): attempts that reach nothing for one lease
/// duration from the take, and the member gives its Lease back and stands
/// by again -- between attempts, never under one in flight, whose commit
/// could land under the next taker's (the ruling's order 4). A standby
/// that can reach the database takes it; nobody's process ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_take_that_reaches_nothing_for_a_lease_duration_gives_the_lease_back_between_attempts() {
    let taker = a_taker().await;
    let began = Instant::now();
    let standby = a_ready_standby(&taker.api, "bor-b_1");
    let (tell, told) = tokio::sync::watch::channel(false);
    // Stopped once the standby holds the Lease.
    let stopped = tokio::spawn(async move {
        let took = tokio::time::timeout(Duration::from_secs(30), standby).await;
        let at = began.elapsed();
        tell.send(true).unwrap();
        (took, at)
    });
    let mut held_as_each_attempt_ended = Vec::new();
    let seated = taker.take(
        "member-test-taking-3",
        &told,
        || {},
        |_| {
            std::thread::sleep(Duration::from_millis(1_500));
            held_as_each_attempt_ended.push(taker.api.holder());
            Err(nothing_reached())
        },
        |_| Ok(7),
    );
    let (took, at) = stopped.await.unwrap();
    assert!(
        matches!(took, Ok(Ok(true))),
        "the standby never took the Lease: it was not given back ({seated:?})"
    );
    assert!(
        matches!(seated, Ok(None)),
        "ended, or seated on nothing: {seated:?}"
    );
    // Within one lease duration, one attempt's own bound (1.5 s here) and
    // the standby's look of its take.
    assert!(
        at >= LEASE && at <= LEASE + Duration::from_secs(4),
        "the standby held the Lease {at:?} after the take: one lease duration, and no more \
         than an attempt and its own look past it, was wanted"
    );
    assert!(
        held_as_each_attempt_ended.len() >= 2
            && held_as_each_attempt_ended
                .iter()
                .all(|holder| holder == "bor-a_1"),
        "the Lease was given back under an attempt in flight: {held_as_each_attempt_ended:?}"
    );
    assert_eq!(taker.downs(), Vec::<String>::new());
    assert!(!taker.renewals.running());
}

/// R4, test 5, the member's half (the record's half is
/// `a_new_lease_grant_forgets_the_seat_a_lost_take_read` in
/// tests/postgres/floor.rs): each new Lease grant is told before its first
/// attempt, and no other attempt is.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_new_lease_grant_is_told_before_its_first_attempt() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let said = std::cell::RefCell::new(Vec::new());
    let seated = taker.take(
        "member-test-taking-5",
        &told,
        || said.borrow_mut().push("granted"),
        |by| {
            said.borrow_mut().push("attempt");
            match said.borrow().len() {
                // Given back at once, and stood by on again.
                1 => Err(seed_not_passed()),
                // In place, under the same grant.
                3 => Err(nothing_reached()),
                _ => Ok(by),
            }
        },
        |_| Ok(7),
    );
    assert!(matches!(seated, Ok(Some(_))), "{seated:?}");
    assert_eq!(
        said.into_inner(),
        ["attempt", "granted", "attempt", "attempt"]
    );
    taker.renewals.stop().await;
}

/// The ruling's hazard, test 6: renewals begun at the take stop when the
/// Lease is given back. A renewal is a look, and a look takes a free
/// Lease. Here the member stands by again while the record answers another
/// writer-group count than its own, so its standing-by leaves the free
/// Lease alone, and is told to stop there: left running, its renewals took
/// the free Lease the moment its standing-by let go of it -- outside every
/// rule its standing-by takes it by, M2 4.1.2's gate among them -- and the
/// process ended holding it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_member_that_gave_its_lease_back_writes_it_no_more_by_its_renewals() {
    let taker = a_taker().await;
    let (tell, told) = tokio::sync::watch::channel(false);
    let api = taker.api.clone();
    let after = tokio::spawn(async move {
        until("the lease given back", || api.holder().is_empty()).await;
        let landed = api.landed.lock().unwrap().len();
        // Standing by again, from two seconds on; then told to stop.
        tokio::time::sleep(Duration::from_secs(5)).await;
        tell.send(true).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        let written = api.landed.lock().unwrap().len() - landed;
        (api.holder(), written)
    });
    let deferring = StandingBy {
        newer: Some(Arc::new(|| Ok(Count::Another))),
        ..standing_by_as_the_lake(a_bus_whose_writer_answers("member-test-taking-6"))
    };
    let seated = taker.take_standing(
        deferring,
        &told,
        || {},
        |_| Err(seed_not_passed()),
        |_| Ok(7),
    );
    assert!(matches!(seated, Ok(None)), "{seated:?}");
    assert_eq!(
        after.await.unwrap(),
        (String::new(), 0),
        "it took the free Lease by a renewal, having given it back and been told to stop"
    );
    assert_eq!(taker.downs(), Vec::<String>::new());
    assert!(!taker.renewals.running(), "renewing a Lease it gave back");
}

/// Test 7: a stop between attempts, and in one. The Lease is released as
/// on any planned stop, and this member takes it no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stop_between_attempts_or_in_one_releases_the_lease_and_takes_it_no_more() {
    for in_one in [false, true] {
        let taker = a_taker().await;
        let (tell, told) = tokio::sync::watch::channel(false);
        let tell = Arc::new(tell);
        let mut attempts = 0;
        let seated = taker.take(
            if in_one {
                "member-test-taking-7-in"
            } else {
                "member-test-taking-7-between"
            },
            &told,
            || {},
            |_| {
                attempts += 1;
                let tell = Arc::clone(&tell);
                if in_one {
                    tell.send(true).unwrap();
                    std::thread::sleep(Duration::from_millis(500));
                } else {
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(800)).await;
                        tell.send(true).unwrap();
                    });
                }
                Err(nothing_reached())
            },
            |_| Ok(7),
        );
        assert!(matches!(seated, Ok(None)), "in one {in_one}: {seated:?}");
        assert_eq!(attempts, 1, "in one {in_one}");
        assert_eq!(taker.api.holder(), "", "in one {in_one}: not released");
        assert!(!taker.renewals.running(), "in one {in_one}");
        let landed = taker.written().1;
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            (taker.api.holder(), taker.written().1),
            (String::new(), landed),
            "in one {in_one}: the Lease written after its release"
        );
    }
}

/// A login that may not call the take, and a seat holder with a lease
/// and no record named, end as before, keeping the Lease -- every member
/// of the store has that login -- and are told by type: the same words
/// typed as a take that reached nothing are tried again (test 2).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_take_never_made_for_its_login_ends_as_before_told_by_its_type() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let mut attempts = 0;
    let words = "lake took nothing: its seat lake/1 was not taken through the ownership record: \
                 the take (SELECT ownership_take_seat): this login holds no EXECUTE on \
                 ownership_take_seat: permission denied for function ownership_take_seat";
    let ended = taker.take(
        "member-test-taking-no-right",
        &told,
        || {},
        |_| {
            attempts += 1;
            Err(NotSeated::no_right(words.into()))
        },
        |_| Ok(7),
    );
    assert!(matches!(&ended, Err(said) if said == words), "{ended:?}");
    assert_eq!(attempts, 1);
    assert_eq!(taker.api.holder(), "bor-a_1", "its Lease given back");
    assert!(!taker.renewals.running());
}

/// The coordinator's ruling (2026-12-13, PR CI 49106160552): a taker whose
/// seat take the record refused gives its lease back before it ends, so the
/// next member takes a released lease at its next look, not a lapsed one a
/// lease's duration later.
#[tokio::test(start_paused = true)]
async fn a_taker_whose_seat_take_is_refused_gives_its_lease_back() {
    let api = Unreliable::default();
    let elector = tokio::sync::Mutex::new(holding_on(&api).await);
    let refused = NotSeated {
        words: "lake took nothing: its seat lake/1 was not taken through the ownership record: \
                seat take refused: not the owner: this member of lake runs at 2 writer groups, \
                the record's count is 1 (shape 3)"
            .into(),
        refused: true,
        another: false,
        not_yet: false,
        no_right: false,
    };
    given_back_where_refused(Some(&elector), "lake", &refused).await;
    assert_eq!(
        api.holder(),
        "",
        "the refused taker left its Lease to lapse: its standby waits it out"
    );
}

/// ... and only then: a take that did not reach its store's database, or
/// whose record was not reached, keeps its lease -- a database down for
/// everyone moves no lease (M2 4.1.1(a)).
#[tokio::test(start_paused = true)]
async fn a_taker_that_did_not_reach_the_record_keeps_its_lease() {
    let api = Unreliable::default();
    let elector = tokio::sync::Mutex::new(holding_on(&api).await);
    for failed in [
        "lake took nothing: its store's database is not reached, and a seat is taken only while it is: refused",
        "lake took nothing: its seat lake/1 was not taken through the ownership record: the connect to the record: refused",
    ] {
        let not = NotSeated {
            words: failed.into(),
            refused: false,
            another: false,
            not_yet: false,
            no_right: false,
        };
        given_back_where_refused(Some(&elector), "lake", &not).await;
        assert_eq!(api.holder(), "bor-a_1", "{failed}");
    }
}

/// review-b1-pr2-r2-b L1: the give-back goes by the take's typed outcome,
/// never by its words. A login with no EXECUTE on the take is not a seat
/// refusal -- the record answered nothing about the seat -- and keeps its
/// lease, as a record not reached does, whatever its words hold: every
/// member of the store has the same login, and none would take what this
/// one gave back. Before, words holding "seat take refused:" gave it back.
#[tokio::test(start_paused = true)]
async fn a_taker_whose_login_may_not_call_the_take_keeps_its_lease() {
    let api = Unreliable::default();
    let elector = tokio::sync::Mutex::new(holding_on(&api).await);
    let not = NotSeated {
        words: "lake took nothing: its seat lake/1 was not taken through the ownership record: \
                seat take refused: this login holds no EXECUTE on ownership_take_seat: \
                permission denied for function ownership_take_seat"
            .into(),
        refused: false,
        another: false,
        not_yet: false,
        no_right: false,
    };
    given_back_where_refused(Some(&elector), "lake", &not).await;
    assert_eq!(api.holder(), "bor-a_1", "{not:?}");
}
