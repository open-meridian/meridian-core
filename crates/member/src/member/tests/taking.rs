//! Between its Lease and its first serve (`taking.rs`; M2 4.1 step 1,
//! 4.1.1; the CTO's ruling of 2026-12-24 on PR 254, R1 to R4, and its
//! tests 1 to 7; its "R3 while an attempt is only reaching its database";
//! the read-only review's point 1): a leased member's reach, seat take and
//! raise, and its Lease meanwhile. Over the stand-in Leases, on the chart's 6 s Lease renewed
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
    let renewals = Arc::new(Renewals::stepping_down_with(
        "lake",
        ServingOn::default(),
        |_, _| {},
    ));
    let seated = seated_and_raised(
        elector,
        (standing_by, &renewals),
        told,
        || {},
        || Ok(()),
        seat,
        (|_| Ok(0), || {}),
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
    renewals: Arc<Renewals>,
}

async fn a_taker() -> Taker {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let downs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let said = Arc::clone(&downs);
    let renewals = Arc::new(Renewals::stepping_down_with(
        "lake",
        ServingOn::default(),
        move |_, why| said.lock().unwrap().push(why.to_string()),
    ));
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
        self.take_reaching(standing_by, told, granted, || Ok(()), seat, raise)
    }

    /// [`Self::take_standing`], its database reached as `reach` says.
    fn take_reaching(
        &self,
        standing_by: StandingBy,
        told: &tokio::sync::watch::Receiver<bool>,
        granted: impl FnMut(),
        reach: impl FnMut() -> Result<(), String>,
        seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
        raise: impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
    ) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
        self.take_forgetting(standing_by, told, granted, reach, seat, (raise, || {}))
    }

    /// [`Self::take_reaching`], its store made to hold nothing by the
    /// second of `raise`.
    fn take_forgetting(
        &self,
        standing_by: StandingBy,
        told: &tokio::sync::watch::Receiver<bool>,
        granted: impl FnMut(),
        reach: impl FnMut() -> Result<(), String>,
        seat: impl FnMut(meridian_changes::TookOver) -> Result<meridian_changes::TookOver, NotSeated>,
        raise: (
            impl FnMut(&meridian_changes::TookOver) -> Result<u64, String>,
            impl FnMut(),
        ),
    ) -> Result<Option<(meridian_changes::TookOver, u64)>, String> {
        tokio::task::block_in_place(|| {
            seated_and_raised(
                &self.elector,
                (&standing_by, &self.renewals),
                told,
                granted,
                reach,
                seat,
                raise,
            )
        })
    }

    /// How a lake member stands by again on `bus`.
    fn lake(bus: &str) -> StandingBy {
        standing_by_as_the_lake(a_bus_whose_writer_answers(bus))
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
        "lake took nothing: its store's database did not answer in a way it can go on, and a seat \
         is taken only once it does: db error: FATAL: the database system is shutting down"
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

/// Rule A for a store of one database as of several (DL 2026-12-25, the
/// sync of PR 1b, point 1): a store keeps the take of a raise that failed,
/// its answer perhaps lost, and the attempt given up has it forget. So the
/// next attempt's reach finds a store holding nothing, with nothing a look
/// could re-take the seat by with no Lease read; it forgets once for each
/// raise that failed, and not where one stands. Over the stores' own fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_raise_that_fails_leaves_its_store_holding_no_take_at_the_next_reach() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let fence = meridian_changes::Fence::new();
    let (mut held, mut epoch, mut raises, mut forgotten) = (Vec::new(), 40, 0, 0);
    let seated = taker.take_forgetting(
        Taker::lake("member-test-taking-rule-a"),
        &told,
        || {},
        || {
            held.push(fence.token().epoch);
            Ok(())
        },
        |by| {
            epoch += 1;
            let generation = 1;
            Ok(meridian_changes::TookOver {
                token: Some(meridian_changes::token::Token { generation, epoch }),
                ..by
            })
        },
        (
            |by: &meridian_changes::TookOver| {
                fence.hold_taken(by);
                raises += 1;
                match raises {
                    1 | 2 => Err("the book is unavailable: its answer lost".into()),
                    _ => Ok(fence.token().epoch),
                }
            },
            || {
                fence.forget_taken();
                forgotten += 1;
            },
        ),
    );
    assert!(matches!(seated, Ok(Some((_, 43)))), "{seated:?}");
    assert_eq!(held, [0, 0, 0], "what each attempt's reach found held");
    assert_eq!(forgotten, 2, "once for each raise that failed");
    assert_eq!(fence.token().epoch, 43, "the raise that stood is held");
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
/// tests/postgres/serving.rs): each new Lease grant is told before its first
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

/// What a `reach` that hangs says once it gives up (r2d2's words).
const NOT_REACHED: &str = "lake took nothing: its store's database did not answer in a way it \
                           can go on, and a seat is taken only once it does: timed out waiting for connection";

/// R3 while an attempt is only reaching its database (the CTO, 2026-12-24,
/// 04:24): `reach` sends nothing to the record, so it is no take in
/// flight. A `reach` blocked past one lease duration from the grant, beside
/// a standby that reaches the database: the renewals end and the Lease is
/// released while it waits, and the standby holds it within its look.
/// Nothing is sent to the record when `reach` returns. Before, the Lease
/// was renewed for as long as `reach` waited -- up to its pool's 30 s --
/// and given back only once it returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_reach_blocked_past_a_lease_duration_releases_the_lease_to_a_ready_standby_as_it_waits() {
    let taker = a_taker().await;
    let began = Instant::now();
    let standby = a_ready_standby(&taker.api, "bor-b_1");
    let (tell, told) = tokio::sync::watch::channel(false);
    let returned = Arc::new(AtomicU64::new(0));
    let reached = Arc::clone(&returned);
    // Stopped once the standby holds the Lease.
    let stopped = tokio::spawn(async move {
        let took = tokio::time::timeout(Duration::from_secs(30), standby).await;
        let at = (began.elapsed(), reached.load(Ordering::SeqCst));
        tell.send(true).unwrap();
        (took, at)
    });
    let mut seats = 0;
    let seated = taker.take_reaching(
        Taker::lake("member-test-reaching-1"),
        &told,
        || {},
        || {
            std::thread::sleep(LEASE + Duration::from_secs(3));
            returned.fetch_add(1, Ordering::SeqCst);
            Err(NOT_REACHED.into())
        },
        |by| {
            seats += 1;
            Ok(by)
        },
        |_| Ok(7),
    );
    let (took, (at, returned_by_then)) = stopped.await.unwrap();
    assert!(matches!(took, Ok(Ok(true))), "the standby never took it");
    assert!(
        at >= LEASE && at <= LEASE + Duration::from_secs(2),
        "the standby held the Lease {at:?} after the grant: one lease duration and its own \
         look were wanted, the reach still waiting"
    );
    assert_eq!(returned_by_then, 0, "released only once its reach returned");
    assert!(matches!(seated, Ok(None)), "{seated:?}");
    assert_eq!(seats, 0, "the record was sent a take");
    assert_eq!(taker.api.holder(), "bor-b_1");
    assert_eq!(taker.downs(), Vec::<String>::new());
    assert!(!taker.renewals.running());
}

/// ... and with no standby: the Lease is released at one lease duration
/// all the same, while `reach` waits, and nobody holds it. Only once that
/// `reach` has returned does the member stand by again; it takes the free
/// Lease, a new grant, reaches its database and seats.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_reach_blocked_past_a_lease_duration_with_no_standby_stands_by_again_once_it_returns() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let api = taker.api.clone();
    let between = tokio::spawn(async move {
        tokio::time::sleep(LEASE + Duration::from_secs(1)).await;
        api.holder()
    });
    let said = std::cell::RefCell::new(Vec::new());
    let seated = taker.take_reaching(
        Taker::lake("member-test-reaching-2"),
        &told,
        || said.borrow_mut().push("granted"),
        || {
            said.borrow_mut().push("reach");
            if said.borrow().len() == 1 {
                std::thread::sleep(LEASE + Duration::from_secs(3));
            }
            Ok(())
        },
        |by| {
            said.borrow_mut().push("seat");
            Ok(by)
        },
        |_| Ok(7),
    );
    assert_eq!(
        between.await.unwrap(),
        "",
        "its Lease kept past one lease duration, its reach still waiting"
    );
    assert!(matches!(seated, Ok(Some((_, 7)))), "{seated:?}");
    assert_eq!(
        said.into_inner(),
        ["reach", "granted", "reach", "seat"],
        "a take was sent on a Lease given back, or its new grant was not told"
    );
    assert_eq!(taker.api.holder(), "bor-a_1");
    assert_eq!(taker.downs(), Vec::<String>::new());
    taker.renewals.stop().await;
}

/// The CTO's condition: between the release and the blocked `reach`'s
/// return the member is not ready, and takes no Lease again -- the free
/// Lease is not written, and no grant is told -- though the Lease is free
/// and nothing else gates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_member_whose_reach_is_still_blocked_is_not_ready_and_takes_no_lease_again() {
    let taker = a_taker().await;
    let (tell, told) = tokio::sync::watch::channel(false);
    let grants = Arc::new(AtomicU64::new(0));
    let (api, granted) = (taker.api.clone(), Arc::clone(&grants));
    let between = tokio::spawn(async move {
        tokio::time::sleep(LEASE + Duration::from_secs(1)).await;
        let landed = api.landed.lock().unwrap().len();
        let mut seen = Vec::new();
        for _ in 0..6 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            seen.push((api.holder(), ready(), granted.load(Ordering::SeqCst)));
        }
        let written = api.landed.lock().unwrap().len() - landed;
        tell.send(true).unwrap();
        (seen, written)
    });
    crate::mark_ready(false);
    let mut seats = 0;
    let seated = taker.take_reaching(
        Taker::lake("member-test-reaching-3"),
        &told,
        || {
            grants.fetch_add(1, Ordering::SeqCst);
        },
        || {
            std::thread::sleep(LEASE + Duration::from_secs(5));
            Ok(())
        },
        |by| {
            seats += 1;
            Ok(by)
        },
        |_| Ok(7),
    );
    let (seen, written) = between.await.unwrap();
    assert_eq!(
        seen,
        vec![(String::new(), false, 0); 6],
        "its Lease's holder, its readiness and its grants while its reach was still blocked"
    );
    assert_eq!(
        written, 0,
        "the Lease was written while its reach was blocked"
    );
    assert!(matches!(seated, Ok(None)), "{seated:?}");
    assert_eq!(seats, 0, "the record was sent a take");
    assert!(!taker.renewals.running());
}

/// A stop while `reach` is blocked: the Lease is released at once, as on
/// any planned stop, while it waits -- a standby takes over at its next
/// look, not once the pool gives up. When `reach` returns nothing is sent
/// to the record, and the Lease is written no more.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stop_while_reach_is_blocked_releases_the_lease_as_it_waits() {
    let taker = a_taker().await;
    let (tell, told) = tokio::sync::watch::channel(false);
    let returned = Arc::new(AtomicU64::new(0));
    let (api, reached) = (taker.api.clone(), Arc::clone(&returned));
    let between = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        tell.send(true).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        (api.holder(), reached.load(Ordering::SeqCst))
    });
    let mut seats = 0;
    let seated = taker.take_reaching(
        Taker::lake("member-test-reaching-stop"),
        &told,
        || {},
        || {
            std::thread::sleep(Duration::from_secs(4));
            returned.fetch_add(1, Ordering::SeqCst);
            Ok(())
        },
        |by| {
            seats += 1;
            Ok(by)
        },
        |_| Ok(7),
    );
    assert_eq!(
        between.await.unwrap(),
        (String::new(), 0),
        "a second after its stop, its reach still blocked: the Lease's holder"
    );
    assert!(matches!(seated, Ok(None)), "{seated:?}");
    assert_eq!(seats, 0, "the record was sent a take, told to stop");
    assert!(!taker.renewals.running());
    let landed = taker.written().1;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        (taker.api.holder(), taker.written().1),
        (String::new(), landed),
        "the Lease written after its release"
    );
}

/// The Lease is read, never assumed, before every seat take, a retry's
/// included (the read-only review's point 1). A raise fails after the
/// seat is taken; another member takes the Lease, and seats, just after
/// this member's renewal, so no renewal has read it when the retry comes.
/// The retry reads the Lease, finds it another's, sends nothing to the
/// record and stands by again: the successor keeps its seat. Before, the
/// retry took the seat again from whoever held it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_retry_reads_the_lease_before_its_take_and_takes_nothing_from_a_successor() {
    let taker = a_taker().await;
    let (tell, told) = tokio::sync::watch::channel(false);
    let tell = Arc::new(tell);
    let (mut seats, mut reaches) = (0, 0);
    let seated = taker.take_reaching(
        Taker::lake("member-test-lease-read"),
        &told,
        || {},
        || {
            reaches += 1;
            Ok(())
        },
        |by| {
            seats += 1;
            Ok(by)
        },
        |_| {
            // Failed a second after the grant. The successor takes the
            // Lease half a second past this member's renewal at 2 s; the
            // retry comes at 3 s, the next renewal at 4 s.
            std::thread::sleep(Duration::from_secs(1));
            let (api, tell) = (taker.api.clone(), Arc::clone(&tell));
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1_500)).await;
                super::standing::named(&api, "bor-b_1");
                tokio::time::sleep(Duration::from_millis(1_200)).await;
                tell.send(true).unwrap();
            });
            Err(
                "the book is unavailable: db error: FATAL: terminating connection due to \
                 administrator command"
                    .into(),
            )
        },
    );
    assert_eq!(
        taker.downs(),
        Vec::<String>::new(),
        "a renewal read the successor before the retry: this test's timing"
    );
    // The CTO's condition on the take-over review's finding 1: `reach`
    // holds the book's and the lake's pin, a write to the store, and a
    // member that knows its Lease has gone writes nothing. Before, the
    // Lease was read only after `reach`: red with 2 reaches.
    assert_eq!(reaches, 1, "the retry reached, and pinned, on a Lease gone");
    assert_eq!(seats, 1, "the retry took the seat from its successor");
    assert!(matches!(seated, Ok(None)), "{seated:?}");
    assert_eq!(taker.api.holder(), "bor-b_1", "the successor's Lease");
    assert!(!taker.renewals.running());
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
/// whose record was not reached, is not ended with its lease given back:
/// it is tried again, and gives it back after one lease duration
/// (`seated_and_raised`).
#[tokio::test(start_paused = true)]
async fn a_taker_that_did_not_reach_the_record_keeps_its_lease() {
    let api = Unreliable::default();
    let elector = tokio::sync::Mutex::new(holding_on(&api).await);
    for failed in [
        "lake took nothing: its store's database did not answer in a way it can go on, and a seat is taken only once it does: refused",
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
    let not = NotSeated::no_right(
        "lake took nothing: its seat lake/1 was not taken through the ownership record: \
         seat take refused: this login holds no EXECUTE on ownership_take_seat: \
         permission denied for function ownership_take_seat"
            .into(),
    );
    given_back_where_refused(Some(&elector), "lake", &not).await;
    assert_eq!(api.holder(), "bor-a_1", "{not:?}");
}

/// The take-over review's finding 1 (the CTO, 2026-12-24): the book's and
/// the lake's naming and read of their owners is part of every attempt of
/// a writer that took a lease, with `reach`. One that fails once -- the
/// database's primary changing under it -- is an attempt that got nothing
/// through: tried again in place, the Lease kept and renewed, the process
/// not ended, and run again before the raise. Before, it ran once between
/// the Lease and the seat, outside the attempt, and its failure ended the
/// process holding the Lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_leased_writers_owners_read_that_fails_once_is_tried_again_its_lease_kept_and_renewed() {
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let holding = Holding::sole("launcher");
    let standing_by = Taker::lake("member-test-owners-read");
    let before = taker.written();
    let (mut reaches, mut named, mut raises) = (0, 0, 0);
    let epoch = tokio::task::block_in_place(|| {
        holding.epoch_by_its_lease(
            (&taker.elector, &standing_by),
            &told,
            || {
                reaches += 1;
                Ok(())
            },
            || {
                named += 1;
                if named == 1 {
                    return Err("the book is unavailable: db error: FATAL: the database \
                                system is shutting down"
                        .into());
                }
                Ok(())
            },
            (
                |_| {
                    raises += 1;
                    Ok(9)
                },
                || {},
            ),
        )
    });
    assert_eq!(epoch, Ok(Some(9)), "ended, or not seated");
    assert_eq!((reaches, named, raises), (2, 2, 1));
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let after = taker.written();
    assert_eq!(taker.api.holder(), "bor-a_1");
    assert_eq!(after.0, before.0, "the Lease changed hands");
    assert!(after.1 > before.1, "the Lease was not renewed: {after:?}");
    holding.renewals.stop().await;
}

/// The CTO's ruling of 2026-12-24 (batch d, point 3; rule 1051): a leased
/// member whose raise keeps failing says why in its report's `waiting`,
/// which `status` shows -- the raise's own words, within one attempt --
/// and no longer once a raise succeeds. Before, it cycled saying why only
/// in its log.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_raise_that_keeps_failing_is_said_in_the_report_until_one_succeeds() {
    const WHY: &str = "the lake could not take over: the lake is unavailable: db error: ERROR: \
                       cannot execute UPDATE in a read-only transaction";
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let seen = std::cell::RefCell::new(Vec::new());
    let mut raises = 0;
    let seated = taker.take_reaching(
        Taker::lake("member-test-raise-said"),
        &told,
        || {},
        || {
            seen.borrow_mut().push(said().waiting());
            Ok(())
        },
        Ok,
        |_| {
            raises += 1;
            if raises < 3 {
                Err(WHY.into())
            } else {
                Ok(7)
            }
        },
    );
    assert!(matches!(seated, Ok(Some((_, 7)))), "{seated:?}");
    assert_eq!(seen.into_inner(), ["", WHY, WHY]);
    assert_eq!(said().waiting(), "", "said still, once it serves");
    taker.renewals.stop().await;
}

/// Rule C (the CTO, 2026-12-24; review 2's finding 6): a leased member
/// whose attempt got nothing through says why in its report's `waiting`
/// whichever step failed -- the reach (and the naming, which runs with
/// it), the seat take, the raise -- within one attempt, and no longer once
/// it serves. Before, only a failed raise was said, and a member cycling
/// on its reach or its seat take said why only in its log.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_attempt_that_fails_at_any_step_is_said_in_the_report_until_it_serves() {
    for step in ["reach", "seat", "raise"] {
        let why = format!("the lake's {step} got nothing through [sqlstate 57P01]");
        let taker = a_taker().await;
        let (_tell, told) = tokio::sync::watch::channel(false);
        let seen = std::cell::RefCell::new(Vec::new());
        let attempts = std::cell::Cell::new(0);
        let fails = |at: &str| (at == step && attempts.get() == 1).then(|| why.clone());
        let seated = taker.take_reaching(
            Taker::lake(&format!("member-test-said-{step}")),
            &told,
            || {},
            || {
                attempts.set(attempts.get() + 1);
                seen.borrow_mut().push(said().waiting());
                fails("reach").map_or(Ok(()), Err)
            },
            |by| fails("seat").map_or(Ok(by), |why| Err(NotSeated::unsettled(why))),
            |_| fails("raise").map_or(Ok(7), Err),
        );
        assert!(matches!(seated, Ok(Some((_, 7)))), "{step}: {seated:?}");
        assert_eq!(seen.into_inner(), [String::new(), why.clone()], "{step}");
        assert_eq!(said().waiting(), "", "{step}: said still, once it serves");
        taker.renewals.stop().await;
    }
}

/// R4's wire (the take-over review, "R4's wire is untested"): the leased
/// half of `Holding::epoch` tells its seat of each new Lease grant, so the
/// seat a lost take read under the last grant is forgotten. Its record is
/// never reached here: each attempt reaches nothing, the Lease is given
/// back after one lease duration and taken again, and from that grant the
/// read is kept no more. Red with the `granted` call taken out: kept
/// at every attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_leased_writers_new_grant_forgets_the_seat_its_lost_take_read() {
    let taker = a_taker().await;
    let (tell, told) = tokio::sync::watch::channel(false);
    let seats = crate::record::Seats::through(
        meridian_changes::seat::Seat {
            store: "lake".into(),
            writer_group: 1,
            writer_groups: 2,
        },
        || Err("the connect to the record: refused".into()),
        crate::floor::Look::waiting(),
    );
    seats.kept_a_read(meridian_changes::seat::Now {
        holder: Some("bor-b_1".into()),
        epoch: 4,
        generation: 1,
        writer_groups: Some(2),
    });
    let holding = Holding::started("lake", seats.clone(), "bor-a_1");
    let standing_by = Taker::lake("member-test-r4-wire");
    let watched = seats.clone();
    tokio::spawn(async move {
        // Until the read is forgotten, or for long enough that it never
        // will be; then one more attempt, and a stop.
        for _ in 0..200 {
            if !watched.keeps_a_read() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(2_500)).await;
        tell.send(true).unwrap();
    });
    let mut kept = Vec::new();
    let epoch = tokio::task::block_in_place(|| {
        holding.epoch_by_its_lease(
            (&taker.elector, &standing_by),
            &told,
            || {
                kept.push(seats.keeps_a_read());
                Ok(())
            },
            || Ok(()),
            (|_| Ok(0), || {}),
        )
    });
    assert_eq!(epoch, Ok(None), "told to stop, its record never reached");
    assert_eq!(kept.first(), Some(&true), "{kept:?}");
    assert_eq!(
        kept.last(),
        Some(&false),
        "a new grant kept the seat its lost take read: {kept:?}"
    );
}

/// Rule B as re-ruled (the CTO, 2026-12-24, second ruling): a right the
/// member's login is not granted yet (SQLSTATE 42501) is a passing cause
/// between a migration's schema and its grant, so wherever an attempt
/// meets it but the take's own call -- the store's reach, the pin, the
/// pin's read of the record and the owners' read, which all run in the
/// reach here; the list of its items inside the take; the raise -- the
/// attempt got nothing through: said in `waiting` within that attempt,
/// its code kept and never worded as silence, and the member seated by
/// the same process once the grant lands. Red at the reach and the seat
/// with rule C's one set taken back to the raise alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_right_not_granted_yet_is_said_with_its_code_and_waited_out_wherever_it_is_met() {
    for place in ["reach", "list", "raise"] {
        let why = format!(
            "the lake's {place}: db error: ERROR: permission denied for table lake_change_head \
             [sqlstate 42501]"
        );
        let taker = a_taker().await;
        let (_tell, told) = tokio::sync::watch::channel(false);
        let seen = std::cell::RefCell::new(Vec::new());
        let attempts = std::cell::Cell::new(0);
        let lacks = |at: &str| (at == place && attempts.get() == 1).then(|| why.clone());
        let seated = taker.take_reaching(
            Taker::lake(&format!("member-test-no-right-{place}")),
            &told,
            || {},
            || {
                attempts.set(attempts.get() + 1);
                seen.borrow_mut().push(said().waiting());
                lacks("reach").map_or(Ok(()), Err)
            },
            |by| lacks("list").map_or(Ok(by), |why| Err(NotSeated::unsettled(why))),
            |_| lacks("raise").map_or(Ok(7), Err),
        );
        assert!(
            matches!(seated, Ok(Some((_, 7)))),
            "{place}: seated once granted, its process not ended: {seated:?}"
        );
        let seen = seen.into_inner();
        assert_eq!(seen.len(), 2, "{place}: seated at its next attempt");
        assert!(
            seen[1].contains("[sqlstate 42501]") && !seen[1].contains("silen"),
            "{place}: {}",
            seen[1]
        );
        assert!(
            !seen[1].contains(meridian_changes::seat::CONTROL_SILENT),
            "{place}"
        );
        assert_eq!(said().waiting(), "", "{place}: said still, once it serves");
        taker.renewals.stop().await;
    }
}

/// Rule B as re-ruled, its last test: a right not granted that stays at
/// the reach sends the record no seat take, attempt after attempt -- so
/// no ownership `change` row is written -- and ends no process: the
/// member is seated once the grant lands. Its Lease passes meanwhile (the
/// test taker's is 6 s).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_right_not_granted_that_stays_at_the_reach_takes_no_seat_and_ends_no_process() {
    const WHY: &str = "the lake's database: db error: ERROR: permission denied for table \
                       lake_change_head [sqlstate 42501]";
    let taker = a_taker().await;
    let (_tell, told) = tokio::sync::watch::channel(false);
    let attempts = std::cell::Cell::new(0);
    let takes_while_refused = std::cell::Cell::new(0);
    let seated = taker.take_reaching(
        Taker::lake("member-test-no-right-stays"),
        &told,
        || {},
        || {
            attempts.set(attempts.get() + 1);
            if attempts.get() <= 4 {
                Err(WHY.to_string())
            } else {
                Ok(())
            }
        },
        |by| {
            if attempts.get() <= 4 {
                takes_while_refused.set(takes_while_refused.get() + 1);
            }
            Ok(by)
        },
        |_| Ok(7),
    );
    assert!(matches!(seated, Ok(Some((_, 7)))), "{seated:?}");
    assert_eq!(
        attempts.get(),
        5,
        "tried again in place, four times refused"
    );
    assert_eq!(
        takes_while_refused.get(),
        0,
        "a seat take under a reach refused"
    );
    assert_eq!(said().waiting(), "", "said still, once it serves");
    taker.renewals.stop().await;
}
