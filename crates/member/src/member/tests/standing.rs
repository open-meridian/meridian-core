//! A leased writer's seat take, and how it stands by again on its lease
//! where the record refuses the take for what time settles (M2 2.5).

use super::*;

/// Review rows PR 1 R5 F1: a writer that took its lease, told to stop
/// before its first try of its seat, ends its start holding nothing: its
/// lease is given up, for its standby to take at its next look (ruled
/// 2026-11-15). Before, it ended with the lease naming it, and its group
/// had no writer until the lease lapsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_leased_writer_told_to_stop_before_its_first_seat_take_gives_its_lease_up() {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let (_tell, told) = tokio::sync::watch::channel(true);
    let mut tried = 0;
    let seated = tokio::task::block_in_place(|| {
        seated_holding_its_lease(
            &elector,
            &standing_by_as_the_lake(a_bus_whose_writer_answers("member-test-standing")),
            &told,
            |_| {
                tried += 1;
                Ok(meridian_changes::TookOver::unnamed("seated"))
            },
        )
    });
    assert!(matches!(seated, Ok(None)), "told to stop: {seated:?}");
    assert_eq!(tried, 0, "it took a seat, told to stop");
    assert_eq!(
        api.holder(),
        "",
        "it stopped with the lease naming it: its group has no writer until it lapses"
    );
}

/// The refusal of a take whose store's seed has not passed.
pub(super) fn seed_not_passed() -> NotSeated {
    NotSeated {
        words: "seat take refused: the store's seed has not passed".into(),
        refused: true,
        another: false,
        not_yet: true,
        no_right: false,
    }
}

/// The Lease of `api` named to `holder`, as another member's write.
pub(super) fn named(api: &Unreliable, holder: &str) {
    let mut held = api.held.lock().unwrap();
    let current = held.as_mut().unwrap();
    current.holder = holder.into();
    current.duration_seconds = if holder.is_empty() { 1 } else { 6 };
    current.transitions += u64::from(!holder.is_empty());
    current.resource_version = (current.resource_version.parse::<u64>().unwrap() + 1).to_string();
}

/// A bus whose lake writer answers its change log.
pub(super) fn a_bus_whose_writer_answers(name: &str) -> Arc<Bus> {
    let bus = Arc::new(Bus::single(
        name,
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "lake", Record::lake_of(&[("P0", 2)]));
    bus
}

/// How a lake member stands by on its lease on `bus`, looking every second.
pub(super) fn standing_by_as_the_lake(bus: Arc<Bus>) -> StandingBy {
    StandingBy {
        bus,
        component: "lake",
        domain: Some("lake"),
        ready_lag: Duration::from_secs(1),
        look_every: Duration::from_secs(1),
        newer: None,
    }
}

/// Review rows PR 1 R5 F2 (M2 2.5, 10.13 Liveness: "a v32 leased member is
/// Ready as a standby while it waits for the seed"): a writer that gave its
/// lease back because its store's seed has not passed stands by as it did
/// the first time -- it follows the member that took the lease, and is
/// ready while its lag is under its bound -- and is a standby no longer,
/// its follower stopped and its pod not ready, before it tries its take
/// again. Before, it followed nobody and was never ready: a roll at
/// maxUnavailable 0 stopped at it, with the seed waiting on the older
/// members that roll had still to stop.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_leased_writer_standing_by_again_follows_its_writer_and_is_ready() {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let bus = a_bus_whose_writer_answers("member-test-standing-by-again");
    let (_tell, told) = tokio::sync::watch::channel(false);
    crate::mark_ready(false);
    // An older member takes the lease given back, and serves.
    let (older, asked) = (api.clone(), Arc::clone(&bus));
    let stood_by = tokio::spawn(async move {
        until("the lease given back", || older.holder().is_empty()).await;
        named(&older, "bor-b_1");
        let mut stood_by = false;
        for _ in 0..80 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            stood_by = ready()
                && said().mode() == Mode::Standby.as_str()
                && meridian_changes::followed(&asked, "lake");
            if stood_by {
                break;
            }
        }
        // The roll stops it: its lease released.
        named(&older, "");
        stood_by
    });
    let mut tries = 0;
    let mut serving_as_it_tried = Vec::new();
    let seated = tokio::task::block_in_place(|| {
        seated_holding_its_lease(
            &elector,
            &standing_by_as_the_lake(Arc::clone(&bus)),
            &told,
            |_| {
                tries += 1;
                if tries == 1 {
                    return Err(seed_not_passed());
                }
                // Past a follower's next look, which would say it ready.
                for _ in 0..3 {
                    serving_as_it_tried.push((said().mode(), ready()));
                    std::thread::sleep(Duration::from_millis(600));
                }
                Ok(meridian_changes::TookOver::unnamed("seated"))
            },
        )
    });
    assert!(matches!(seated, Ok(Some(_))), "{seated:?}");
    assert!(
        stood_by.await.unwrap(),
        "standing by again it followed nobody, or was never ready: a roll stops at it"
    );
    assert_eq!(
        serving_as_it_tried,
        vec![("writer".to_string(), false); 3],
        "a standby still as it took its seat: ready, or its follower left running"
    );
}

/// Review rows PR 1 R5 F8 (M2 2.4: the store's row written at its raise is a
/// record): a writer that stood by again records the take of the lease it
/// holds now -- why, from whom, when -- never the first one's. Before, the
/// record said why it first took the lease, though another member had held
/// it since.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_leased_writer_seated_after_standing_by_again_records_the_take_it_holds_by() {
    let api = Unreliable::default();
    let elector = Arc::new(tokio::sync::Mutex::new(holding_on(&api).await));
    let bus = a_bus_whose_writer_answers("member-test-take-it-holds-by");
    let (_tell, told) = tokio::sync::watch::channel(false);
    // Another member takes the lease given back, and never renews it.
    let other = api.clone();
    let taken = tokio::spawn(async move {
        until("the lease given back", || other.holder().is_empty()).await;
        named(&other, "bor-b_1");
    });
    let mut takes = Vec::new();
    let seated = tokio::task::block_in_place(|| {
        seated_holding_its_lease(
            &elector,
            &standing_by_as_the_lake(Arc::clone(&bus)),
            &told,
            |by| {
                takes.push((by.why.clone(), by.previous.clone()));
                if takes.len() == 1 {
                    return Err(seed_not_passed());
                }
                Ok(by)
            },
        )
    });
    taken.await.unwrap();
    assert!(matches!(seated, Ok(Some(_))), "{seated:?}");
    assert_eq!(
        takes,
        [
            (meridian_changes::LEASE_FREE.to_string(), String::new()),
            (meridian_changes::LEASE_LAPSED.to_string(), "bor-b".into()),
        ],
        "why it took the lease, and from whom, each time it did"
    );
}

/// The review of c2c7e322..b925dfdd, finding 5 (DL 2026-12-23, "a task of
/// its own", 4): a writer whose release fails at its step-down ends its
/// process, and the process its pod starts has another name, `<pod>_<its
/// start>`. Its Lease names a process that has ended until it lapses: the
/// new process, its ask taken and its tail held, is not found the Lease's
/// own and does not hold it before then, and takes it within a lease
/// duration and two looks of the release that failed. The register said
/// it came back named by its own Lease and kept it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_whose_release_failed_comes_back_under_another_name_and_waits_for_the_lapse() {
    use super::refused::a_member;
    let api = Unreliable::default();
    let first = "bor-a_17f3a2b4c5d6e7f8";
    let mut writer = a_member(&api, first);
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    // Its step-down: every write of the release fails, for its second.
    api.writes_failing.store(1_000, Ordering::SeqCst);
    let failed = Instant::now();
    let_go_stepping_down(
        &ServingOn::default(),
        &tokio::sync::Mutex::new(writer),
        "bor",
    )
    .await;
    api.writes_failing.store(0, Ordering::SeqCst);
    assert_eq!(api.holder(), first, "the release failed: it is still named");
    // Its pod starts it again: the same pod, a later start.
    let again = "bor-a_17f3a2b4d0000000";
    let seen = Asked::default();
    let on = seen.refusals();
    seen.asked(on, on, true);
    assert!(seen.tail_held(on, on));
    let mut back = a_member(&api, again);
    let (_never, mut told) = tokio::sync::watch::channel(false);
    let standing = super::super::standing::stand_by_seeing(
        &mut back,
        Duration::from_secs(1),
        "bor",
        &mut told,
        None,
        Some(&seen),
    );
    tokio::pin!(standing);
    let lease = Duration::from_secs(6);
    let early = tokio::time::timeout(lease - Duration::from_secs(2), &mut standing).await;
    assert!(
        early.is_err(),
        "it held the Lease {:?} after the release failed, before the lapse: found its own",
        failed.elapsed()
    );
    assert_eq!(api.holder(), first, "named to the process that ended");
    assert!(
        tokio::time::timeout(Duration::from_secs(2) + Duration::from_secs(3), standing)
            .await
            .expect("it takes the Lease once it lapses"),
        "it holds the lease"
    );
    let took = failed.elapsed();
    println!("a failed release to the next take: {took:?}");
    assert!(
        took >= lease && took <= lease + Duration::from_secs(3),
        "taken {took:?} after the release failed: the lapse, the release's own second and two \
         looks were wanted"
    );
    assert_eq!(api.holder(), again);
}

/// The take-over's handover, item (a): a look at the record that fails
/// defers this standby while it fails (asked.rs's INTERIM), and no longer
/// once a later look answers its own count, nothing having told of
/// another. Its writer holds the Lease; its looks answer its own count,
/// fail once, and answer its own count from there; the writer releases
/// after the failed look. The standby takes the released Lease at its next
/// look. Before, the failed look was kept a whole lease duration: the
/// standby read ready and left the free Lease about 5 s.
#[tokio::test(start_paused = true)]
async fn a_standby_whose_look_failed_once_takes_a_released_lease_at_its_next_own_answer() {
    use super::refused::a_member;
    let api = Unreliable::default();
    let mut writer = a_member(&api, "bor-a_1");
    assert_eq!(
        writer.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let looks = AtomicU64::new(0);
    let newer: Arc<NewerLook> = Arc::new(move || match looks.fetch_add(1, Ordering::SeqCst) {
        1 => Err("the read of the seat (SELECT ownership_seat_now): refused".into()),
        _ => Ok(Count::Own),
    });
    let mut standby = a_member(&api, "bor-b_1");
    let standing = tokio::spawn(async move {
        let (_never, mut told) = tokio::sync::watch::channel(false);
        super::super::standing::stand_by_seeing(
            &mut standby,
            Duration::from_secs(1),
            "bor",
            &mut told,
            Some(newer),
            None,
        )
        .await
    });
    // Past its second look, the one that failed.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    named(&api, "");
    let took = tokio::time::timeout(Duration::from_secs(1), standing).await;
    assert!(
        matches!(took, Ok(Ok(true))),
        "the record answers its own count again, and it left the released Lease: {took:?}"
    );
    assert_eq!(api.holder(), "bor-b_1");
}

/// A standby on `record`, ready while its lag is under a second, once the
/// writer has its interest.
pub(super) async fn standing_by_on(
    name: &str,
    record: &Arc<Record>,
) -> (Arc<Bus>, tokio::task::JoinHandle<()>) {
    let bus = Arc::new(Bus::single(
        name,
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ));
    meridian_changes::serve(&bus, "book", record.clone());
    let following = tokio::spawn(follow(
        Arc::clone(&bus),
        "book",
        Duration::from_secs(1),
        None,
    ));
    until("the standby's interest", || {
        meridian_changes::followed(&bus, "book")
    })
    .await;
    (bus, following)
}
