//! The ownership record silent as a frozen server is: it takes a session
//! and never answers (M2 6.1; T12). What asks it for an account or a
//! partition is refused in time, naming it, and no handler is held.

use super::*;
use meridian_bor::partition_moves::Mover;
use meridian_bor::spread::Spread;
use meridian_bor::store::StoreError;
use meridian_changes::groups::Groups;
use meridian_changes::moves::points;
use meridian_changes::seat::CONTROL_SILENT;

/// Past what a read of the record is waited for, and a slow machine's
/// share on top.
const READ_WITHIN: Duration = Duration::from_secs(2);

/// Group 0's member over `h`'s databases, its sessions on the record made
/// by `open`.
pub(in super::super) fn asking(
    h: &TwoDatabases,
    open: impl Fn() -> Result<postgres::Client, String> + Send + Sync + 'static,
) -> Arc<Spread> {
    let groups = Groups::new(0, 2).unwrap();
    let open: Arc<meridian_changes::as_read::OpenRecord> = Arc::new(open);
    let stores: Vec<_> = h
        .urls
        .iter()
        .map(|url| {
            let store = PostgresStore::connect(url, 4).unwrap();
            let store = store.with_groups(groups).with_partitions(8);
            store.places_through_record(Arc::clone(&open), Arc::new(|| None));
            Arc::new(store)
        })
        .collect();
    Arc::new(Spread::new(stores, groups))
}

/// A session asked of `url`, as a member asks one.
fn session(url: &str) -> Result<postgres::Client, String> {
    postgres::Client::connect(url, postgres::NoTls).map_err(|failed| failed.to_string())
}

/// `ask` made of `member` on a thread of its own: refused within `bound`,
/// naming the record.
fn refused_in<T: std::fmt::Debug + Send + 'static>(
    bound: Duration,
    what: &str,
    member: &Arc<Spread>,
    ask: impl FnOnce(&Spread) -> Result<T, StoreError> + Send + 'static,
) {
    let refused = refusal_in(bound, what, member, ask);
    assert!(refused.contains(CONTROL_SILENT), "{what}: {refused}");
}

/// What `ask`, so made, is refused with within `bound`.
fn refusal_in<T: std::fmt::Debug + Send + 'static>(
    bound: Duration,
    what: &str,
    member: &Arc<Spread>,
    ask: impl FnOnce(&Spread) -> Result<T, StoreError> + Send + 'static,
) -> String {
    let (said, answer) = std::sync::mpsc::channel();
    let member = Arc::clone(member);
    std::thread::spawn(move || said.send(ask(&member)));
    let answer = answer.recv_timeout(bound);
    let answer = answer.unwrap_or_else(|_| panic!("{what}: held by a record that never answers"));
    let refused = answer.expect_err(what);
    assert!(
        matches!(
            refused,
            StoreError::Unavailable(_) | StoreError::RecordUnread(_)
        ),
        "{what}: {refused:?}"
    );
    refused.to_string()
}

/// Each read of the record for an account this member has not seen, and for
/// a partition: refused in time. Before, each was waited for without a
/// limit, and held its handler.
#[test]
fn what_asks_a_record_that_never_answers_is_refused_in_time() {
    let h = two_databases();
    let hangs = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hangs.local_addr().unwrap().port();
    let never = format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable");
    let member = asking(&h, move || session(&never));
    refused_in(READ_WITHIN, "whether to place it", &member, |member| {
        member.placement_needed("ACC-NEVER-SEEN")
    });
    refused_in(READ_WITHIN, "a first placement", &member, |member| {
        member.place_first("ACC-NEVER-SEEN", "ACC-NEVER-SEEN")
    });
    refused_in(READ_WITHIN, "the accounts in reach", &member, |member| {
        member.database(0).accounts_in_reach()
    });
    // As a member starts and on its timer: these may list a store's items.
    refused_in(READ_WITHIN, "the partitions out of reach", &member, |m| {
        m.database(0)
            .look_out_of_reach()
            .map_err(meridian_bor::store::StoreError::Unavailable)
    });
    refused_in(READ_WITHIN, "the partitions' owners", &member, |m| {
        let stores = [m.database(0).clone(), m.database(1).clone()];
        meridian_bor::postgres::PostgresStore::read_owners_from(&stores)
    });
    let mover = Mover::new(
        vec![member.database(0).clone(), member.database(1).clone()],
        Groups::new(0, 2).unwrap(),
        meridian_changes::moves::Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(
        Arc::new({
            let never = format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable");
            move || session(&never)
        }),
        Arc::new(|| None),
    );
    refused_in(READ_WITHIN, "a move by hand", &member, move |_| {
        mover.check(&meridian_domain::v1::MoveBookPartitionRequest {
            partition: partition_of(0, 0),
            target_group: 1,
            reason: "a test".into(),
        })
    });
    drop(hangs);
}

/// The same reads made for a request whose caller waits 700 ms more, less
/// than a silent record is waited for: each refused before its caller is
/// gone, by that caller's time, and the record not called silent for it.
#[test]
fn a_request_beside_a_silent_record_is_refused_before_its_caller_is_gone() {
    const LEFT: Duration = Duration::from_millis(700);
    let h = two_databases();
    let hangs = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hangs.local_addr().unwrap().port();
    let never = format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable");
    let member = asking(&h, move || session(&never));
    let late = |ask: fn(&Spread) -> Result<(), StoreError>| {
        move |member: &Spread| {
            let ends = Instant::now() + LEFT;
            meridian_bus::read_after::within_deadline(Some(ends), || ask(member))
        }
    };
    let placed = late(|member| {
        member
            .place_first("ACC-NEVER-SEEN", "ACC-NEVER-SEEN")
            .map(drop)
    });
    let placed = refusal_in(LEFT, "a first placement", &member, placed);
    let needed = late(|member| member.placement_needed("ACC-NEVER-SEEN").map(drop));
    let needed = refusal_in(LEFT, "whether to place it", &member, needed);
    for refused in [placed, needed] {
        let ended = refused.contains(meridian_changes::seat::CALLERS_TIME_ENDED);
        assert!(ended && !refused.contains(CONTROL_SILENT), "{refused}");
    }
    drop(hangs);
}

/// The record falls silent as it is asked to write a first placement: the
/// placement is refused within the bound the ownership statements have, and
/// asked again once it answers, made. Before, it was waited for without a
/// limit.
#[test]
fn a_first_placement_the_record_never_answers_is_refused_and_made_when_asked_again() {
    let h = two_databases();
    let silence = Arc::new(Silence::before(&h.record));
    let through = silence.through(&h.record);
    let member = asking(&h, move || session(&through));
    let account = "ACC-PLACE-SILENT";
    let falls = Arc::clone(&silence);
    points::arm(
        "book.place.asked",
        account,
        Arc::new(move |_: &str| {
            falls.falls();
            Ok(())
        }),
    );
    refused_in(
        Duration::from_secs(7),
        "a first placement",
        &member,
        move |member| member.place_first(account, account),
    );
    points::disarm("book.place.asked", account);
    let record = h.record.to_string();
    let again = asking(&h, move || session(&record));
    let placed = again.place_first(account, account).expect("asked again");
    assert_eq!(again.partition_of(account), Some(placed));
}

/// The same where as many reads of the record as may be are given up on by
/// then, so that the placement is refused unasked: its session waits for the
/// silent record as it is closed, and never on the thread that places.
#[test]
fn a_first_placement_refused_unasked_never_waits_to_close_its_session() {
    let h = two_databases();
    let silence = Arc::new(Silence::before(&h.record));
    let through = silence.through(&h.record);
    let member = asking(&h, move || session(&through));
    let account = "ACC-PLACE-UNASKED";
    let asks = Arc::clone(&member);
    points::arm(
        "book.place.asked",
        account,
        Arc::new(move |_: &str| {
            silence.falls();
            std::thread::scope(|threads| {
                for n in 0..40 {
                    let asks = &asks;
                    threads.spawn(move || {
                        let unplaced = format!("ACC-UNANSWERED-{n}");
                        asks.placement_needed(&unplaced).expect_err("silent");
                    });
                }
            });
            Ok(())
        }),
    );
    refused_in(
        Duration::from_secs(5),
        "a first placement refused unasked",
        &member,
        move |member| member.place_first(account, account),
    );
    points::disarm("book.place.asked", account);
}

/// More first placements at once than the reads given up on may be: each
/// hears its own answer, however slow, and none is refused for the others.
#[test]
fn many_first_placements_at_once_are_each_answered() {
    let h = two_databases();
    let member = asking(&h, || {
        std::thread::sleep(Duration::from_millis(300));
        Err("no route to host".into())
    });
    let asked: Vec<_> = (0..48)
        .map(|n| {
            let member = Arc::clone(&member);
            std::thread::spawn(move || {
                let account = format!("ACC-MANY-{n}");
                member
                    .place_first(&account, &account)
                    .unwrap_err()
                    .to_string()
            })
        })
        .collect();
    for asked in asked {
        let heard = asked.join().unwrap();
        assert!(heard.contains("no route to host"), "{heard}");
    }
}

/// The take-over's rule B as re-ruled, condition 2 (CTO 2026-12-24), in the
/// owners' read: a session on the record refused for a right its login
/// lacks (SQLSTATE 42501, told by its type) names no owner, as a silent
/// record does, and is never worded as the control database's silence: the
/// words keep the server's code and name the right. Before, every session
/// not opened was worded as that silence.
#[test]
fn a_right_not_granted_at_the_owners_read_is_never_called_silence() {
    let h = two_databases();
    let store = PostgresStore::connect(&h.urls[0], 2).unwrap();
    let store = Arc::new(store.with_groups(Groups::new(0, 2).unwrap()));
    store.places_through_record(Arc::new(|| Err("not used".into())), Arc::new(|| None));
    store.names_through_record(Arc::new(|| {
        Err(meridian_changes::generation::Unread::NoRight(
            "the read of the record's generation: db error: ERROR: permission denied for \
             function ownership_generation_now [sqlstate 42501]"
                .to_string(),
        ))
    }));
    match PostgresStore::read_owners_from(&[store]) {
        Err(StoreError::Unavailable(words)) => assert!(
            words.contains("[sqlstate 42501]")
                && words.contains("permission denied for function ownership_generation_now")
                && !words.contains(CONTROL_SILENT),
            "{words}"
        ),
        other => panic!("refused naming the right: {other:?}"),
    }
}

/// A member more changes behind than one read of the feed gives follows it
/// to its end in one look. Before, it stood a thousand on until the next.
#[test]
fn a_feed_is_followed_to_its_end() {
    use meridian_changes::feed::{Follower, MOST};
    let h = two_databases();
    let mut client = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
    let behind = Follower::list(&mut client, "bor", None).unwrap();
    for n in 0..=MOST {
        let account = format!("ACC-BEHIND-{n}");
        meridian_changes::account::place(&mut client, &account, &partition_of(0, 0)).unwrap();
    }
    let end = Follower::list(&mut client, "bor", None).unwrap();
    let now = Follower::now(Some(behind), &mut client, "bor").unwrap();
    assert_eq!(now.watermark(), end.watermark());
}

/// The sweep that finishes the moves a stopped mover left lists the
/// record's items within the bound a list has: given up on, it holds
/// neither its task nor the moves, which wait for one another. Before, a
/// record that never answered held both as long as it did.
#[test]
fn a_sweep_of_the_moves_gives_up_on_a_record_that_never_answers() {
    let h = two_databases();
    let hangs = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = hangs.local_addr().unwrap().port();
    let never = format!("postgres://meridian@127.0.0.1:{port}/record?sslmode=disable");
    let member = asking(&h, || Err("not asked".into()));
    let mover = Mover::new(
        vec![member.database(0).clone(), member.database(1).clone()],
        Groups::new(0, 2).unwrap(),
        meridian_changes::moves::Settings::default(),
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(Arc::new(move || session(&never)), Arc::new(|| None));
    let (said, swept) = std::sync::mpsc::channel();
    std::thread::spawn(move || said.send(mover.finish_or_undo().len()));
    let swept = swept.recv_timeout(READ_WITHIN);
    assert_eq!(swept, Ok(0), "the sweep is held by the record");
    drop(hangs);
}
