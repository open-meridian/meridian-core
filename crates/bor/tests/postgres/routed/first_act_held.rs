//! An account's first act through its partition's move (M5 5.3): held as an
//! act of an account placed there is, let go and not switched, or switched
//! and not opened; past the hold, to be asked again.

use std::sync::mpsc;

use super::*;

/// What a first act and an act of a placed account were answered, asked of
/// one member while a move stood stopped.
type Answers = [Result<(), String>; 2];

/// A move of `partition` into group `to`, stopped at `point`, and the two
/// acts asked meanwhile of group `asked`'s member, by the token the record
/// holds then. Where `brief`, each caller waits a second and the move goes
/// on once both are answered; else it goes on with both still waiting.
fn asked_at_a_stop(
    h: &Arc<TwoDatabases>,
    stop: (&'static str, &str, u32),
    asked: (u32, [&str; 2]),
    brief: bool,
) -> Answers {
    acting_at_a_stop(h, stop, asked, brief, &|writer, account| {
        act_routed(writer, asked.0, (stop.1, account), token_of(h, stop.1))
    })
}

/// [`asked_at_a_stop`], each act made as `act` makes it.
fn acting_at_a_stop(
    h: &Arc<TwoDatabases>,
    (point, partition, to): (&'static str, &str, u32),
    (asked, accounts): (u32, [&str; 2]),
    brief: bool,
    act: &(dyn Fn(&Writer, &str) -> Result<(), String> + Sync),
) -> Answers {
    let (reached, stopped) = mpsc::channel();
    let (goes, go) = mpsc::channel::<()>();
    let go = std::sync::Mutex::new(go);
    points::arm(
        point,
        partition,
        Arc::new(move |_| {
            reached.send(()).unwrap();
            let _ = go.lock().unwrap().recv_timeout(Duration::from_secs(60));
            Ok(())
        }),
    );
    let member = if asked == 0 { &h.zero } else { &h.one };
    let writer = &writer_of(member, accounts[0]);
    let runtime = &tokio::runtime::Handle::current();
    let answers = std::thread::scope(|on| {
        let moving = on.spawn(|| moved_in::moved_counting_opens(h, partition, to));
        stopped.recv_timeout(Duration::from_secs(60)).unwrap();
        let waits = Duration::from_secs(if brief { 1 } else { 60 });
        let (said, hears) = mpsc::channel();
        for (n, account) in accounts.into_iter().enumerate() {
            let said = said.clone();
            on.spawn(move || {
                let _entered = runtime.enter();
                let until = Some(Instant::now() + waits);
                let answered =
                    meridian_bus::read_after::within_deadline(until, || act(writer, account));
                said.send((n, answered)).unwrap();
            });
        }
        if !brief {
            let early = hears.recv_timeout(Duration::from_millis(500));
            assert!(early.is_err(), "answered, not held: {early:?}");
            goes.send(()).unwrap();
        }
        let mut both: Vec<_> = hears.iter().take(2).collect();
        if brief {
            goes.send(()).unwrap();
        }
        let (ended, _) = moving.join().unwrap();
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        both.sort_by_key(|(n, _)| *n);
        [both.remove(0).1, both.remove(0).1]
    });
    points::disarm(point, partition);
    answers
}

/// How many entries database `d` holds of each of `accounts`.
fn entries_in(h: &TwoDatabases, d: usize, accounts: [&str; 2]) -> [i64; 2] {
    let mut client = postgres::Client::connect(&h.urls[d], postgres::NoTls).unwrap();
    let count = "SELECT count(*) FROM book_entry WHERE account_id = $1";
    accounts.map(|account| client.query_one(count, &[&account]).unwrap().get(0))
}

/// Group 1's partition, an account written once in it, and one never placed
/// that its key places there.
async fn of_group_one(h: &Arc<TwoDatabases>, tag: &str) -> (String, String, String) {
    let partition = partition_of(1, 0);
    let placed = accounts_in(tag, &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let first = never_placed(&format!("{tag}-NEW"), &partition);
    (partition, first, placed)
}

/// Switched and not opened by its new writer yet: both wait for its open,
/// and each is written there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_is_held_for_its_partitions_open_as_an_act_there_is() {
    let h = Arc::new(blocking(two_databases));
    let (partition, first, placed) = of_group_one(&h, "ACC-S9-OPEN").await;
    blocking(move || {
        let before = entries_in(&h, 1, [&first, &placed]);
        let answers = asked_at_a_stop(
            &h,
            ("book.switch.between", &partition, 0),
            (0, [&first, &placed]),
            false,
        );
        assert_eq!(answers, [Ok(()), Ok(())]);
        assert_eq!(rows_of(&h, &first), [Some(partition), None]);
        assert_eq!(entries_in(&h, 0, [&first, &placed]), [1, before[1] + 1]);
    });
}

/// Let go and not switched yet: its old writer holds both until the switch,
/// then names the owner to both, which writes each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_is_held_from_its_partitions_let_go_to_the_switch() {
    let h = Arc::new(blocking(two_databases));
    let (partition, first, placed) = of_group_one(&h, "ACC-S9-GO").await;
    blocking(move || {
        let before = entries_in(&h, 1, [&first, &placed]);
        let answers = asked_at_a_stop(
            &h,
            ("book.switch.committed", &partition, 0),
            (1, [&first, &placed]),
            false,
        );
        let owner = token_of(&h, &partition);
        for answered in answers {
            let said = facts_of(&answered.unwrap_err());
            assert_eq!(said.owner_segment, "g0");
            assert_eq!(said.owner_epoch, owner.epoch);
        }
        assert_eq!(rows_of(&h, &first), [None, None], "no row in the book");
        let writer = writer_of(&h.zero, &first);
        for account in [&first, &placed] {
            act_routed(&writer, 0, (&partition, account), owner).expect("written by its owner");
        }
        assert_eq!(rows_of(&h, &first), [Some(partition), None]);
        assert_eq!(entries_in(&h, 0, [&first, &placed]), [1, before[1] + 1]);
    });
}

/// The hold over first, at either stop: both are told to ask again in a
/// second, and the first act has made no row.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_whose_hold_ends_is_told_to_ask_again_as_an_act_there_is() {
    for (point, asked) in [("book.switch.between", 0), ("book.switch.committed", 1)] {
        let h = Arc::new(blocking(two_databases));
        let (partition, first, placed) = of_group_one(&h, "ACC-S9-OUT").await;
        blocking(move || {
            let stop = (point, partition.as_str(), 0);
            for answered in asked_at_a_stop(&h, stop, (asked, [&first, &placed]), true) {
                let refused = answered.expect_err("not open yet");
                hold_ended(&refused);
                assert!(refused.contains(&partition), "{refused}");
            }
            assert_eq!(rows_of(&h, &first), [None, None], "{point}: no row");
        });
    }
}

/// A member of the group its partition left, holding it unserved as its
/// move held it: "not the owner", with the owner, never the hold's words.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_at_a_member_still_holding_a_partition_that_left_names_its_owner() {
    let h = Arc::new(blocking(two_databases));
    let (partition, first, placed) = of_group_one(&h, "ACC-S9-LEFT").await;
    blocking(move || {
        let before = token_of(&h, &partition);
        let (ended, _) = moved_in::moved_counting_opens(&h, &partition, 0);
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        h.one.1.database(1).hold_moving(&partition);
        let writer = writer_of(&h.one, &first);
        for account in [&first, &placed] {
            let refused = act_routed(&writer, 1, (&partition, account), before).unwrap_err();
            let (said, owner) = (facts_of(&refused), token_of(&h, &partition));
            assert_eq!(
                (said.owner_segment.as_str(), said.owner_epoch),
                ("g0", owner.epoch)
            );
        }
        assert_eq!(rows_of(&h, &first), [None, None], "no row in the book");
    });
}

/// The mover stopped between the record's abort and the source's reopen (M2
/// 4.2, Abort): the row is open and this writer's, its head let go. The act
/// is held for the reopen, and written once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_is_held_while_its_partitions_undone_move_is_not_reopened() {
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let there = accounts_in(
        "ACC-S11-UNDONE",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await;
    // Its writer found the head open under the tokens it holds.
    write_once(&h.zero.0, &there[0], 1).await.unwrap();
    blocking(move || {
        let first = never_placed("ACC-S11-UNDONE-NEW", &partition);
        let mut source = postgres::Client::connect(&h.urls[0], postgres::NoTls).unwrap();
        let let_go = "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1";
        assert_eq!(source.execute(let_go, &[&partition]).unwrap(), 1);
        let (reached, stopped) = mpsc::channel();
        let (goes, go) = mpsc::channel::<()>();
        let go = std::sync::Mutex::new(go);
        let point = "book.reopen.asked";
        points::arm(
            point,
            &partition,
            Arc::new(move |_| {
                let _ = reached.send(());
                let _ = go.lock().unwrap().recv_timeout(Duration::from_secs(60));
                Ok(())
            }),
        );
        let writer = &writer_of(&h.zero, &first);
        let runtime = &tokio::runtime::Handle::current();
        let (h, partition, first) = (&h, &partition, &first);
        std::thread::scope(|on| {
            on.spawn(|| h.mover.finish_or_undo());
            stopped.recv_timeout(Duration::from_secs(60)).unwrap();
            let routed = token_of(h, partition);
            let (said, hears) = mpsc::channel();
            on.spawn(move || {
                let _entered = runtime.enter();
                let answered = act_routed(writer, 0, (partition, first), routed);
                said.send(answered).unwrap();
            });
            let early = hears.recv_timeout(Duration::from_millis(500));
            goes.send(()).unwrap();
            assert!(early.is_err(), "answered, not held: {early:?}");
            let answered = hears.recv_timeout(Duration::from_secs(60)).unwrap();
            assert_eq!(answered, Ok(()), "written once reopened");
        });
        points::disarm(point, partition);
        assert_eq!(rows_of(h, first), [Some(partition.clone()), None]);
        assert_eq!(entries_in(h, 0, [first, first]), [1, 1]);
    });
}

/// A partition of group 1's the record placed in database 0, moved home to
/// database 1, its member not told; an account never placed that its key
/// places there, and one written there. With the token its member held
/// before.
async fn moved_home(tag: &str) -> (Arc<TwoDatabases>, String, [String; 2], Token) {
    let partition = partition_of(1, 0);
    let h = Arc::new(blocking({
        let placed = [(partition.clone(), 0)];
        move || databases_placing(2, None, &placed)
    }));
    let placed = accounts_in(tag, &partition, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_once(&h.one.0, &placed, 1).await.unwrap();
    let before = blocking(|| token_of(&h, &partition));
    let ended = blocking(|| moved_in::swept(&h));
    assert!(matches!(&ended[..], [Ended::Moved(_)]), "{ended:?}");
    assert_eq!(h.one.1.of(&partition), 0, "its member is not told");
    let first = never_placed(&format!("{tag}-NEW"), &partition);
    (h, partition, [first, placed], before)
}

/// Moved home between two of its group's databases, this member not told:
/// the act learns it, and is written where the partition is. By the token
/// from before the move, on `any`, and as an act of the book's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_is_written_where_its_partition_moved_home_its_member_not_told() {
    let mut answers = Vec::new();
    for way in ["before", "any", "own"] {
        let (h, partition, [first, _], before) = moved_home("ACC-S11-HOME").await;
        answers.push(blocking(move || {
            let writer = writer_of(&h.one, &first);
            let act = || seats::act_once(&writer, &first).map_err(|failed| failed.on_the_bus());
            let answered = match way {
                "before" => act_routed(&writer, 1, (&partition, &first), before),
                "any" => asked::within_any(act),
                _ => asked::within_own(act),
            };
            let at_home = answered.is_ok().then_some(partition);
            assert_eq!(rows_of(&h, &first), [None, at_home], "{way}");
            answered.map(|()| entries_in(&h, 1, [&first, &first])[0])
        }));
    }
    assert_eq!(answers, [Ok(1), Ok(1), Ok(1)], "each written there once");
}

/// From here the record is silent to `member`'s read of its owners alone.
fn owners_unread(member: &Spread) {
    member.database(0).names_through_record(Arc::new(|| {
        Err(meridian_changes::generation::Unread::Failed(
            meridian_changes::seat::CONTROL_SILENT.into(),
        ))
    }));
}

/// The record silent as this member reads its owners again, for a partition
/// of its group's in a database it did not know: refused as each silence of
/// the record is, with a retry-after (M2 6.1), and no row made.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_whose_owners_are_not_read_is_told_when_to_ask_again() {
    let (h, partition, [first, _], _) = moved_home("ACC-S11-UNREAD").await;
    blocking(move || {
        owners_unread(&h.one.1);
        let writer = writer_of(&h.one, &first);
        let now = token_of(&h, &partition);
        let refused = act_routed(&writer, 1, (&partition, &first), now).unwrap_err();
        assert!(
            refused.contains("writer groups cannot be read"),
            "{refused}"
        );
        hold_ended(&refused);
        assert_eq!(rows_of(&h, &first), [None, None], "no row in the book");
    });
}

/// The same silence at an act of an account placed there, which the store
/// finds in another of its group's databases: told when to ask again, as the
/// first act is, and nothing written.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_act_whose_owners_are_not_read_again_is_told_when_to_ask_again() {
    let (h, partition, [_, placed], _) = moved_home("ACC-S11-PLACED").await;
    blocking(move || {
        owners_unread(&h.one.1);
        let entries = || [0, 1].map(|d| entries_in(&h, d, [&placed, &placed]));
        let before = entries();
        let now = token_of(&h, &partition);
        let asked = (partition.as_str(), placed.as_str());
        let refused = asked_of(&h.one.1, &routing::writer(1), asked, now).unwrap_err();
        assert!(
            refused.contains("writer groups cannot be read"),
            "{refused}"
        );
        hold_ended(&refused);
        assert_eq!(entries(), before, "nothing written");
    });
}

/// Both acts refused in `member`'s read of its owners, each in words alone:
/// no retry-after, no "ask again", and nothing written.
fn acts_stand(h: &TwoDatabases, partition: &str, [first, placed]: [&str; 2], why: &str) {
    let entries = || [0, 1].map(|d| entries_in(h, d, [placed, placed]));
    let (before, now) = (entries(), token_of(h, partition));
    let writer = writer_of(&h.one, first);
    let acts = [
        act_routed(&writer, 1, (partition, first), now).map(drop),
        asked_of(&h.one.1, &routing::writer(1), (partition, placed), now).map(drop),
    ];
    for refused in acts.map(Result::unwrap_err) {
        assert!(
            refused.contains("writer groups cannot be read") && refused.contains(why),
            "{refused}"
        );
        assert!(!refused.contains("ask again"), "{refused}");
        silence_told::stands(&refused);
    }
    assert_eq!(rows_of(h, first), [None, None], "no row in the book");
    assert_eq!(entries(), before, "nothing written");
}

/// The record answering that it has no such function, as this member reads
/// its owners again: asking again does not end that, so neither act is told
/// to. Before, each was, as of a silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_act_whose_owners_read_finds_its_function_gone_is_not_told_to_ask_again() {
    let (h, partition, [first, placed], _) = moved_home("ACC-S11-GONE").await;
    blocking(move || {
        // That read's alone: what the act asks besides is answered.
        h.one.1.database(0).names_through_record(Arc::new({
            let url = h.record.to_string();
            move || {
                let mut client = postgres::Client::connect(&url, postgres::NoTls)
                    .map_err(|failed| failed.to_string())?;
                client
                    .batch_execute("SET search_path = pg_temp")
                    .map_err(|failed| failed.to_string())?;
                Ok(client)
            }
        }));
        acts_stand(&h, &partition, [&first, &placed], "does not exist");
    });
}

/// This member's login refused its right as it reads its owners again:
/// neither act is told to ask again, which mends no grant, and each is told
/// the right in the server's words. Before, each was told when to (CTO
/// 1228e, 4).
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_act_whose_member_lacks_its_right_on_the_record_is_not_told_to_ask_again() {
    let (h, partition, [first, placed], _) = moved_home("ACC-S11-RIGHT").await;
    blocking(move || {
        let words = "permission denied for function ownership_items [sqlstate 42501]";
        h.one.1.database(0).names_through_record(Arc::new(move || {
            Err(meridian_changes::generation::Unread::NoRight(words.into()))
        }));
        acts_stand(&h, &partition, [&first, &placed], words);
    });
}

/// Acts of the book's own at a partition let go and not switched: held for
/// the switch. Switched to another group, the account is still not placed and
/// they are to be asked again, never "not the owner", which the book's own
/// jobs take for done by its owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_of_the_books_own_is_held_from_its_partitions_let_go() {
    let h = Arc::new(blocking(two_databases));
    let (partition, first, _) = of_group_one(&h, "ACC-S11-OWN").await;
    blocking(move || {
        let answers = acting_at_a_stop(
            &h,
            ("book.switch.committed", &partition, 0),
            (1, [&first, &first]),
            false,
            &|writer, account| {
                let act = || seats::act_once(writer, account).map_err(|failed| failed.to_string());
                asked::within_own(act)
            },
        );
        for answered in answers {
            let said = answered.unwrap_err();
            assert!(said.contains("cannot be placed now"), "{said}");
            assert!(!said.contains("does not own it"), "{said}");
        }
        assert_eq!(rows_of(&h, &first), [None, None], "no row in the book");
    });
}

/// Placed and moved by another act while this one's placement is in the
/// conductor's hands: the act finds the account where it is by now, and is
/// written there, or names its owner. Before, it waited out its hold for an
/// open already made.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_act_whose_account_was_placed_and_moved_meanwhile_finds_it() {
    for (group, to) in [(1, partition_of(1, 0)), (0, partition_of(0, 1))] {
        let h = Arc::new(blocking(two_databases));
        let partition = partition_of(0, 0);
        assert_ne!(partition, to);
        let account = never_placed("ACC-S11-MEANWHILE", &partition);
        let writer = writer_of(&h.zero, &account);
        let runtime = tokio::runtime::Handle::current();
        let held = meridian_domain::v1::Accounts {
            accounts: vec![meridian_domain::v1::AccountRecord {
                account_id: account.clone(),
                ..Default::default()
            }],
        };
        let (moving, moved, there) = (Arc::downgrade(&h), account.clone(), to.clone());
        let asked_once = std::sync::atomic::AtomicBool::new(false);
        h.zero
            .0
            .serve(meridian_bor::store::READ_ACCOUNTS, move |_| {
                if !asked_once.swap(true, Ordering::SeqCst) {
                    let h = moving.upgrade().expect("held by the test");
                    let (_, spread) = &h.zero;
                    Store::place_first(spread.as_ref(), &moved, &moved).unwrap();
                    seats::act_once(spread.as_ref(), &moved).unwrap();
                    let by_request = super::super::super::placing::moved_by_request;
                    runtime.block_on(by_request(&h, 0, &moved, &there))?;
                }
                Ok(("meridian.v1.Accounts".into(), held.encode_to_vec()))
            });
        blocking(move || {
            let routed = token_of(&h, &partition);
            let asked = Instant::now();
            let until = Some(asked + Duration::from_secs(20));
            let answered = meridian_bus::read_after::within_deadline(until, || {
                act_routed(&writer, 0, (&partition, &account), routed)
            });
            match group {
                0 => assert_eq!(answered, Ok(())),
                _ => {
                    let said = facts_of(&answered.unwrap_err());
                    assert_eq!((said.owner_segment.as_str(), said.item), ("g1", to.clone()));
                }
            }
            let mut rows = [None, None];
            rows[group] = Some(to);
            assert_eq!(rows_of(&h, &account), rows);
        });
    }
}
