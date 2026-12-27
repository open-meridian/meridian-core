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
    (point, partition, to): (&'static str, &str, u32),
    (asked, accounts): (u32, [&str; 2]),
    brief: bool,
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
        let routed = token_of(h, partition);
        let waits = Duration::from_secs(if brief { 1 } else { 60 });
        let (said, hears) = mpsc::channel();
        for (n, account) in accounts.into_iter().enumerate() {
            let said = said.clone();
            on.spawn(move || {
                let _entered = runtime.enter();
                let until = Some(Instant::now() + waits);
                let answered = meridian_bus::read_after::within_deadline(until, || {
                    act_routed(writer, asked, (partition, account), routed)
                });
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
