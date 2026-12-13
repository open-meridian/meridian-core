//! B1 PR 2, part 4b-iii: the book takes its seat through the ownership
//! record (M2 2.3, 3.3, 4.1, 4.6): its takeover raises to the record's
//! token and mints none, its commits compare lower / equal / higher under
//! the head's lock, and a new timeline re-takes the seat.

use super::*;
use meridian_changes::timeline::Timeline;
use meridian_changes::token::Token;

fn token(epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(Token {
            generation: 1,
            epoch,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    }
}

/// M2 4.1 step 2, 3.2: a takeover raises every head of its group to the
/// record's token and mints none; a token below what the heads hold is
/// refused, nothing written (3.3, lower). Its migrate seeds the seat from
/// the greatest it holds (2.5).
#[test]
fn a_takeover_raises_the_books_heads_to_the_records_token_and_mints_none() {
    let (url, store) = isolated();
    assert_eq!(store.adopt().unwrap(), 1);
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.epoch(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let below: i64 = admin
        .query_one(
            "SELECT count(*) FROM book_partition_head WHERE epoch <> 41",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(below, 0, "every head raised to the token");
    let standby = PostgresStore::connect(&url, 1).unwrap();
    let refused = standby
        .take_over(&token(7))
        .expect_err("a token below the heads'");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(store.head_epoch().unwrap(), 41, "nothing written");
    assert_eq!(store.seed_epochs(1).unwrap(), vec![(0, 41)]);
}

/// M2 3.3: a commit under the head's lock -- lower refused, equal passes,
/// higher raises the head to the writer's token and passes (a head the
/// takeover did not reach). Before, only the exact epoch passed.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_raises_a_head_below_its_writers_token_and_passes() {
    let (url, writer) = blocking(isolated);
    let (bus, writer) = wired_with(writer);
    assert_eq!(blocking(|| writer.take_over(&token(41))).unwrap(), 41);
    blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .execute(
                "UPDATE book_partition_head SET epoch = 30 WHERE partition <> 'control'",
                &[],
            )
            .unwrap();
    });
    open(&bus, &unique("ACC"), &unique("INS")).await;
    let held: Vec<i64> = blocking(|| {
        let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
        admin
            .query(
                "SELECT DISTINCT epoch FROM book_partition_head WHERE sequence > 0",
                &[],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    });
    assert_eq!(held, vec![41], "the head written was raised to the token");
}

/// M2 4.6: a new timeline re-takes the seat through the record before the
/// heads are raised -- to the re-take's token, none minted -- and a re-take
/// refused raises nothing and commits nothing there.
#[test]
fn a_new_timeline_re_takes_the_books_seat_before_the_raise() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("bor-seat-test-retake");
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    meridian_changes::seat::retake_through(
        "bor-seat-test-retake",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("seat take refused: another took it".to_string())
        }),
    );
    assert!(
        matches!(store.follow_timeline().unwrap(), Timeline::NotRetaken(_)),
        "a re-take refused"
    );
    let held: i64 = admin
        .query_one(
            "SELECT epoch FROM book_partition_head WHERE partition = 'control'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(held, 41, "nothing raised");
    let refused = store
        .head_epoch()
        .expect_err("nothing read there not retaken");
    assert!(refused.to_string().contains("not taken again"), "{refused}");
    meridian_changes::seat::retake_through(
        "bor-seat-test-retake",
        Arc::new(|by: &meridian_changes::TookOver, _: u64| {
            assert_eq!(by.why, meridian_changes::timeline::DATABASE_TIMELINE);
            Ok(Token {
                generation: 1,
                epoch: 50,
            })
        }),
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(50));
    assert_eq!(store.epoch(), 50);
    assert_eq!(store.head_epoch().unwrap(), 50);
}

/// M2 4.6 (review-b1-pr2 A-F4, B-1): while one connection's look re-takes
/// the seat through the record, every other connection taken on the new
/// timeline waits on that look, and is handed out only once it settled:
/// never at the old epoch before the re-take. Before, only the first
/// connection after the sighting looked, and a second one went on at once.
#[test]
fn a_connection_taken_while_another_re_takes_the_seat_waits_for_the_re_take() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 4)
        .unwrap()
        .retaking_as("bor-seat-test-window");
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = std::sync::Mutex::new(released);
    let entered = std::sync::Mutex::new(entered);
    meridian_changes::seat::retake_through(
        "bor-seat-test-window",
        Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(Token {
                generation: 1,
                epoch: 50,
            })
        }),
    );
    store.timeline_watch().opened("another/00000002");
    std::thread::scope(|scope| {
        let first = scope.spawn(|| store.head_epoch().unwrap());
        in_retake.recv().unwrap();
        let second = scope.spawn(|| store.head_epoch().unwrap());
        std::thread::sleep(std::time::Duration::from_millis(1500));
        let handed_out = second.is_finished();
        release.send(()).unwrap();
        assert!(
            !handed_out,
            "a connection was handed out on the new timeline while the re-take was in flight"
        );
        assert_eq!(first.join().unwrap(), 50);
        assert_eq!(
            second.join().unwrap(),
            50,
            "the second read after the re-take"
        );
    });
}

/// M2 3.2 (review-b1-pr2 A-F2, B-3): a seated writer's raise with no token
/// is refused by name and mints nothing in the book; and a token equal to
/// the heads' is "raised already" only where this writer's own takeover row
/// is there, else refused as fenced.
#[test]
fn a_seated_book_writer_mints_nothing_and_an_equal_token_of_another_is_fenced() {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as("bor-seat-test-mint");
    meridian_changes::seat::retake_through(
        "bor-seat-test-mint",
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("not in this test".to_string())),
    );
    let refused = store
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .expect_err("a seated writer's raise with no token");
    assert!(
        refused
            .to_string()
            .contains(meridian_changes::seat::MINTS_NONE),
        "{refused}"
    );
    let by = |member: &str| meridian_changes::TookOver {
        member: member.to_string(),
        ..token(41)
    };
    assert_eq!(store.take_over(&by("writer-a")).unwrap(), 41);
    assert_eq!(
        store.take_over(&by("writer-a")).unwrap(),
        41,
        "its own again"
    );
    let refused = store
        .take_over(&by("writer-b"))
        .expect_err("another writer's token at the epoch held");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
}
