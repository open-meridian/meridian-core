//! Review-b1-pr2's local fixes, round 1, in the configuration store and the
//! record: a new timeline unsettled until the seat is taken again (A-F4,
//! B-1), no self-mint for a seated writer and an equal token raised only by
//! its own takeover (A-F2, B-3), the seed's ceiling (A-F8) and a pointer
//! decided across databases (B-2).

use super::ownership::{client, head_epochs, seat_now, seed};
use super::*;

/// M2 4.6 (review-b1-pr2 A-F4, B-1), for the captured stores: while one
/// connection's look re-takes the seat through the record, a write on
/// another connection waits on that look and commits only after it, under
/// the re-take's epoch; never at the old one before it. Before, only the
/// first connection after the sighting looked.
#[test]
fn a_write_while_the_seat_is_re_taken_waits_and_commits_under_the_re_take() {
    use meridian_changes::seat::retake_through;
    use meridian_changes::timeline::Timeline;
    use meridian_changes::token::Token;
    let (url, store) = store_at("own_window");
    store.adopt().unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    client(&url)
        .execute(
            "UPDATE config_change_head SET database_identity = 'another/00000001'
              WHERE partition = 'control'",
            &[],
        )
        .unwrap();
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, released) = (
        std::sync::Mutex::new(entered),
        std::sync::Mutex::new(released),
    );
    retake_through(
        "conductor",
        std::sync::Arc::new(move |_: &meridian_changes::TookOver| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(Token {
                generation: 1,
                epoch: 88,
            })
        }),
    );
    store.timeline_watch().opened("another/00000002");
    std::thread::scope(|scope| {
        let first = scope.spawn(|| store.head_epoch().unwrap());
        in_retake.recv().unwrap();
        let second = scope.spawn(|| {
            store
                .put_account(&AccountRecord {
                    account_id: "ACC-WINDOW".into(),
                    name: "ACC-WINDOW".into(),
                    state: AccountState::Open as i32,
                    created_at_ns: 7,
                    ..AccountRecord::default()
                })
                .unwrap()
        });
        std::thread::sleep(std::time::Duration::from_millis(1500));
        let committed = second.is_finished();
        release.send(()).unwrap();
        assert!(
            !committed,
            "a write committed on the new timeline while the re-take was in flight"
        );
        assert_eq!(first.join().unwrap(), 88);
        second.join().unwrap();
    });
    let epoch: i64 = client(&url)
        .query_one(
            "SELECT epoch FROM config_change WHERE partition <> 'control'
              ORDER BY sequence DESC, ordinal DESC LIMIT 1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(epoch, 88, "the write committed under the re-take's epoch");
}

/// M2 3.2, 2.3 (review-b1-pr2 A-F2, B-3): a writer whose seat is held
/// through the record mints no epoch: a raise with no token -- what a look
/// reaches where its two decisions disagree -- is refused by name, nothing
/// raised. Before, it raised the heads one past the greatest.
#[test]
fn a_seated_writers_raise_with_no_token_mints_nothing() {
    let (url, store) = store_at("own_no_mint");
    let epoch = store.adopt().unwrap();
    meridian_changes::seat::retake_through(
        "conductor",
        std::sync::Arc::new(|_: &meridian_changes::TookOver| Err("not in this test".to_string())),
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
    assert_eq!(
        head_epochs(&url),
        vec![epoch as i64, epoch as i64],
        "nothing raised"
    );
}

/// M2 3.3, 6.4 (review-b1-pr2 A-F1's last point, B-3): a token equal to
/// what the heads hold is "raised already" only where this writer's own
/// takeover row at that epoch is there; another writer's token at the same
/// epoch -- the record minted it twice -- is refused as fenced, nothing
/// written. Before, it returned at once, wrote no takeover row and fenced
/// nothing: two writers under one token.
#[test]
fn an_equal_token_from_another_writer_is_refused_as_fenced() {
    use meridian_changes::token::Token;
    let (url, store) = store_at("own_equal");
    store.adopt().unwrap();
    let by = |member: &str| meridian_changes::TookOver {
        member: member.to_string(),
        token: Some(Token {
            generation: 1,
            epoch: 41,
        }),
        ..meridian_changes::TookOver::unnamed("a test")
    };
    assert_eq!(store.take_over(&by("writer-a")).unwrap(), 41);
    assert_eq!(
        store.take_over(&by("writer-a")).unwrap(),
        41,
        "its own, again: raised already"
    );
    let refused = store
        .take_over(&by("writer-b"))
        .expect_err("another writer's token at the epoch held");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    let rows: i64 = client(&url)
        .query_one(
            "SELECT count(*) FROM config_writer_took_over WHERE epoch = 41",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(rows, 1, "one takeover at 41, writer-a's");
}

/// M2 3.1 (review-b1-pr2 A-F8): a seed whose epoch would put the record's
/// sequence at or past the ceiling (2^63 - 1) is refused with a named
/// reason, the sequence and the seat untouched; one below it is seeded.
/// Before, the seed moved the sequence to the ceiling, and every take in
/// the deployment failed after.
#[test]
fn a_seed_at_the_ceiling_is_refused_by_name() {
    let (url, _store) = store_at("own_ceiling");
    let mut client = client(&url);
    let refused = seed(&mut client, "bor", 1, 0, i64::MAX).expect_err("a seed at the ceiling");
    assert!(
        refused.starts_with(meridian_changes::seat::SEED_REFUSED) && refused.contains("ceiling"),
        "{refused}"
    );
    let next: i64 = client
        .query_one("SELECT last_value FROM ownership_epoch", &[])
        .unwrap()
        .get(0);
    assert!(next < 1_000, "the sequence untouched: {next}");
    assert_eq!(seat_now(&mut client, "bor", 0).1, 0, "the seat untouched");
    assert_eq!(seed(&mut client, "bor", 1, 0, 41), Ok(41));
}

/// M2 2.5 (review-b1-pr2 B-2): a group holding only a move's pointer in one
/// database is not refused there -- its open head can be in another of the
/// store's databases, whose migrate container runs later -- and "a pointer
/// head with no open head anywhere" is decided once every database has
/// seeded, by the store's last container (`ownership_seed_closed`). Before,
/// database 0's container refused group 1 at once, and the next upgrade
/// after a lake move across databases failed in its migrate Job.
#[test]
fn a_pointer_only_here_is_decided_across_databases_once_every_one_has_seeded() {
    let (url, _store) = store_at("own_pointer_here");
    let mut client = client(&url);
    // Database 0's container: group 0's open head, group 1's pointer.
    assert_eq!(seed(&mut client, "lake", 2, 0, 7), Ok(7));
    assert_eq!(
        seed(
            &mut client,
            "lake",
            2,
            1,
            meridian_changes::moves::POINTER_EPOCH
        ),
        Ok(0),
        "a pointer here and no open head here is not refused here"
    );
    let closed = |client: &mut postgres::Client| {
        client
            .query_one("SELECT ownership_seed_closed($1)", &[&"lake"])
            .map(|_| ())
            .map_err(|failed| failed.as_db_error().map(|db| db.message().to_string()))
    };
    let refused = closed(&mut client).expect_err("no database seeded group 1");
    assert!(
        refused.as_deref().is_some_and(|said| said
            .starts_with(meridian_changes::seat::SEED_REFUSED)
            && said.contains("no open head anywhere")),
        "{refused:?}"
    );
    // Database 1's container: group 1's open head, after the move.
    assert_eq!(seed(&mut client, "lake", 2, 1, 41), Ok(41));
    assert_eq!(
        closed(&mut client),
        Ok(()),
        "every pointer has an open head"
    );
    // A second upgrade: the pointer reported again lowers nothing.
    assert_eq!(
        seed(
            &mut client,
            "lake",
            2,
            1,
            meridian_changes::moves::POINTER_EPOCH
        ),
        Ok(41)
    );
    assert_eq!(seat_now(&mut client, "lake", 1).1, 41);
}
