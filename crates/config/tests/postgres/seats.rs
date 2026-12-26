//! Review-b1-pr2's local fixes, round 1, in the configuration store and the
//! record: a new timeline unsettled until the seat is taken again (A-F4,
//! B-1), no self-mint for a seated writer and an equal token raised only by
//! its own takeover (A-F2, B-3), the seed's ceiling (A-F8) and a pointer
//! decided across databases (B-2). Round 2: the generation on every head,
//! compared before the epoch (A-F1; the CTO's check of 2026-12-13).
//! Debug-245-r3 cause 2b: the seed writes the sequence each run, and waits
//! for a take (the last two tests).

use super::ownership::{client, head_epochs, raise, seat_now, seed, take, ExecuteOnly};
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
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    store.known_by("another/00000001");
    let (entered, in_retake) = std::sync::mpsc::channel::<()>();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (entered, released) = (
        std::sync::Mutex::new(entered),
        std::sync::Mutex::new(released),
    );
    retake_through(
        "conductor",
        std::sync::Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
            entered.lock().unwrap().send(()).unwrap();
            released.lock().unwrap().recv().unwrap();
            Ok(Token {
                generation: 1,
                epoch: 88,
            }
            .into())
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
        std::sync::Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            Err("not in this test".to_string())
        }),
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
    // Another process's store holds nothing of it: the database compares.
    let other = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(other.take_over(&by("writer-a")).unwrap(), 41);
    let refused = PostgresStore::connect(&url, 1)
        .unwrap()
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
/// seeded, by the store's last container (`ownership_check_seed`). Before,
/// database 0's container refused group 1 at once, and the next upgrade
/// after a lake move across databases failed in its migrate Job.
#[test]
fn a_pointer_only_here_is_decided_across_databases_once_every_one_has_seeded() {
    let (url, _store) = store_at("own_pointer_here");
    let mut client = client(&url);
    // Database 0's container: group 0's open head, group 1's pointer.
    assert_eq!(seed(&mut client, "lake", 2, 0, 7), Ok(7));
    assert_eq!(
        // -1: the seed's word for a head a move let go.
        seed(&mut client, "lake", 2, 1, -1),
        Ok(0),
        "a pointer here and no open head here is not refused here"
    );
    let closed = |client: &mut postgres::Client| {
        client
            .query_one("SELECT ownership_check_seed($1)", &[&"lake"])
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
        // -1: the seed's word for a head a move let go.
        seed(&mut client, "lake", 2, 1, -1),
        Ok(41)
    );
    assert_eq!(seat_now(&mut client, "lake", 1).1, 41);
}

fn account(id: &str) -> AccountRecord {
    AccountRecord {
        account_id: id.into(),
        name: id.into(),
        state: AccountState::Open as i32,
        created_at_ns: 7,
        ..AccountRecord::default()
    }
}

/// A takeover handed the record's answer `(generation, epoch)` for `member`.
pub(super) fn handed(member: &str, token: (i32, i64)) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        member: member.to_string(),
        token: Some(meridian_changes::token::Token {
            generation: token.0 as u32,
            epoch: token.1 as u64,
        }),
        ..meridian_changes::TookOver::unnamed("the writer's lease lapsed")
    }
}

/// M2 3.1, 4.7 step 4, 6.4 (review-b1-pr2 A-F1; the CTO's check of
/// 2026-12-13): the control database loses a take's tail, so the record
/// mints the same epoch again; the first member on the new timeline raises
/// the generation, and the next take answers (g + 1, E). The store compares
/// generation before epoch: the new holder's takeover raises the heads past
/// (g, E) and records its own takeover, and a commit under the old holder's
/// (g, E) is refused. Before, the heads held an epoch alone: (g + 1, E) was
/// "equal", the new holder's takeover was refused, and the old holder
/// committed on under E.
#[test]
fn a_token_minted_again_at_the_next_generation_fences_the_older_holder() {
    let (url, older) = store_at("own_minted_twice");
    let newer = PostgresStore::connect(&url, 1).unwrap();
    let mut record = client(&url);
    seed(&mut record, "conductor", 1, 0, 1).unwrap();
    let read = seat_now(&mut record, "conductor", 0);
    let taken = take(
        &mut record,
        "conductor",
        0,
        1,
        (read.0.as_deref(), read.1),
        "writer-a",
    )
    .expect("the first take");
    older.take_over(&handed("writer-a", taken)).unwrap();
    older.put_account(&account("ACC-A")).unwrap();
    // The control database fails over and loses the take's tail: the seat
    // and the sequence as they were before it.
    record
        .batch_execute(&format!(
            "UPDATE ownership_seat SET holder = 'writer-z', epoch = {before}
              WHERE store = 'conductor';
             SELECT setval('ownership_epoch', {before}, true);",
            before = taken.1 - 1
        ))
        .unwrap();
    raise(
        &mut record,
        meridian_changes::generation::CONTROL_TIMELINE,
        None,
        i64::from(taken.0) + 1,
    )
    .expect("the first member on the new timeline raises the generation");
    let read = seat_now(&mut record, "conductor", 0);
    let again = take(
        &mut record,
        "conductor",
        0,
        1,
        (read.0.as_deref(), read.1),
        "writer-b",
    )
    .expect("the take on the new generation");
    assert_eq!(
        again,
        (taken.0 + 1, taken.1),
        "the same epoch, minted again"
    );
    assert_eq!(
        newer.take_over(&handed("writer-b", again)).unwrap(),
        taken.1 as u64,
        "the next generation's takeover raises the heads past the older token"
    );
    let rows: i64 = client(&url)
        .query_one(
            "SELECT count(*) FROM config_writer_took_over WHERE epoch = $1",
            &[&taken.1],
        )
        .unwrap()
        .get(0);
    assert_eq!(rows, 2, "each holder's takeover recorded");
    let refused = older
        .put_account(&account("ACC-B"))
        .expect_err("a commit under the older generation's token");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
}

/// M2 2.5 (the CTO's check of 2026-12-13): the heads' generation arrives
/// with the upgrade at 0, absent, and the migrate's seed stamps the
/// record's on them, epochs unchanged. Straight after, a token of the
/// record's generation and a lower epoch -- a writer the stop missed -- is
/// refused, at a takeover and at a commit. Unstamped, (g, 5) beat (0, 40)
/// on the first part and raised the heads.
#[test]
fn a_stale_lower_epoch_is_refused_straight_after_the_upgrades_seed() {
    let (url, standby) = store_at("own_seed_stamp");
    let writer = PostgresStore::connect(&url, 1).unwrap();
    // A store the release before ran: its heads at 40, no generation.
    client(&url)
        .batch_execute("UPDATE config_change_head SET epoch = 40, generation = 0")
        .unwrap();
    // The upgrade's migrate: the seat seeded from the heads, then the heads
    // stamped with the record's generation.
    let mut record = client(&url);
    seed(&mut record, "conductor", 1, 0, 40).unwrap();
    let generation = seat_now(&mut record, "conductor", 0).2;
    meridian_config::postgres::CHANGES
        .stamp_generation(&mut client(&url), generation as u32)
        .unwrap();
    let heads: Vec<(i32, i64)> = client(&url)
        .query(
            "SELECT generation, epoch FROM config_change_head ORDER BY partition",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let refused = standby
        .take_over(&handed("writer-stale", (generation, 5)))
        .expect_err("a lower epoch at the record's generation");
    assert!(
        refused.to_string().contains(meridian_changes::FENCED),
        "{refused}"
    );
    assert_eq!(heads, vec![(generation, 40), (generation, 40)]);
    // A commit under it, as the capture trigger sees one: refused too.
    let committed = client(&url).batch_execute(&format!(
        "BEGIN;
         SELECT set_config('meridian.config_epoch', '5', true),
                set_config('meridian.config_generation', '{generation}', true);
         INSERT INTO config_account_group (account_group_id, name, account_ids)
              VALUES ('AG-STALE', 'AG-STALE', '{{}}');
         COMMIT;"
    ));
    let refused = committed.expect_err("a commit under the lower epoch");
    assert_eq!(
        refused.code().map(|code| code.code()),
        Some(meridian_changes::captured::FENCED_STATE),
        "{refused}"
    );
    assert_eq!(head_epochs(&url), vec![40, 40], "nothing raised");
    drop(writer);
}

/// M2 3.2, 4.6, 4.7 "fails closed", 6.4 (review-b1-pr2 A-F6, B-5): a raise
/// of the generation clears every holder, so a writer that then finds its
/// store's database on a new timeline re-takes a seat nobody holds. It takes
/// it afresh, under the new generation and a fresh epoch, as a takeover's
/// compare-and-set does from no holder; the Lease says it should try. A
/// seat another member holds is still refused. Before, the re-take was
/// refused wherever the holder was not this member, a cleared seat too, and
/// the store committed nothing until its process started again.
#[test]
fn a_re_take_of_a_seat_the_generations_raise_emptied_takes_it_afresh() {
    let (url, _store) = store_at("own_retake_emptied");
    let mut record = client(&url);
    seed(&mut record, "conductor", 1, 0, 1).unwrap();
    let seat = meridian_changes::seat::Seat {
        store: "conductor".to_string(),
        writer_group: 0,
        writer_groups: 1,
    };
    let at = url.to_string();
    let open = move || Ok(client(&at));
    let taken = meridian_changes::seat::take(&open, &seat, "writer-a", "the writer's lease lapsed")
        .expect("the first take");
    raise(
        &mut record,
        meridian_changes::generation::CONTROL_TIMELINE,
        None,
        i64::from(taken.generation) + 1,
    )
    .expect("the generation is raised, and every holder cleared");
    assert_eq!(seat_now(&mut record, "conductor", 0).0, None, "cleared");
    let again = meridian_changes::seat::take_again(
        &open,
        &seat,
        "writer-a",
        meridian_changes::timeline::DATABASE_TIMELINE,
        taken.epoch,
    )
    .expect("a seat nobody holds is taken afresh")
    .token;
    assert_eq!(again.generation, taken.generation + 1);
    assert!(again.epoch > taken.epoch, "{again:?} after {taken:?}");
    assert_eq!(
        seat_now(&mut record, "conductor", 0).0.as_deref(),
        Some("writer-a")
    );
    // Another member's seat is not this one's to take again.
    meridian_changes::seat::take(&open, &seat, "writer-b", "the writer's lease lapsed")
        .expect("another member takes it over");
    let refused = meridian_changes::seat::take_again(
        &open,
        &seat,
        "writer-a",
        meridian_changes::timeline::DATABASE_TIMELINE,
        again.epoch,
    )
    .expect_err("another member's seat");
    assert!(refused.refused(), "{refused:?}");
    assert!(refused.to_string().contains("another took it"), "{refused}");
}

/// A member deposed before the generation's raise does not retake the seat
/// the raise cleared (review-b1-pr2-r2 R5; M2 3.2, 4.6 "the owner re-takes
/// its items"): the raise keeps the seat's epoch, its last holder's, and a
/// re-take from no holder is taken only at that epoch.
#[test]
fn a_member_deposed_before_the_raise_does_not_retake_the_cleared_seat() {
    let (url, _store) = store_at("own_retake_deposed");
    let mut record = client(&url);
    seed(&mut record, "conductor", 1, 0, 1).unwrap();
    let seat = meridian_changes::seat::Seat {
        store: "conductor".to_string(),
        writer_group: 0,
        writer_groups: 1,
    };
    let at = url.to_string();
    let open = move || Ok(client(&at));
    let lapsed = "the writer's lease lapsed";
    let a = meridian_changes::seat::take(&open, &seat, "writer-a", lapsed).expect("a takes");
    let b = meridian_changes::seat::take(&open, &seat, "writer-b", lapsed).expect("b takes over");
    raise(
        &mut record,
        meridian_changes::generation::CONTROL_TIMELINE,
        None,
        i64::from(b.generation) + 1,
    )
    .expect("the generation is raised, and every holder cleared");
    let refused = meridian_changes::seat::take_again(
        &open,
        &seat,
        "writer-a",
        meridian_changes::timeline::DATABASE_TIMELINE,
        a.epoch,
    )
    .expect_err("deposed before the raise: not the seat's last holder");
    assert!(refused.refused(), "{refused:?}");
    assert!(
        refused
            .to_string()
            .starts_with(meridian_changes::seat::REFUSED),
        "{refused}"
    );
    assert_eq!(
        seat_now(&mut record, "conductor", 0).0,
        None,
        "nothing taken"
    );
    let again = meridian_changes::seat::take_again(
        &open,
        &seat,
        "writer-b",
        meridian_changes::timeline::DATABASE_TIMELINE,
        b.epoch,
    )
    .expect("its last holder re-takes it")
    .token;
    assert_eq!(again.generation, b.generation + 1);
}

/// review-b1-pr2-r2-b L1: a login with no EXECUTE on the take took nothing
/// and wrote nothing, and that is no refusal of the seat -- the record said
/// nothing of it. Typed so, naming the right it lacks: no member gives its
/// lease back for it.
#[test]
fn a_login_without_execute_on_the_take_is_not_a_seat_refusal() {
    use meridian_changes::seat::{NotTaken, Seat};
    let (url, _store) = store_at("own_no_execute_take");
    let schema = url.name().to_string();
    let mut record = client(&url);
    seed(&mut record, "conductor", 1, 0, 1).unwrap();
    let login = ExecuteOnly::on(&url, &schema);
    record
        .batch_execute(&format!(
            "REVOKE EXECUTE ON FUNCTION ownership_take_seat(text, integer, integer, text, bigint,
                 text, text) FROM {}",
            login.name
        ))
        .unwrap();
    let seat = Seat {
        store: "conductor".to_string(),
        writer_group: 0,
        writer_groups: 1,
    };
    let open = || Ok(login.client());
    match meridian_changes::seat::take(&open, &seat, "writer-a", "the writer's lease lapsed") {
        Err(NotTaken::NoRight(words)) => assert!(
            words.contains("EXECUTE"),
            "the right the login lacks: {words}"
        ),
        other => panic!("not made for a right, and no refusal of the seat: {other:?}"),
    }
    assert_eq!(
        seat_now(&mut record, "conductor", 0).0,
        None,
        "nothing taken"
    );
}

/// The sequence's own row: its value, and how many more it mints before it
/// next writes itself to the WAL (0 right after a `setval`).
fn sequence_row(client: &mut postgres::Client) -> (i64, i64) {
    let row = client
        .query_one("SELECT last_value, log_cnt FROM ownership_epoch", &[])
        .unwrap();
    (row.get(0), row.get(1))
}

/// M2 2.5, "must not mint below a head", across a switch of the record's
/// database (PR CI 49152927795, debug-245-r3 cause 2b): a seed below the
/// sequence's value sets that value again, so it is in the WAL and a
/// standby promoted after it holds it. One database cannot hold a standby's
/// lower value; what it shows is the write: the sequence set (nothing left
/// to mint before its next WAL record), at the greater of the two, never
/// back.
#[test]
fn a_seed_below_the_sequence_still_writes_the_sequences_value() {
    let (url, _store) = store_at("own_seed_written");
    let mut client = client(&url);
    assert_eq!(seed(&mut client, "bor", 1, 0, 7), Ok(7));
    let (_, taken) = take(&mut client, "bor", 0, 1, (None, 7), "bor-a_1").unwrap();
    let (value, left) = sequence_row(&mut client);
    assert_eq!(value, taken);
    assert!(
        left > 0,
        "a mint leaves the sequence ahead in the WAL only: {left} more before its next record"
    );

    assert_eq!(seed(&mut client, "conductor", 1, 0, 5), Ok(5));
    assert_eq!(
        sequence_row(&mut client),
        (taken, 0),
        "a seed below the sequence sets it again where it is: written, never back"
    );
    let (_, after) = take(&mut client, "conductor", 0, 1, (None, 5), "conductor-a_1").unwrap();
    assert_eq!(after, taken + 1, "and the next mint is the next number");

    assert_eq!(
        seed(&mut client, "bor", 1, 0, after),
        Ok(taken),
        "bor's seat names a holder: it keeps its epoch (DL 2026-12-22)"
    );
    assert_eq!(
        sequence_row(&mut client),
        (after, 0),
        "a seed at the sequence's value sets it again too"
    );
}

/// M2 2.3, 3.2 (DL 2026-12-22, the seat seed and a held seat): a taker
/// that read a dead holder's seat wins its compare-and-set though a
/// migrate's seed ran between its read and its take, with an epoch above
/// the seat's: the seed left the held seat as the taker read it. The take
/// mints above the epoch the seed was given. Before, the seed raised the
/// seat's epoch under its holder and the take was refused: "another took
/// it".
#[test]
fn a_taker_that_read_a_dead_holders_seat_wins_across_a_seed_given_a_greater_epoch() {
    let (url, _store) = store_at("own_seed_taker");
    let mut client = client(&url);
    assert_eq!(seed(&mut client, "lake", 2, 1, 3), Ok(3));
    let (_, dead) = take(&mut client, "lake", 1, 2, (None, 3), "lake-a_1").unwrap();
    let read = seat_now(&mut client, "lake", 1);
    assert_eq!((read.0.as_deref(), read.1), (Some("lake-a_1"), dead));
    let given = dead + 40;
    seed(&mut client, "lake", 2, 1, given).expect("the seed runs");
    let (_, taken) = take(
        &mut client,
        "lake",
        1,
        2,
        (read.0.as_deref(), read.1),
        "lake-b_2",
    )
    .expect("the taker's compare-and-set against the seat it read");
    assert!(
        taken > given,
        "minted above the epoch the seed was given: {taken}"
    );
    let now = seat_now(&mut client, "lake", 1);
    assert_eq!((now.0.as_deref(), now.1), (Some("lake-b_2"), taken));
}

/// M2 2.5 (DL 2026-12-23, F2): a seat no take has ever set follows its
/// store's heads, raised by every seed given a greater epoch; one a take
/// set, cleared by a raise of the generation since, keeps its epoch.
#[test]
fn a_seat_only_ever_seeded_is_raised_again_and_one_a_take_set_never_is() {
    let (url, _store) = store_at("own_seed_cleared");
    let mut client = client(&url);
    for given in [3, 9] {
        assert_eq!(seed(&mut client, "lake", 2, 0, given), Ok(given));
    }
    assert_eq!(seed(&mut client, "lake", 2, 1, 3), Ok(3));
    let (_, taken) = take(&mut client, "lake", 1, 2, (None, 3), "lake-a_1").unwrap();
    raise(&mut client, "control-timeline", None, 2).unwrap();
    assert_eq!(
        seed(&mut client, "lake", 2, 1, taken + 4),
        Ok(taken),
        "the epoch its last holder took it at"
    );
    let now = seat_now(&mut client, "lake", 1);
    assert_eq!((now.0, now.1), (None, taken));
    assert_eq!(
        seed(&mut client, "lake", 2, 0, taken + 4),
        Ok(taken + 4),
        "never taken: raised"
    );
}

/// The seed reads the sequence and sets it: no take mints between the two,
/// or the seed would set the sequence back below that take's epoch. A seed
/// waits for a take in flight, another store's too (they share the one
/// sequence), and a take for a seed: here a seed that changes no row, which
/// would otherwise hold nothing a take holds.
#[test]
fn a_seed_waits_for_a_take_in_flight_and_a_take_for_a_seed() {
    let (url, _store) = store_at("own_seed_waits");
    let mut taker = client(&url);
    let mut seeder = client(&url);
    assert_eq!(seed(&mut seeder, "bor", 1, 0, 7), Ok(7));
    assert_eq!(seed(&mut seeder, "conductor", 1, 0, 3), Ok(3));
    seeder.batch_execute("SET lock_timeout = '300ms'").unwrap();
    taker.batch_execute("SET lock_timeout = '300ms'").unwrap();

    taker.batch_execute("BEGIN").unwrap();
    let (_, taken) = take(&mut taker, "bor", 0, 1, (None, 7), "bor-a_1").unwrap();
    let waited = seed(&mut seeder, "conductor", 1, 0, 3)
        .expect_err("a seed ran beside a take not yet committed");
    assert!(waited.contains("lock timeout"), "{waited}");
    taker.batch_execute("COMMIT").unwrap();
    assert_eq!(seed(&mut seeder, "conductor", 1, 0, 3), Ok(3));
    assert_eq!(sequence_row(&mut seeder).0, taken, "not set back");

    seeder.batch_execute("BEGIN").unwrap();
    assert_eq!(seed(&mut seeder, "conductor", 1, 0, 3), Ok(3));
    let waited = take(&mut taker, "bor", 0, 1, (Some("bor-a_1"), taken), "bor-b_2")
        .expect_err("a take ran beside a seed not yet committed");
    assert!(waited.contains("lock timeout"), "{waited}");
    seeder.batch_execute("COMMIT").unwrap();
    let (_, after) = take(&mut taker, "bor", 0, 1, (Some("bor-a_1"), taken), "bor-b_2").unwrap();
    assert!(
        after > taken,
        "the take after the seed mints above: {after}"
    );
}

/// Review-245-r4 finding 1: the record's feed is in mint order. Two takes
/// of different seats hold nothing of each other's until the feed's head,
/// so a take that minted first and reached the head second wrote its lower
/// epoch after the other's higher one. The take holds the head before it
/// mints. Here a trigger of this test's own holds the first take in its
/// seat's update, after its mint, while the second runs.
#[test]
fn the_feeds_takes_are_in_the_order_their_epochs_were_minted() {
    let (url, _store) = store_at("own_mint_order");
    let mut owner = client(&url);
    owner
        .batch_execute(
            "CREATE FUNCTION test_pause() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 IF current_setting('test.pause', true) = 'on' THEN
                     PERFORM pg_sleep(0.5);
                 END IF;
                 RETURN NEW;
             END $$;
             CREATE TRIGGER test_pause BEFORE UPDATE ON ownership_seat
                 FOR EACH ROW EXECUTE FUNCTION test_pause();",
        )
        .unwrap();
    assert_eq!(seed(&mut owner, "lake", 1, 0, 1), Ok(1));
    assert_eq!(seed(&mut owner, "street", 1, 0, 1), Ok(1));

    let mut first = client(&url);
    first.batch_execute("SET test.pause = 'on'").unwrap();
    let paused = std::thread::spawn(move || {
        take(&mut first, "lake", 0, 1, (None, 1), "lake-a_1")
            .unwrap()
            .1
    });
    std::thread::sleep(std::time::Duration::from_millis(150));
    let (_, second) = take(&mut owner, "street", 0, 1, (None, 1), "street-a_1").unwrap();
    let first = paused.join().unwrap();
    assert_ne!(first, second);

    let fed: Vec<i64> = owner
        .query(
            "SELECT substring(became from '@([0-9]+)$')::bigint FROM ownership_change
              WHERE what LIKE 'seat:%' AND cause <> 'seed' ORDER BY sequence",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        fed,
        vec![first.min(second), first.max(second)],
        "the feed's takes in the order they were minted"
    );
}

/// The functions of this schema that call `nextval('ownership_epoch')`:
/// name and body.
fn minting(client: &mut postgres::Client) -> Vec<(String, String)> {
    client
        .query(
            "SELECT p.proname::text, p.prosrc FROM pg_proc p
              WHERE p.pronamespace = current_schema()::regnamespace
                AND p.prosrc ~* 'nextval\\s*\\(\\s*''ownership_epoch'
              ORDER BY 1",
            &[],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

/// Whether a function's body locks `ownership_generation` (FOR SHARE or FOR
/// UPDATE) in a statement before its first `nextval`; what it does instead.
fn locks_the_generation_first(body: &str) -> Result<(), String> {
    let mint = body.find("nextval").ok_or("it mints nothing")?;
    let from = body[..mint]
        .find("FROM ownership_generation")
        .ok_or("it mints before it reads ownership_generation")?;
    let statement = &body[from..mint];
    let statement = &statement[..statement.find(';').unwrap_or(statement.len())];
    if statement.ends_with("FOR SHARE") || statement.ends_with("FOR UPDATE") {
        Ok(())
    } else {
        Err(format!(
            "it reads ownership_generation before its mint and does not lock it: {statement}"
        ))
    }
}

/// Review-245-r4 finding 2, the rule 0036 states at the sequence: every
/// `nextval('ownership_epoch')` locks `ownership_generation` first. The
/// seed's `setval` is safe only while no mint falls between its read and
/// its set, and it holds that row for both. Read from the schema itself:
/// every function that mints, whichever migration made it. Two planted
/// here, one minting with no lock and one reading the row unlocked, are
/// found and named.
#[test]
fn every_function_that_mints_an_epoch_locks_the_generation_first() {
    let (url, _store) = store_at("own_mint_rule");
    let mut client = client(&url);
    let made = minting(&mut client);
    assert!(
        made.iter().any(|(name, _)| name == "ownership_take_seat"),
        "the take mints: {made:?}"
    );
    for (name, body) in &made {
        assert_eq!(locks_the_generation_first(body), Ok(()), "{name}");
    }

    client
        .batch_execute(
            "CREATE FUNCTION planted_mint() RETURNS bigint LANGUAGE plpgsql AS $$
             BEGIN
                 RETURN nextval ( 'ownership_epoch' );
             END $$;
             CREATE FUNCTION planted_read() RETURNS bigint LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM 1 FROM ownership_generation g;
                 RETURN nextval('ownership_epoch');
             END $$;",
        )
        .unwrap();
    let planted: Vec<(String, Result<(), String>)> = minting(&mut client)
        .into_iter()
        .filter(|(name, _)| name.starts_with("planted_"))
        .map(|(name, body)| (name, locks_the_generation_first(&body)))
        .collect();
    assert_eq!(planted.len(), 2, "both found: {planted:?}");
    assert_eq!(
        planted[0].1,
        Err("it mints before it reads ownership_generation".to_string())
    );
    assert!(
        matches!(&planted[1].1, Err(said) if said.contains("does not lock it")),
        "{planted:?}"
    );
}

/// The CTO's condition 4 on the stamp race's fix (2026-12-13; M2 2.5, 3.1):
/// once the migrate has stamped the record's generation, a writer's start,
/// a sole member's raise and its commits inherit it -- no head and no
/// takeover is left at generation 0, which a writer waiting for the stamp
/// (`PostgresStore::stamped`) could then adopt from.
#[test]
fn after_the_stamp_a_start_and_a_sole_raise_leave_no_row_at_generation_0() {
    let (url, migrated) = store_at("stamped");
    let mut record = client(&url);
    assert!(!migrated.stamped().unwrap(), "no stamp yet");
    seed(&mut record, "conductor", 1, 0, 1).unwrap();
    let generation = seat_now(&mut record, "conductor", 0).2;
    meridian_config::postgres::CHANGES
        .stamp_generation(&mut client(&url), generation as u32)
        .unwrap();
    assert!(migrated.stamped().unwrap(), "the head is stamped");
    drop(migrated);
    // A start.
    let writer = PostgresStore::connect(&url, 2).unwrap();
    writer.adopt().unwrap();
    // A sole member's raise, and a commit under it.
    writer
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap();
    writer
        .put_account(&AccountRecord {
            account_id: "ACC-STAMPED".into(),
            name: "ACC-STAMPED".into(),
            state: AccountState::Open as i32,
            created_at_ns: 7,
            ..AccountRecord::default()
        })
        .expect("a commit under the stamped generation");
    for table in ["config_change_head", "config_writer_took_over"] {
        let at_none: i64 = client(&url)
            .query_one(
                &format!("SELECT count(*) FROM {table} WHERE generation = 0"),
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(at_none, 0, "{table} holds a row at generation 0");
    }
}

/// The book's seat of writer group 0, at two groups.
fn bor_seat() -> meridian_changes::seat::Seat {
    meridian_changes::seat::Seat {
        store: "bor".into(),
        writer_group: 0,
        writer_groups: 2,
    }
}

/// A store at `named` whose record holds the book's seat, seeded and
/// passed, nobody holding it.
fn a_seeded_seat(named: &str) -> Scratch {
    let (url, _store) = store_at(named);
    meridian_changes::seat::seed(&mut client(&url), &bor_seat(), 0).unwrap();
    meridian_changes::seat::pass_seed(&mut client(&url), "bor").unwrap();
    url
}

/// A member's sessions on the record at `url`, the first take sent on them
/// lost before it committed: another session holds the generation's row,
/// which every take locks first, and the take's statement is cancelled at
/// its session's timeout -- an answer not known. The holder lets go as the
/// read-back's session is opened, `at_read_back` run first on a session
/// of its own; every session after is plain.
fn lost_once(
    url: &str,
    at_read_back: impl Fn(&mut postgres::Client),
) -> impl Fn() -> Result<postgres::Client, String> {
    let url = url.to_string();
    let opened = std::sync::atomic::AtomicUsize::new(0);
    let holder = std::sync::Mutex::new(None);
    move || {
        let mut session = client(&url);
        match opened.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
            0 => {
                let mut held = client(&url);
                held.batch_execute("BEGIN; SELECT 1 FROM ownership_generation FOR UPDATE")
                    .unwrap();
                *holder.lock().unwrap() = Some(held);
                session
                    .batch_execute("SET statement_timeout = 300")
                    .unwrap();
            }
            1 => {
                if let Some(mut held) = holder.lock().unwrap().take() {
                    held.batch_execute("ROLLBACK").unwrap();
                }
                at_read_back(&mut client(&url));
            }
            _ => {}
        }
        Ok(session)
    }
}

/// The take-over review's finding 3 (the CTO, 2026-12-24, batch d point
/// 5a; M2 4.1.1 (e)): a take whose answer was lost and which the read-back
/// shows did not land, no other member holding the seat, is an attempt
/// that got nothing through -- the record refused nothing -- so it is
/// typed as one a member tries again in place, and the next attempt takes
/// the seat. The read is kept meanwhile. Before, it was typed a refusal of
/// the seat, and a leased member gave its Lease back and ended.
#[test]
fn a_lost_take_that_did_not_land_is_an_attempt_that_got_nothing_through() {
    use meridian_changes::seat::{now, take_items_since, NotTaken};
    let url = a_seeded_seat("seat_lost_not_landed");
    let open = lost_once(&url, |_| {});
    let mut first = None;
    let lost = take_items_since(
        &open,
        &bor_seat(),
        "bor-a_1",
        "the lease lapsed",
        &mut first,
    )
    .expect_err("its answer was lost, and it did not land");
    assert!(matches!(lost, NotTaken::Failed(_)), "{lost:?}");
    assert!(!lost.refused(), "the record refused nothing: {lost:?}");
    assert!(first.is_some(), "the seat as the lost take read it is kept");
    assert_eq!(now(&mut client(&url), &bor_seat()).unwrap().holder, None);
    let taken = take_items_since(
        &open,
        &bor_seat(),
        "bor-a_1",
        "the lease lapsed",
        &mut first,
    )
    .expect("the next attempt takes the seat");
    let after = now(&mut client(&url), &bor_seat()).unwrap();
    assert_eq!(after.holder.as_deref(), Some("bor-a_1"));
    assert_eq!(after.epoch, taken.token.epoch);
    assert!(first.is_none(), "a take won forgets the read");
}

/// The same for a re-take on a new database timeline (M2 4.6), the seat
/// this member's own before and after the lost take: tried again, and
/// taken again at a higher epoch.
#[test]
fn a_lost_re_take_that_did_not_land_is_an_attempt_that_got_nothing_through() {
    use meridian_changes::seat::{take, take_again, NotTaken};
    let url = a_seeded_seat("seat_lost_again");
    let plain = || Ok::<_, String>(client(&url));
    let held = take(&plain, &bor_seat(), "bor-a_1", "the lease lapsed").unwrap();
    let open = lost_once(&url, |_| {});
    let lost = take_again(&open, &bor_seat(), "bor-a_1", "a new timeline", held.epoch)
        .expect_err("its answer was lost, and it did not land");
    assert!(matches!(lost, NotTaken::Failed(_)), "{lost:?}");
    let again = take_again(&open, &bor_seat(), "bor-a_1", "a new timeline", held.epoch)
        .expect("the next attempt takes the seat again");
    assert!(again.token.epoch > held.epoch, "{again:?} after {held:?}");
}

/// And unchanged: a lost take whose read-back finds another member took
/// the seat since is that member's seat, told by its type, and ends the
/// taker as before.
#[test]
fn a_lost_take_whose_read_back_finds_another_holder_is_another_took() {
    use meridian_changes::seat::{now, take, take_items_since, NotTaken};
    let url = a_seeded_seat("seat_lost_another");
    let at = url.to_string();
    let open = lost_once(&url, move |_| {
        take(
            &|| Ok::<_, String>(client(&at)),
            &bor_seat(),
            "bor-b_2",
            "the lease lapsed",
        )
        .unwrap();
    });
    let mut first = None;
    let lost = take_items_since(
        &open,
        &bor_seat(),
        "bor-a_1",
        "the lease lapsed",
        &mut first,
    )
    .expect_err("another took it");
    assert!(matches!(lost, NotTaken::AnotherTook(_)), "{lost:?}");
    assert!(lost.refused(), "{lost:?}");
    assert_eq!(
        now(&mut client(&url), &bor_seat())
            .unwrap()
            .holder
            .as_deref(),
        Some("bor-b_2")
    );
}
