//! A token is good in a store database only on the identity it was made
//! good on (M2 3.3, 4.6): each history in which a failover lost the end of
//! what this writer wrote, or its raise itself, and the writer knew the
//! database by another identity than the one it answers with now.

use super::seats::token;
use super::*;
use meridian_changes::groups::Groups;
use meridian_changes::seat::{Retake, Taken};
use meridian_changes::timeline::{Timeline, NOT_GOOD_HERE};
use meridian_changes::token::Token;
use meridian_lake::store::StoreError;

const ANOTHER: &str = "another/00000001";

fn at(epoch: u64) -> Token {
    Token {
        generation: 1,
        epoch,
    }
}

/// A re-take as `component` that answers `epoch`, each one counted.
fn retakes(component: &'static str, epoch: u64) -> Arc<AtomicU64> {
    let counted = Arc::new(AtomicU64::new(0));
    let counting = Arc::clone(&counted);
    let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
        counting.fetch_add(1, Ordering::SeqCst);
        Ok(at(epoch).into())
    });
    meridian_changes::seat::retake_through(component, retake);
    counted
}

fn session(url: &str) -> postgres::Client {
    postgres::Client::connect(url, postgres::NoTls).unwrap()
}

/// The database failed over: this writer knew it by [`ANOTHER`], as did
/// every row that keeps an identity.
fn failed_over(store: &PostgresStore, admin: &mut postgres::Client) {
    store.known_by(ANOTHER);
    for table in ["lake_change_head", "lake_writer_group"] {
        admin
            .execute(
                &format!("UPDATE {table} SET database_identity = $1 WHERE database_identity <> ''"),
                &[&ANOTHER],
            )
            .unwrap();
    }
}

fn number(admin: &mut postgres::Client, sql: &str) -> i64 {
    admin.query_one(sql, &[]).unwrap().get(0)
}

const ROWS: &str = "SELECT count(*) FROM lake_row";
const CONTROL: &str = "SELECT epoch FROM lake_change_head WHERE partition = 'control'";
const GROUP_ONE: &str =
    "SELECT coalesce(max(epoch), 0) FROM lake_writer_group WHERE writer_group = 1";

fn epoch_of(admin: &mut postgres::Client, dataset: &str) -> i64 {
    admin
        .query_one(
            "SELECT epoch FROM lake_partition WHERE dataset = $1",
            &[&dataset],
        )
        .unwrap()
        .get(0)
}

/// A dataset writer group `group` of `count` owns by rendezvous.
fn dataset_of(group: u32, count: u32) -> String {
    (0..)
        .map(|n| unique(&format!("coinbase-1:id{n}")))
        .find(|dataset| meridian_changes::groups::owner(dataset, count) == group)
        .unwrap()
}

fn write(
    store: &PostgresStore,
    dataset: &str,
    key: &str,
) -> Result<meridian_lake::store::Recorded, StoreError> {
    let rows = vec![close(dataset, key, "LCL-ID", "2026-10-01", 1)];
    store.record(dataset, rows, 10)
}

/// Writer group `group` of two over a database of its own, its seat taken
/// at 41 and its look settled, a dataset of its own written there.
fn seated(
    component: &'static str,
    group: u32,
) -> (Scratch, PostgresStore, postgres::Client, String) {
    let (url, migrated) = isolated(component);
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(group, 2).unwrap())
        .retaking_as(component);
    assert_eq!(store.take_over(&token(41)).unwrap(), 41);
    let dataset = dataset_of(group, 2);
    write(&store, &dataset, "before").unwrap();
    store.follow_timeline().unwrap();
    let admin = session(&url);
    (url, store, admin, dataset)
}

fn refused_here(refused: impl std::fmt::Debug + std::fmt::Display) {
    assert!(refused.to_string().contains(NOT_GOOD_HERE), "{refused}");
    assert!(
        !meridian_changes::fenced_seen(),
        "never read as another's writer: {refused:?}"
    );
}

/// Red 1: a commit on a new identity while the watch's mark is clear is
/// refused to be asked again, nothing written, and brings the look forward:
/// the seat re-taken once, and the next commit under its token. Of group 0
/// and of a group past it alike.
#[test]
fn a_commit_on_a_new_identity_before_any_look_is_refused() {
    for (component, group) in [("lake-identity-commit-0", 0), ("lake-identity-commit-1", 1)] {
        let (_url, store, mut admin, dataset) = seated(component, group);
        let retaken = retakes(component, 60);
        failed_over(&store, &mut admin);
        assert!(!store.timeline_watch().moved(), "the mark is clear");
        let before = number(&mut admin, ROWS);
        let refused = write(&store, &dataset, "after");
        assert_eq!(
            number(&mut admin, ROWS),
            before,
            "group {group} committed at the old token on the new timeline: {refused:?}"
        );
        refused_here(refused.expect_err("refused, to be asked again"));
        assert_eq!(store.epoch(), 41, "refused, not re-taken");
        write(&store, &dataset, "after").unwrap();
        assert_eq!(retaken.load(Ordering::SeqCst), 1, "re-taken once");
        assert_eq!(epoch_of(&mut admin, &dataset), 60);
    }
}

/// The control log's commit is held to the identity as a range's is: what
/// it logs touches no range's head.
#[test]
fn a_control_entry_on_a_new_identity_is_refused() {
    let (_url, store, mut admin, _) = seated("lake-identity-control", 0);
    let taken = store
        .take_shard(took(&unique("feed"), 1), &lease(0))
        .unwrap();
    retakes("lake-identity-control", 60);
    failed_over(&store, &mut admin);
    let logged = "SELECT count(*) FROM lake_control_change";
    let before = number(&mut admin, logged);
    let refused = store.record_shard_take(&taken);
    assert_eq!(
        number(&mut admin, logged),
        before,
        "logged at the old token on the new timeline: {refused:?}"
    );
    refused_here(refused.expect_err("refused, to be asked again"));
}

/// Each group re-takes its own seat: group 1's look raises its own row and
/// ranges and no other's, and group 0's leaves group 1's as they were.
/// Before, group 0's look raised every group's, and group 1's did nothing.
#[test]
fn each_group_re_takes_its_own_seat_on_a_new_timeline() {
    let (url, one, mut admin, ones) = seated("lake-identity-own-1", 1);
    let zero = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap())
        .retaking_as("lake-identity-own-0");
    assert_eq!(zero.take_over(&token(42)).unwrap(), 42);
    zero.follow_timeline().unwrap();
    failed_over(&one, &mut admin);
    failed_over(&zero, &mut admin);
    retakes("lake-identity-own-0", 60);
    retakes("lake-identity-own-1", 61);
    assert_eq!(zero.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(
        (
            number(&mut admin, GROUP_ONE),
            epoch_of(&mut admin, &ones),
            number(&mut admin, CONTROL)
        ),
        (41, 41, 60),
        "group 0's raise left group 1's as they were"
    );
    assert_eq!(one.follow_timeline().unwrap(), Timeline::Moved(61));
    assert_eq!(
        (
            number(&mut admin, GROUP_ONE),
            epoch_of(&mut admin, &ones),
            number(&mut admin, CONTROL)
        ),
        (61, 61, 60)
    );
    write(&one, &ones, "after").unwrap();
    assert!(!meridian_changes::fenced_seen());
}

/// Red 2: the only head a group past 0 owns here lost every row it had: it
/// is raised on a new timeline as any head is (4.6).
#[test]
fn a_head_never_written_is_raised_on_a_new_timeline() {
    let (_url, store, mut admin, dataset) = seated("lake-identity-unwritten", 1);
    admin
        .batch_execute("UPDATE lake_partition SET head = 0, epoch = 1")
        .unwrap();
    failed_over(&store, &mut admin);
    retakes("lake-identity-unwritten", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(epoch_of(&mut admin, &dataset), 60);
}

/// Red 3: the failover lost the group's own row too, its first take in that
/// database. A lost raise, never another writer's: re-taken and raised.
#[test]
fn a_groups_own_row_lost_with_the_timeline_is_a_lost_raise() {
    let (_url, store, mut admin, dataset) = seated("lake-identity-row-lost", 1);
    admin
        .batch_execute(
            "UPDATE lake_partition SET head = 0, epoch = 1;
             DELETE FROM lake_writer_group",
        )
        .unwrap();
    failed_over(&store, &mut admin);
    retakes("lake-identity-row-lost", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(epoch_of(&mut admin, &dataset), 60);
    assert_eq!(number(&mut admin, GROUP_ONE), 60);
}

/// The lower row alone, on the identity the writer holds: its raise lost,
/// and never another writer's.
#[test]
fn a_row_below_the_token_held_is_a_lost_raise_whatever_the_identity() {
    let (_url, store, mut admin, _) = seated("lake-identity-row-lower", 0);
    admin
        .batch_execute("UPDATE lake_change_head SET epoch = 7; UPDATE lake_partition SET epoch = 7")
        .unwrap();
    let retaken = retakes("lake-identity-row-lower", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(retaken.load(Ordering::SeqCst), 1);
    assert_eq!(number(&mut admin, CONTROL), 60);
}

/// A higher row on the same identity is another writer's, compared as a
/// whole token: one at a later generation and the same epoch is higher.
#[test]
fn a_row_at_a_later_generation_is_another_writers_whatever_its_epoch() {
    let (_url, store, mut admin, _) = seated("lake-identity-generation", 0);
    let retaken = retakes("lake-identity-generation", 60);
    admin
        .batch_execute("UPDATE lake_change_head SET generation = 2")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::NotMine(41));
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing re-taken");
}

/// Red 4: this database holds an empty head of a dataset the record places
/// in another. The re-take answers the seat's items, and that head is left
/// as it was (2.2, A11).
#[test]
fn a_head_the_record_places_in_another_database_is_not_raised() {
    let component = "lake-identity-elsewhere";
    let (_url, store, mut admin, here) = seated(component, 1);
    let elsewhere = dataset_of(1, 2);
    write(&store, &elsewhere, "before").unwrap();
    admin
        .execute(
            "UPDATE lake_partition SET head = 0, epoch = 1 WHERE dataset = $1",
            &[&elsewhere],
        )
        .unwrap();
    failed_over(&store, &mut admin);
    let items: Vec<_> = [(&here, 0), (&elsewhere, 1)]
        .into_iter()
        .map(|(item, database)| meridian_changes::assignment::ItemToken {
            item: item.clone(),
            assigned: meridian_changes::assignment::Assigned {
                writer_group: 1,
                moving_to: None,
                token: at(60),
                database: Some(database),
                closed_sequence: None,
                item_epoch: None,
            },
        })
        .collect();
    let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
        Ok(Taken {
            token: at(60),
            items: items.clone(),
        })
    });
    meridian_changes::seat::retake_through(component, retake);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(epoch_of(&mut admin, &here), 60);
    assert_eq!(epoch_of(&mut admin, &elsewhere), 1, "placed elsewhere");
}

/// Red 5: between a take and its raise in a database the writer has nothing
/// to present there: its commit is refused, nothing written. The look then
/// raises under the token held, and the seat is not taken again.
#[test]
fn a_commit_between_a_take_and_its_raise_is_refused() {
    let (_url, store, mut admin, dataset) = seated("lake-identity-between", 1);
    let retaken = retakes("lake-identity-between", 60);
    store.hold_taken(&token(50));
    let before = number(&mut admin, ROWS);
    let refused = write(&store, &dataset, "between");
    assert_eq!(
        number(&mut admin, ROWS),
        before,
        "committed before the raise: {refused:?}"
    );
    refused_here(refused.expect_err("refused, to be asked again"));
    write(&store, &dataset, "between").unwrap();
    assert_eq!(store.epoch(), 50, "the token it holds");
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
    assert_eq!(epoch_of(&mut admin, &dataset), 50);
}

/// Red 6: a writer at a database added later -- its group never raised
/// there, no row of it -- raises there under the token it holds, and takes
/// nothing again. Group 0's own row there is a row of its own too, never
/// the control head the group leading that database writes.
#[test]
fn a_writer_at_a_database_added_later_raises_there_and_takes_nothing_again() {
    for (component, group) in [
        ("lake-identity-added-0", 0u32),
        ("lake-identity-added-1", 1),
    ] {
        let urls = two_databases();
        let store = PostgresStore::connect(&urls[1], 2)
            .unwrap()
            .with_groups(Groups::new(group, 2).unwrap())
            .with_databases(2)
            .in_database(1)
            .retaking_as(component);
        let retaken = retakes(component, 60);
        store.hold_taken(&token(41));
        store.follow_timeline().unwrap();
        assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
        assert_eq!(store.epoch(), 41);
        let row: Option<i64> = session(&urls[1])
            .query_opt(
                "SELECT epoch FROM lake_writer_group WHERE writer_group = $1",
                &[&(group as i32)],
            )
            .unwrap()
            .map(|row| row.get(0));
        assert_eq!(row, Some(41), "group {group} raised under the token held");
        assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    }
}

/// A start adopts its group's row only where that was made good on the
/// identity the database has now (M2 4.6): on another, or a row that keeps
/// none, the seat is taken again and raised.
#[test]
fn a_start_on_another_identity_takes_the_seat_again() {
    for (component, group, kept_on) in [
        ("lake-identity-start-0", 0, ANOTHER),
        ("lake-identity-start-another", 1, ANOTHER),
        ("lake-identity-start-none", 1, ""),
    ] {
        let (url, _store, mut admin, _) = seated(component, group);
        let retaken = retakes(component, 60);
        let started = || {
            PostgresStore::connect(&url, 2)
                .unwrap()
                .with_groups(Groups::new(group, 2).unwrap())
                .retaking_as(component)
                .adopt()
                .unwrap()
        };
        assert_eq!(started(), 41, "adopted: its row's identity is the server's");
        assert_eq!(retaken.load(Ordering::SeqCst), 0);
        for table in ["lake_change_head", "lake_writer_group"] {
            admin
                .execute(
                    &format!("UPDATE {table} SET database_identity = $1"),
                    &[&kept_on],
                )
                .unwrap();
        }
        assert_eq!(started(), 60, "group {group} kept {kept_on:?}");
        assert_eq!(retaken.load(Ordering::SeqCst), 1);
        assert_eq!(started(), 60, "and then adopted");
        assert_eq!(retaken.load(Ordering::SeqCst), 1, "once");
    }
}

/// A re-take whose raise fails is raised by the next look under the token
/// it holds, the seat not taken a second time.
#[test]
fn a_re_take_whose_raise_fails_is_raised_by_the_next_look() {
    let (_url, store, mut admin, _) = seated("lake-identity-raise-fails", 0);
    let retaken = retakes("lake-identity-raise-fails", 60);
    failed_over(&store, &mut admin);
    admin
        .batch_execute(
            "CREATE FUNCTION raise_fails() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION 'the raise fails'; END $$;
             CREATE TRIGGER raise_fails BEFORE INSERT ON lake_writer_took_over
                FOR EACH ROW EXECUTE FUNCTION raise_fails();",
        )
        .unwrap();
    assert!(store.follow_timeline().is_err(), "the raise failed");
    assert_eq!(number(&mut admin, CONTROL), 41, "nothing raised");
    admin
        .batch_execute("DROP TRIGGER raise_fails ON lake_writer_took_over")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// Two databases, the lake's count lowered from four groups to two: a
/// dataset group 3 wrote in database 1 is group 0's there. Group 0 holds it
/// at 41, and group 1, which leads that database, is seated after it at 50
/// and raises that database's control head to its own token.
fn group_zero_in_database_one(component: &'static str) -> (Vec<Scratch>, PostgresStore, String) {
    let urls = two_databases();
    let member = |group: u32, count: u32| {
        PostgresStore::connect(&urls[1], 2)
            .unwrap()
            .with_groups(Groups::new(group, count).unwrap())
            .with_databases(2)
            .in_database(1)
    };
    let dataset = (0..)
        .map(|n| unique(&format!("coinbase-1:low{n}")))
        .find(|dataset| {
            let owner = |count| meridian_changes::groups::owner(dataset, count);
            owner(4) == 3 && owner(2) == 0
        })
        .unwrap();
    let three = member(3, 4);
    three.take_over(&token(20)).unwrap();
    write(&three, &dataset, "at four groups").unwrap();
    let zero = member(0, 2).retaking_as(component);
    assert_eq!(zero.take_over(&token(41)).unwrap(), 41);
    let one = member(1, 2);
    assert_eq!(one.take_over(&token(50)).unwrap(), 50);
    assert_eq!(number(&mut session(&urls[1]), CONTROL), 50, "group 1's");
    (urls, zero, dataset)
}

/// Group 0's look in a database past the first compares its token with its
/// own row there, never with the control head another live group writes: a
/// sound writer is not stepped down by group 1's higher token.
#[test]
fn group_zero_is_not_stepped_down_by_the_group_that_leads_another_database() {
    let component = "lake-identity-zero-sound";
    let (_urls, zero, dataset) = group_zero_in_database_one(component);
    let retaken = retakes(component, 60);
    assert_eq!(zero.follow_timeline().unwrap(), Timeline::Same);
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
    write(&zero, &dataset, "at two").expect("group 0 writes on");
}

/// And a real newer holder of group 0's seat still steps the old one down
/// there: its take raised group 0's own row.
#[test]
fn a_newer_holder_of_group_zero_steps_the_old_one_down_in_another_database() {
    let component = "lake-identity-zero-deposed";
    let (urls, zero, dataset) = group_zero_in_database_one(component);
    let newer = PostgresStore::connect(&urls[1], 2)
        .unwrap()
        .with_groups(Groups::new(0, 2).unwrap())
        .with_databases(2)
        .in_database(1);
    assert_eq!(newer.take_over(&token(70)).unwrap(), 70);
    assert_eq!(zero.follow_timeline().unwrap(), Timeline::NotMine(70));
    assert!(matches!(
        write(&zero, &dataset, "deposed"),
        Err(StoreError::Fenced(_))
    ));
    write(&newer, &dataset, "newer").unwrap();
}

/// A guard, no fault shown: the seed counts group 0's own row in a database
/// past the first (M2 2.5). A sole member minted it there, its range there
/// was let go since, and the group count went up. Its raise brings the
/// control head there up with it, which the seed reads for group 0 too, so
/// that head is set below the row by hand here, as no code leaves it.
#[test]
fn the_seed_counts_group_zeros_own_row_in_a_database_past_the_first() {
    let urls = two_databases();
    let member = |count: u32| {
        PostgresStore::connect(&urls[1], 2)
            .unwrap()
            .with_groups(Groups::new(0, count).unwrap())
            .with_databases(2)
            .in_database(1)
    };
    let sole = member(2);
    let minted = sole
        .take_over(&meridian_changes::TookOver::unnamed("a sole member's"))
        .unwrap();
    let dataset = dataset_of(0, 2);
    write(&sole, &dataset, "before").unwrap();
    let mut admin = session(&urls[1]);
    let row = "SELECT epoch FROM lake_writer_group WHERE writer_group = 0";
    assert_eq!(number(&mut admin, row), minted as i64, "row 0 is minted");
    admin
        .batch_execute(
            "UPDATE lake_partition SET state = 'let-go';
             UPDATE lake_change_head SET epoch = 1 WHERE partition = 'control'",
        )
        .unwrap();
    let seeded = sole
        .seed_epochs(4)
        .unwrap()
        .into_iter()
        .find_map(|(group, epoch)| (group == 0).then_some(epoch));
    assert_eq!(seeded, Some(minted as i64), "seeded at what it held here");
    let zero = member(4);
    assert_eq!(
        zero.take_over(&token(minted + 1)).unwrap(),
        minted + 1,
        "the record's first take after the seed"
    );
    assert_eq!(zero.follow_timeline().unwrap(), Timeline::Same);
}
