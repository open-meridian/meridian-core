//! A token is good in a store database only on the identity it was made
//! good on (M2 3.3, 4.6): each history in which a failover lost the end of
//! what this writer wrote, or its raise itself, and the writer knew the
//! database by another identity than the one it answers with now.

use super::look::{group_one, kept, ANOTHER};
use super::*;
use meridian_changes::seat::Retake;
use meridian_changes::timeline::Timeline;
use meridian_changes::token::Token;

fn at(epoch: u64) -> Token {
    Token {
        generation: 1,
        epoch,
    }
}

fn taken(epoch: u64) -> meridian_changes::TookOver {
    meridian_changes::TookOver {
        token: Some(at(epoch)),
        ..meridian_changes::TookOver::unnamed("a test's take")
    }
}

/// A re-take that answers `epoch`, each one counted.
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

/// The database failed over: this writer knew it by [`ANOTHER`], as did
/// every row that keeps an identity.
fn failed_over(store: &PostgresStore, admin: &mut postgres::Client) {
    store.known_by(ANOTHER);
    admin
        .execute(
            "UPDATE book_partition_head SET database_identity = $1 WHERE database_identity <> ''",
            &[&ANOTHER],
        )
        .unwrap();
}

fn count(admin: &mut postgres::Client, sql: &str) -> i64 {
    admin.query_one(sql, &[]).unwrap().get(0)
}

const ENTRIES: &str = "SELECT count(*) FROM book_entry";

/// One group's store over a database of its own, its seat taken at 41 and
/// its look settled.
///
/// A pool of one: one that may grow opens a connection of its own as the
/// first is taken, and one opened after a test's failover sights the new
/// identity, so the store looks before the commit the test means to refuse.
fn one_group(component: &'static str) -> (Scratch, Arc<PostgresStore>, postgres::Client) {
    let (url, migrated) = isolated();
    drop(migrated);
    let store = Arc::new(
        PostgresStore::connect(&url, 1)
            .unwrap()
            .retaking_as(component),
    );
    assert_eq!(store.take_over(&taken(41)).unwrap(), 41);
    store.follow_timeline().unwrap();
    let admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    (url, store, admin)
}

async fn opens(bus: &Bus) -> Result<Vec<u8>, String> {
    let (account, instrument) = (unique("ACC-ID"), unique("INS"));
    send(
        bus,
        RECORD_OPENING_BALANCE,
        &opening(&account, &instrument),
        Some(PERSON),
    )
    .await
}

/// Red 1: a commit on a new identity while the watch's mark is clear -- a
/// connection whose sighting an earlier look settled, or that was opened
/// before the look -- is refused to be asked again, nothing written, and
/// brings the look forward: the seat re-taken once, and the next commit
/// under its token. Before, it passed at the token of the lost timeline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_on_a_new_identity_before_any_look_is_refused() {
    let (url, store) = blocking(|| {
        let (url, store, _) = one_group("bor-identity-commit");
        (url, store)
    });
    // A session of its own at each ask: none dropped on the runtime.
    let admin = || postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let (bus, store) = wired_with(store);
    opens(&bus).await.unwrap();
    let retaken = retakes("bor-identity-commit", 60);
    let before = blocking(|| {
        failed_over(&store, &mut admin());
        assert!(!store.timeline_watch().moved(), "the mark is clear");
        count(&mut admin(), ENTRIES)
    });
    let refused = opens(&bus).await;
    let after = blocking(|| count(&mut admin(), ENTRIES));
    assert_eq!(
        after, before,
        "committed at the old token on the new timeline: {refused:?}"
    );
    let refused = refused.expect_err("refused, to be asked again");
    assert!(
        refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
        "{refused}"
    );
    assert_eq!(Store::epoch(store.as_ref()), 41, "refused, not re-taken");
    assert!(
        !meridian_changes::fenced_seen(),
        "never read as another's writer"
    );
    opens(&bus).await.unwrap();
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "re-taken once");
    let last = blocking(|| {
        count(
            &mut admin(),
            "SELECT epoch FROM book_entry ORDER BY last_sequence DESC LIMIT 1",
        )
    });
    assert_eq!(last, 60);
    blocking(move || drop((bus, store)));
}

/// Red 2: the only heads a group past 0 owns here were never written, or
/// lost every entry they had: they are raised on a new timeline as any head
/// is (4.6). Before, the look read them as no head of the group's, and the
/// group wrote on from sequence 1 at the token of the lost timeline.
#[test]
fn heads_never_written_are_raised_on_a_new_timeline() {
    let (_url, store, mut admin, owned) = group_one("bor-identity-unwritten");
    store.follow_timeline().unwrap();
    admin
        .execute(
            "UPDATE book_partition_head SET sequence = 0, epoch = 1, database_identity = ''
              WHERE partition = ANY ($1)",
            &[&owned],
        )
        .unwrap();
    failed_over(&store, &mut admin);
    retakes("bor-identity-unwritten", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    for partition in &owned {
        assert_eq!(kept(&mut admin, partition).1, 60, "{partition}");
    }
}

/// Red 3: the failover lost the group's own row too, its first take in that
/// database. A lost raise, never another writer's: re-taken and raised.
/// Before, the first head's epoch 1 was read as another writer's.
#[test]
fn a_groups_own_row_lost_with_the_timeline_is_a_lost_raise() {
    let (_url, store, mut admin, owned) = group_one("bor-identity-row-lost");
    store.follow_timeline().unwrap();
    admin
        .batch_execute(
            "UPDATE book_partition_head SET sequence = 0, epoch = 1, database_identity = '';
             DELETE FROM book_writer_group",
        )
        .unwrap();
    failed_over(&store, &mut admin);
    retakes("bor-identity-row-lost", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    for partition in &owned {
        assert_eq!(kept(&mut admin, partition).1, 60, "{partition}");
    }
    assert_eq!(
        count(
            &mut admin,
            "SELECT epoch FROM book_writer_group WHERE writer_group = 1"
        ),
        60
    );
}

/// The lower row alone, on the identity the writer holds: its raise lost,
/// and never another writer's. For group 0 too, whose row is the control
/// head.
#[test]
fn a_row_below_the_token_held_is_a_lost_raise_whatever_the_identity() {
    let (_url, store, mut admin) = one_group("bor-identity-row-lower");
    admin
        .execute("UPDATE book_partition_head SET epoch = 7", &[])
        .unwrap();
    let retaken = retakes("bor-identity-row-lower", 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(retaken.load(Ordering::SeqCst), 1);
    assert_eq!(kept(&mut admin, "control").1, 60);
}

/// A higher row on the same identity is another writer's, compared as a
/// whole token: one at a later generation and a lower epoch is higher.
#[test]
fn a_row_at_a_later_generation_is_another_writers_whatever_its_epoch() {
    let (_url, store, mut admin) = one_group("bor-identity-generation");
    let retaken = retakes("bor-identity-generation", 60);
    admin
        .execute("UPDATE book_partition_head SET generation = 2", &[])
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::NotMine(41));
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing re-taken");
}

/// Red 4: two databases, the second holding empty heads of the items the
/// record places in the first. On a new timeline of the second, the re-take
/// answers the seat's items, and those heads are left as they were (2.2,
/// A11). Before, the re-take answered none, and they were raised.
#[test]
fn a_head_the_record_places_in_another_database_is_not_raised() {
    let (_url, store, mut admin, owned) = group_one("bor-identity-elsewhere");
    store.follow_timeline().unwrap();
    let (here, elsewhere) = (owned[0].clone(), owned[1].clone());
    admin
        .execute(
            "UPDATE book_partition_head SET sequence = 0, epoch = 1 WHERE partition = $1",
            &[&elsewhere],
        )
        .unwrap();
    failed_over(&store, &mut admin);
    let items: Vec<_> = owned
        .iter()
        .map(|item| meridian_changes::assignment::ItemToken {
            item: item.clone(),
            assigned: meridian_changes::assignment::Assigned {
                writer_group: 1,
                moving_to: None,
                token: at(60),
                database: Some(if *item == elsewhere { 1 } else { 0 }),
                closed_sequence: None,
                item_epoch: None,
            },
        })
        .collect();
    let retake: Arc<Retake> = Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
        Ok(meridian_changes::seat::Taken {
            token: at(60),
            items: items.clone(),
        })
    });
    meridian_changes::seat::retake_through("bor-identity-elsewhere", retake);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(kept(&mut admin, &here).1, 60);
    assert_eq!(kept(&mut admin, &elsewhere).1, 1, "placed elsewhere");
}

/// Red 5: between a take and its raise in a database the writer has nothing
/// to present there: its commit is refused, nothing written. The look then
/// raises under the token held, and the seat is not taken again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_between_a_take_and_its_raise_is_refused() {
    let (url, store) = blocking(|| {
        let (url, store, _) = one_group("bor-identity-between");
        (url, store)
    });
    // A session of its own at each ask: none dropped on the runtime.
    let admin = || postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let (bus, store) = wired_with(store);
    opens(&bus).await.unwrap();
    let retaken = retakes("bor-identity-between", 60);
    let before = blocking(|| {
        store.hold_taken(&taken(50));
        count(&mut admin(), ENTRIES)
    });
    let refused = opens(&bus).await;
    let after = blocking(|| count(&mut admin(), ENTRIES));
    assert_eq!(after, before, "committed before the raise: {refused:?}");
    let refused = refused.expect_err("refused, to be asked again");
    assert!(
        refused.contains(meridian_changes::timeline::NOT_GOOD_HERE),
        "{refused}"
    );
    opens(&bus).await.unwrap();
    assert_eq!(Store::epoch(store.as_ref()), 50, "the token it holds");
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
    assert_eq!(blocking(|| kept(&mut admin(), "control").1), 50);
    blocking(move || drop((bus, store)));
}

/// Red 6: a writer at a database added later -- its group never raised
/// there, no row of it -- raises there under the token it holds, and takes
/// nothing again.
#[test]
fn a_writer_at_a_database_added_later_raises_there_and_takes_nothing_again() {
    let component = "bor-identity-added";
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8)
        .retaking_as(component);
    store.pin_owners().unwrap();
    let retaken = retakes(component, 60);
    store.hold_taken(&taken(41));
    store.follow_timeline().unwrap();
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
    assert_eq!(Store::epoch(&store), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    assert_eq!(
        count(
            &mut admin,
            "SELECT coalesce(max(epoch), 0) FROM book_writer_group WHERE writer_group = 1"
        ),
        41,
        "raised there under the token held"
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// A start adopts its group's row only where that was made good on the
/// identity the database has now (M2 4.6): on another, or a row that keeps
/// none, the seat is taken again and raised.
#[test]
fn a_start_on_another_identity_takes_the_seat_again() {
    for (component, kept_on) in [
        ("bor-identity-start-another", ANOTHER),
        ("bor-identity-start-none", ""),
    ] {
        let (url, store, mut admin, _) = group_one(component);
        let retaken = retakes(component, 60);
        let started = || {
            let store = PostgresStore::connect(&url, 2)
                .unwrap()
                .with_groups(Groups::new(1, 2).unwrap())
                .with_partitions(8)
                .retaking_as(component);
            store.adopt().unwrap()
        };
        assert_eq!(started(), 41, "adopted: its row's identity is the server's");
        assert_eq!(retaken.load(Ordering::SeqCst), 0);
        admin
            .execute(
                "UPDATE book_writer_group SET database_identity = $1 WHERE writer_group = 1",
                &[&kept_on],
            )
            .unwrap();
        assert_eq!(started(), 60, "kept {kept_on:?}");
        assert_eq!(retaken.load(Ordering::SeqCst), 1, "kept {kept_on:?}");
        assert_eq!(started(), 60, "and then adopted");
        assert_eq!(retaken.load(Ordering::SeqCst), 1, "once");
        drop(store);
    }
}

/// A re-take whose raise fails is raised by the next look under the token
/// it holds, the seat not taken a second time; nothing commits between, and
/// the look says the timeline moved, for what followers and reads forget.
#[test]
fn a_re_take_whose_raise_fails_is_raised_by_the_next_look() {
    let (_url, store, mut admin) = one_group("bor-identity-raise-fails");
    let retaken = retakes("bor-identity-raise-fails", 60);
    failed_over(&store, &mut admin);
    admin
        .batch_execute(
            "CREATE FUNCTION raise_fails() RETURNS trigger LANGUAGE plpgsql AS
                $$ BEGIN RAISE EXCEPTION 'the raise fails'; END $$;
             CREATE TRIGGER raise_fails BEFORE INSERT ON book_writer_took_over
                FOR EACH ROW EXECUTE FUNCTION raise_fails();",
        )
        .unwrap();
    assert!(store.follow_timeline().is_err(), "the raise failed");
    assert_eq!(kept(&mut admin, "control").1, 41, "nothing raised");
    admin
        .batch_execute("DROP TRIGGER raise_fails ON book_writer_took_over")
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    assert_eq!(retaken.load(Ordering::SeqCst), 1, "taken again once");
    assert_eq!(kept(&mut admin, "control").1, 60);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// Group 0's own row is the control head in every database it raises, the
/// one the record places `control` in or not (M2 3.3): left below the
/// token, each look would read it as a raise the failover lost, and take
/// the seat again without end.
#[test]
fn group_zeros_row_is_raised_where_the_record_places_control_elsewhere() {
    let component = "bor-identity-control";
    let (url, migrated) = isolated();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .retaking_as(component);
    let retaken = retakes(component, 60);
    let mut by = taken(41);
    by.items = vec![meridian_changes::assignment::ItemToken {
        item: "control".into(),
        assigned: meridian_changes::assignment::Assigned {
            writer_group: 0,
            database: Some(1),
            moving_to: None,
            token: at(41),
            closed_sequence: None,
            item_epoch: None,
        },
    }];
    assert_eq!(store.take_over(&by).unwrap(), 41);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    assert_eq!(retaken.load(Ordering::SeqCst), 0, "nothing taken again");
}
