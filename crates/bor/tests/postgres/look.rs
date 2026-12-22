//! A writer group's look at its database's timeline (M2 4.6), where the
//! head it reads keeps no identity: a partition moved into a group past the
//! first, or made for it, and now the first it owns there. What the group
//! last knew of the database is then in its other heads, or in what this
//! process last settled on: never taken for a first sight of it.

use super::*;
use meridian_changes::timeline::Timeline;
use meridian_changes::token::Token;

pub(super) const ANOTHER: &str = "another/00000001";

/// Writer group 1 of two over one database of eight partitions, its seat
/// taken at epoch 41 and re-taken as `component`: a session beside it, and
/// its partitions, the first it owns first.
pub(super) fn group_one(
    component: &'static str,
) -> (Scratch, PostgresStore, postgres::Client, Vec<String>) {
    let (url, migrated) = isolated();
    migrated.make_partitions(8).unwrap();
    drop(migrated);
    let store = PostgresStore::connect(&url, 2)
        .unwrap()
        .with_groups(Groups::new(1, 2).unwrap())
        .with_partitions(8)
        .retaking_as(component);
    store.pin_owners().unwrap();
    let by = meridian_changes::TookOver {
        token: Some(Token {
            generation: 1,
            epoch: 41,
        }),
        ..meridian_changes::TookOver::unnamed("a test's take")
    };
    assert_eq!(store.take_over(&by).unwrap(), 41);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let owned: Vec<String> = admin
        .query(
            "SELECT partition FROM book_partition_head WHERE writer_group = 1 ORDER BY partition",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(owned.len() > 1, "{owned:?}");
    (url, store, admin, owned)
}

/// `partition`'s head made to keep `identity`.
fn keeps(admin: &mut postgres::Client, partition: &str, identity: &str) {
    let set = admin
        .execute(
            "UPDATE book_partition_head SET database_identity = $2 WHERE partition = $1",
            &[&partition, &identity],
        )
        .unwrap();
    assert_eq!(set, 1, "{partition}");
}

/// The identity `partition`'s head keeps, and its epoch.
pub(super) fn kept(admin: &mut postgres::Client, partition: &str) -> (String, i64) {
    let row = admin
        .query_one(
            "SELECT database_identity, epoch FROM book_partition_head WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// Finding A (M2 4.6): a partition moved into group 1 is opened with no
/// identity kept, and sorts before the one the group's look had kept it
/// on. The database fails over before the next look: that look is on a new
/// timeline, raises every head the group owns there, and the group writes
/// on under the raise. Before, it read the head moved in as the first
/// sight of the database, raised nothing, and wrote on at its old token
/// over what the failover lost. With no failover it is that first sight,
/// and nothing is raised.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_new_timeline_after_a_partition_moved_in_first_raises_the_groups_heads() {
    let h = blocking(two_databases);
    let first = "P0".to_string();
    assert_eq!(meridian_changes::groups::owner(&first, 2), 1);
    let accounts = accounts_in("ACC-LOOK-A", &first, 1, &h.one.0, h.one.1.as_ref()).await;
    let own = h.one.1.database(1).clone();
    let admin = || postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
    // Away, and the look keeps the identity on the next head it owns.
    let (ended, _) = blocking(|| moved_counting_opens(&h, &first, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::First);
    // In again, opened by group 1's writer.
    let (ended, _) = blocking(|| moved_counting_opens(&h, &first, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    let anchored: String = blocking(|| {
        admin()
            .query_one(
                "SELECT partition FROM book_partition_head
                  WHERE database_identity <> '' AND partition <> 'control'",
                &[],
            )
            .unwrap()
            .get(0)
    });
    assert!(first < anchored, "{first} sorts before {anchored}");
    let (none, token) = blocking(|| kept(&mut admin(), &first));
    assert_eq!(none, "", "opened with no identity kept");
    let seat = Store::epoch(own.as_ref());
    assert!(token as u64 > seat, "held at its item's own token");
    // No failover: the first sight of it, nothing raised.
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::First);
    assert_eq!(Store::epoch(own.as_ref()), seat);
    // The failover, before that look.
    blocking(|| {
        keeps(&mut admin(), &first, "");
        keeps(&mut admin(), &anchored, ANOTHER);
    });
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    let Timeline::Moved(raised) = looked else {
        panic!("a new timeline read as {looked:?}");
    };
    assert!(raised > token as u64, "above every token held");
    blocking(|| {
        for partition in [&first, &anchored] {
            assert_eq!(
                kept(&mut admin(), partition).1,
                raised as i64,
                "{partition}"
            );
        }
    });
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::Same);
    write_once(&h.one.0, &accounts[0], 3).await.unwrap();
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop((own, h)));
}

/// Finding A where no other head of the group keeps an identity: what this
/// process last settled on says the timeline is new. Nothing met before,
/// the look is the first sight of it.
#[test]
fn a_head_with_no_identity_is_on_a_new_timeline_where_this_writer_settled_on_another() {
    let (_url, store, mut admin, owned) = group_one("bor-look-test-watch");
    {
        let _alone = store.timeline_watch().alone();
        store.timeline_watch().settled(ANOTHER);
    }
    meridian_changes::seat::retake_through(
        "bor-look-test-watch",
        Arc::new(|_: &meridian_changes::TookOver, held: u64| {
            assert_eq!(held, 41);
            Ok(Token {
                generation: 1,
                epoch: 60,
            }
            .into())
        }),
    );
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Moved(60));
    for partition in &owned {
        assert_eq!(kept(&mut admin, partition).1, 60, "{partition}");
    }
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
}

/// The look decides before its transaction, to take the seat again through
/// the record, and again inside it: what it decided the first time stands,
/// though the head that said so moved away or was brought up meanwhile.
/// Otherwise the seat is re-taken, nothing raised, and the timeline settled.
#[test]
fn a_seat_taken_again_raises_whatever_moved_before_the_looks_transaction() {
    let component = "bor-look-test-between";
    let (url, store, mut admin, owned) = group_one(component);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    let (now, _) = kept(&mut admin, &owned[0]);
    let (first, second) = (owned[0].clone(), owned[1].clone());
    // What happens between the two: the head that kept the older identity
    // keeps none; or the first moves away, the second on this timeline.
    let between = [
        format!(
            "UPDATE book_partition_head SET database_identity = '' WHERE partition = '{second}'"
        ),
        format!(
            "UPDATE book_partition_head SET database_identity = '{now}' WHERE partition = '{second}';
             UPDATE book_partition_head SET writer_group = 0 WHERE partition = '{first}'"
        ),
    ];
    for (n, sql) in between.into_iter().enumerate() {
        let raised = 60 + n as u64;
        keeps(&mut admin, &first, "");
        keeps(&mut admin, &second, ANOTHER);
        let (url, said) = (url.to_string(), sql.clone());
        meridian_changes::seat::retake_through(
            component,
            Arc::new(move |_: &meridian_changes::TookOver, _: u64| {
                postgres::Client::connect(&url, postgres::NoTls)
                    .unwrap()
                    .batch_execute(&said)
                    .unwrap();
                Ok(Token {
                    generation: 1,
                    epoch: raised,
                }
                .into())
            }),
        );
        assert_eq!(
            store.follow_timeline().unwrap(),
            Timeline::Moved(raised),
            "{sql}"
        );
        assert_eq!(kept(&mut admin, &second).1, raised as i64, "{sql}");
    }
}

/// The partition a look read as its group's moved away before the look
/// held it, on a timeline this writer has met and not settled: it hands out
/// no connection to write the group's other partitions at their old token,
/// refused to be asked again. The next look reads the group's next head.
#[test]
fn a_look_whose_partition_moved_away_on_a_new_timeline_answers_nothing_settled() {
    let (_url, store, mut admin, owned) = group_one("bor-look-test-away");
    assert_eq!(store.follow_timeline().unwrap(), Timeline::First);
    admin
        .execute(
            "UPDATE book_partition_head SET writer_group = 0 WHERE partition = $1",
            &[&owned[0]],
        )
        .unwrap();
    // No new timeline met: looked at again at the next look, as before.
    assert_eq!(
        store.follow_timeline_from(&owned[0]).unwrap(),
        Timeline::Same
    );
    store.timeline_watch().opened(ANOTHER);
    let looked = store.follow_timeline_from(&owned[0]);
    assert!(
        matches!(looked, Err(StoreError::Unavailable(_))),
        "{looked:?}"
    );
    assert!(store.timeline_watch().moved(), "not settled");
}

/// Finding H: a partition never written, moved into group 1 at its item's
/// own token, is this writer's by that token, as at any head it holds. All
/// the group owns there, it is what the look reads, and the timeline is
/// settled. Before, it was read at the seat's epoch as another's to name,
/// and the look ended with nothing kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_never_written_moved_in_alone_settles_the_timeline() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 5);
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    let own = h.one.1.database(1).clone();
    let (looked, (identity, epoch)) = blocking(|| {
        let opened = own.open_from_record(&partition).unwrap();
        assert!(opened.is_some_and(|epoch| epoch > Store::epoch(own.as_ref())));
        let tip = own.tip(&partition).unwrap().unwrap();
        assert_eq!((tip.head, tip.let_go), (0, false), "never written, open");
        let mut admin = postgres::Client::connect(&h.urls[1], postgres::NoTls).unwrap();
        // All group 1 owns there.
        admin
            .execute(
                "UPDATE book_partition_head SET writer_group = 0
                  WHERE partition NOT IN ('control', $1)",
                &[&partition],
            )
            .unwrap();
        let looked = Store::follow_timeline(own.as_ref()).unwrap();
        (looked, kept(&mut admin, &partition))
    });
    assert_eq!(looked, Timeline::First);
    assert!(!identity.is_empty(), "the identity kept");
    assert!(epoch as u64 > Store::epoch(own.as_ref()), "nothing raised");
    blocking(move || drop((own, h)));
}
