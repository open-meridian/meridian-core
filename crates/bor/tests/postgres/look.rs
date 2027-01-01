//! A writer group's look at its database's timeline (M2 4.6) where the
//! heads it owns there change: a partition moved into a group past the
//! first, or made for it, or moved away. No head says what the group knew
//! the database by: the token's own identity does.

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
    // Away, and a look with another head the first it owns.
    let (ended, _) = blocking(|| moved_counting_opens(&h, &first, 0));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.zero.0, &accounts[0], 1).await.unwrap();
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::Same);
    // In again, opened by group 1's writer.
    let (ended, _) = blocking(|| moved_counting_opens(&h, &first, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&h.one.0, &accounts[0], 2).await.unwrap();
    let (_, token) = blocking(|| kept(&mut admin(), &first));
    let seat = Store::epoch(own.as_ref());
    assert!(token as u64 > seat, "held at its item's own token");
    // No failover: nothing raised.
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::Same);
    assert_eq!(Store::epoch(own.as_ref()), seat);
    // The failover, before that look.
    own.known_by(ANOTHER);
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    let Timeline::Moved(raised) = looked else {
        panic!("a new timeline read as {looked:?}");
    };
    assert!(raised > token as u64, "above every token held");
    blocking(|| {
        assert_eq!(kept(&mut admin(), &first).1, raised as i64);
    });
    let looked = blocking(|| Store::follow_timeline(own.as_ref())).unwrap();
    assert_eq!(looked, Timeline::Same);
    write_once(&h.one.0, &accounts[0], 3).await.unwrap();
    assert!(!meridian_changes::fenced_seen(), "no writer fenced");
    blocking(move || drop((own, h)));
}

/// The look decides before its transaction, to take the seat again through
/// the record, and again inside it: what it decided the first time stands,
/// though the head that said so moved away or was brought up meanwhile.
/// Otherwise the seat is re-taken, nothing raised, and the timeline settled.
#[test]
fn a_seat_taken_again_raises_whatever_moved_before_the_looks_transaction() {
    let component = "bor-look-test-between";
    let (url, store, mut admin, owned) = group_one(component);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    let (first, second) = (owned[0].clone(), owned[1].clone());
    // What happens between the two: nothing; or the first moves away.
    let between = [
        "SELECT 1".to_string(),
        format!("UPDATE book_partition_head SET writer_group = 0 WHERE partition = '{first}'"),
    ];
    for (n, sql) in between.into_iter().enumerate() {
        let raised = 60 + n as u64;
        store.known_by(ANOTHER);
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

/// A partition of the group's moved away, then a new timeline whose re-take
/// the record does not answer: nothing raised, nothing settled, and no
/// connection handed out to write the group's other partitions at their old
/// token, refused to be asked again.
#[test]
fn a_look_not_answered_on_a_new_timeline_hands_out_no_connection() {
    let component = "bor-look-test-away";
    let (_url, store, mut admin, owned) = group_one(component);
    admin
        .execute(
            "UPDATE book_partition_head SET writer_group = 0 WHERE partition = $1",
            &[&owned[0]],
        )
        .unwrap();
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| Err("the record is silent".to_string())),
    );
    store.known_by(ANOTHER);
    assert!(matches!(
        store.follow_timeline().unwrap(),
        Timeline::NotRetaken(_)
    ));
    assert!(store.timeline_watch().moved(), "not settled");
    let refused = store.head_epoch();
    assert!(
        matches!(refused, Err(StoreError::Unavailable(_))),
        "{refused:?}"
    );
    assert_eq!(kept(&mut admin, &owned[1]).1, 41, "nothing raised");
}

/// A request meets the new timeline with less time left than a record 300 ms
/// slow takes to answer the seat's take again and each read before its
/// raise: once begun, the take is raised all the same. Before, the reads
/// ended with the request, and the seat was taken and not raised.
#[test]
fn a_seat_taken_again_for_a_request_is_raised_past_the_requests_deadline() {
    const SLOW: std::time::Duration = std::time::Duration::from_millis(300);
    let component = "bor-look-test-late";
    let (_url, store, mut admin, owned) = group_one(component);
    assert_eq!(store.follow_timeline().unwrap(), Timeline::Same);
    let record = Scratch::ownership_record(&url(), &unique("look_late").replace('-', "_"));
    let at = record.to_string();
    let slow = move || {
        std::thread::sleep(SLOW);
        postgres::Client::connect(&at, postgres::NoTls).map_err(|failed| failed.to_string())
    };
    store.places_through_record(Arc::new(slow), Arc::new(|| None));
    meridian_changes::seat::retake_through(
        component,
        Arc::new(|_: &meridian_changes::TookOver, _: u64| {
            std::thread::sleep(SLOW);
            Ok(Token {
                generation: 1,
                epoch: 60,
            }
            .into())
        }),
    );
    store.known_by(ANOTHER);
    store.timeline_watch().unsettled();
    let ends = std::time::Instant::now() + 2 * SLOW;
    let asked = meridian_bus::read_after::within_deadline(Some(ends), || store.head_epoch());
    assert_eq!(kept(&mut admin, &owned[0]).1, 60, "raised: {asked:?}");
    assert!(!store.timeline_watch().moved(), "settled: {asked:?}");
}

/// Finding H: a partition never written, moved into group 1 at its item's
/// own token, is this writer's by that token, as at any head it holds. All
/// the group owns there, the look still finds the timeline this writer's
/// own. Before, it was read at the seat's epoch as another's to name.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_never_written_moved_in_alone_settles_the_timeline() {
    let h = blocking(two_databases);
    let partition = partition_of(0, 5);
    let (ended, _) = blocking(|| moved_counting_opens(&h, &partition, 1));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    let own = h.one.1.database(1).clone();
    let (looked, (_, epoch)) = blocking(|| {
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
    assert_eq!(looked, Timeline::Same);
    assert!(epoch as u64 > Store::epoch(own.as_ref()), "nothing raised");
    blocking(move || drop((own, h)));
}

/// A group further on than at home in two more databases, the first of
/// them not read: the second is looked at all the same. Its new timeline
/// raises its epoch there in that look and is answered, for the books held
/// to be dropped; with nothing found, the first's failure is. Before, the
/// second was not looked at while the first failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_database_not_read_does_not_keep_a_later_one_from_its_look() {
    let urls = blocking(super::moves::three_databases);
    let admin = |d: usize| postgres::Client::connect(&urls[d], postgres::NoTls).unwrap();
    let mine: Vec<String> = (0..8)
        .map(meridian_bor::store::partition_named)
        .filter(|partition| meridian_changes::groups::owner(partition, 3) == 0)
        .take(2)
        .collect();
    let member = blocking(|| super::moves::member_of_three(0, &urls));
    for (d, partition) in mine.iter().enumerate() {
        blocking(|| {
            let ahead = "UPDATE book_partition_head SET sequence = 5 WHERE partition = $1";
            assert_eq!(admin(d + 1).execute(ahead, &[partition]).unwrap(), 1);
        });
    }
    blocking(|| member.adopt()).unwrap();
    let look = || blocking(|| member.follow_timeline());
    look().unwrap();
    assert_eq!(look().unwrap(), Timeline::Same);
    let renamed = |from: &str, to: &str| {
        blocking(|| admin(1).batch_execute(&format!("ALTER TABLE {from} RENAME TO {to}"))).unwrap();
    };
    renamed("book_partition_head", "book_partition_head_away");
    member.database(2).known_by(ANOTHER);
    let looked = look();
    let there = blocking(|| Store::follow_timeline(member.database(2).as_ref())).unwrap();
    assert_eq!(there, Timeline::Same, "looked at already: {looked:?}");
    assert!(matches!(looked, Ok(Timeline::Moved(_))), "{looked:?}");
    look().expect_err("the database not read");
    renamed("book_partition_head_away", "book_partition_head");
    assert_eq!(look().unwrap(), Timeline::Same);
    blocking(move || drop((member, urls)));
}
