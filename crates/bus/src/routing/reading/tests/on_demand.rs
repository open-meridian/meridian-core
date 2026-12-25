//! What a request asks of the map: an account looked up, the map read first.

use super::*;

const SECOND: Duration = Duration::from_secs(1);

/// The entry of `P1`, in group 1 at `epoch`, as an account's lookup is
/// answered it, the record at position 40.
fn held_in_p1(epoch: u64) -> ReadOwnerMapReply {
    let mut reply = page(40, 1, &[("P1", "g1", epoch, 30)], &SHAPES);
    reply.entries[0].store = "bor".into();
    reply.entries[0].read_segment = "r1".into();
    reply
}

/// The accounts looked up since the last look, each with its store.
fn looked_up(conductor: &Conductor) -> Vec<(String, String)> {
    let asked = std::mem::take(&mut *conductor.asked.lock().unwrap());
    asked
        .into_iter()
        .map(|(request, _)| (request.store, request.account_id))
        .collect()
}

fn of_the_book(accounts: &[&str]) -> Vec<(String, String)> {
    accounts
        .iter()
        .map(|account| ("bor".to_string(), account.to_string()))
        .collect()
}

/// Nothing of any lookup is left.
fn none_under_way(reader: &OwnerMapReader) -> bool {
    reader.lookups.0.lock().unwrap().is_empty()
}

/// The answer names the partition alone; its entry is taken as an entry is,
/// upward by token; and the position it was answered at is not one the map
/// was read to.
#[tokio::test]
async fn an_account_is_looked_up_as_the_name_of_its_partition() {
    let (reader, map, conductor) = having_read().await;
    let by = Deadline::after(SECOND);
    conductor.says(held_in_p1(4));
    let found = reader.look_up("bor", "ACC-1", &by).await.unwrap();
    assert_eq!(found.as_deref(), Some("P1"));
    assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1"]));
    let owner = map.item("bor", "P1").unwrap();
    assert_eq!((owner.token, owner.map_position), (Token::new(1, 4), 30));
    assert_eq!((&*owner.segment, &*owner.read_segment), ("g1", "r1"));
    assert_eq!(map.read_position(), at(5, 1), "as the listing left it");

    map.correct("bor", "P1", false, "g2", Token::new(1, 9), 50);
    conductor.says(held_in_p1(4));
    let found = reader.look_up("bor", "ACC-2", &by).await.unwrap();
    assert_eq!(found.as_deref(), Some("P1"));
    assert_eq!(map.item("bor", "P1").unwrap().segment, "g2");
    assert!(none_under_way(&reader));
}

/// An account the record places nowhere is told apart from one not learned:
/// refused, or answered by a record left behind, whose entry is not taken.
#[tokio::test]
async fn an_account_placed_nowhere_is_none_and_one_not_learned_is_why() {
    let (reader, map, conductor) = having_read().await;
    let by = Deadline::after(SECOND);
    conductor.says(page(40, 1, &[], &SHAPES));
    assert_eq!(reader.look_up("bor", "ACC-1", &by).await.unwrap(), None);
    conductor.answers(|| Err(refused(RefusalStatus::PermissionDenied)));
    let why = reader.look_up("bor", "ACC-1", &by).await.unwrap_err();
    assert!(matches!(*why, Unread::NotAnswered(_)), "{why}");

    conductor.says(page(6, 3, &[], &[]));
    reader.read().await.unwrap();
    conductor.says(held_in_p1(9));
    let why = reader.look_up("bor", "ACC-1", &by).await.unwrap_err();
    let behind = matches!(
        *why,
        Unread::Behind {
            held: 3,
            answered: 1
        }
    );
    assert!(behind, "{why}");
    assert_eq!(map.item("bor", "P1"), None);
    assert!(none_under_way(&reader));
}

/// Many misses of one account at once make one ask, answered or refused;
/// another account's is its own, and the next miss asks again.
#[tokio::test(start_paused = true)]
async fn many_misses_of_one_account_at_once_make_one_ask() {
    let (reader, _, conductor) = having_read().await;
    *conductor.takes.lock().unwrap() = SECOND / 2;
    let by = Deadline::after(SECOND * 9);
    let miss = |account| reader.look_up("bor", account, &by);
    conductor.says(held_in_p1(4));
    conductor.says(held_in_p1(4));
    let (one, two, other) = tokio::join!(miss("ACC-1"), miss("ACC-1"), miss("ACC-2"));
    for found in [one, two, other] {
        assert_eq!(found.unwrap().as_deref(), Some("P1"));
    }
    assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1", "ACC-2"]));

    conductor.answers(|| Err(refused(RefusalStatus::Unavailable)));
    let (one, two) = tokio::join!(miss("ACC-1"), miss("ACC-1"));
    assert!(one.is_err() && two.is_err());
    assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1"]));

    // Asked again, though one that waited has yet to take that answer.
    let _slow = reader.lookups.wait_for("bor", "ACC-1");
    for _ in 0..2 {
        conductor.says(held_in_p1(4));
        assert!(miss("ACC-1").await.unwrap().is_some());
        assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1"]));
    }
}

/// A lookup its request gave up on leaves nothing: no entry, no answer, and
/// no lookup under way. One that waited with it and has time left asks.
#[tokio::test(start_paused = true)]
async fn a_lookup_given_up_on_leaves_nothing_and_the_next_to_wait_asks() {
    let (reader, map, conductor) = having_read().await;
    *conductor.takes.lock().unwrap() = SECOND * 2;
    let start = meridian_clock::moment();
    let soon = Deadline::after(SECOND);
    let why = reader.look_up("bor", "ACC-1", &soon).await.unwrap_err();
    assert!(matches!(*why, Unread::GivenUp), "{why}");
    assert_eq!(
        meridian_clock::moment() - start,
        SECOND,
        "at the request's own deadline"
    );
    assert_eq!(map.item("bor", "P1"), None);
    assert!(none_under_way(&reader));
    assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1"]));

    conductor.says(held_in_p1(4));
    let (soon, later) = (Deadline::after(SECOND), Deadline::after(SECOND * 4));
    let (gave_up, found, joined) = tokio::join!(
        reader.look_up("bor", "ACC-1", &soon),
        reader.look_up("bor", "ACC-1", &later),
        async {
            meridian_clock::wait(SECOND * 2).await;
            reader.look_up("bor", "ACC-1", &later).await
        }
    );
    assert!(gave_up.is_err());
    for found in [found, joined] {
        assert_eq!(found.unwrap().as_deref(), Some("P1"));
    }
    assert_eq!(looked_up(&conductor), of_the_book(&["ACC-1", "ACC-1"]));
    assert!(none_under_way(&reader));
}

/// With no run under way one is made, and its end is waited for.
#[tokio::test]
async fn the_map_is_read_first_by_a_run_of_its_own() {
    let (reader, map, conductor) = having_read().await;
    conductor.says(page(9, 1, &[("a", "g2", 9, 9)], &SHAPES));
    assert!(reader.read_first(&Deadline::after(SECOND)).await);
    assert_eq!(conductor.asked(), [(5, 1), (9, 1)]);
    assert_eq!(map.item("lake", "a").unwrap().segment, "g2");
    conductor.answers(|| Err(refused(RefusalStatus::Unavailable)));
    assert!(!reader.read_first(&Deadline::after(SECOND)).await);
}

/// A run under way is joined, the timer's or another request's, whether it
/// is answered or not: never a second after it.
#[tokio::test(start_paused = true)]
async fn a_run_under_way_is_joined_and_no_second_is_made() {
    let (reader, map, conductor) = having_read().await;
    *conductor.takes.lock().unwrap() = SECOND / 4;
    let by = Deadline::after(SECOND * 9);
    let first = || reader.read_first(&by);
    conductor.says(page(9, 1, &[("a", "g2", 9, 9)], &SHAPES));
    let (timer, one, two) = tokio::join!(reader.read(), first(), first());
    assert!(timer.is_ok() && one && two);
    assert_eq!(conductor.asked(), [(5, 1), (9, 1)]);
    assert_eq!(map.item("lake", "a").unwrap().segment, "g2");

    conductor.answers(|| Err(refused(RefusalStatus::Unavailable)));
    let (timer, one, two) = tokio::join!(reader.read(), first(), first());
    assert!(timer.is_err() && !one && !two);
    assert_eq!(conductor.asked(), [(9, 1)]);
}

/// The wait ends at the request's deadline with the map as it was, and a
/// request that waited for its run makes one: a run given up on is none that
/// ended.
#[tokio::test(start_paused = true)]
async fn a_read_first_ends_at_its_deadline_and_the_next_to_wait_runs() {
    let (reader, map, conductor) = having_read().await;
    *conductor.takes.lock().unwrap() = SECOND * 2;
    let start = meridian_clock::moment();
    assert!(!reader.read_first(&Deadline::after(SECOND)).await);
    assert_eq!(meridian_clock::moment() - start, SECOND);
    assert_eq!((held(&map).len(), map.read_position()), (2, at(5, 1)));
    assert_eq!(conductor.asked(), [(5, 1)]);

    conductor.says(page(9, 1, &[("a", "g2", 9, 9)], &SHAPES));
    let [one, two, nine] = [1, 2, 9].map(|by| Deadline::after(SECOND * by));
    let (one, two, nine) = tokio::join!(
        reader.read_first(&one),
        reader.read_first(&two),
        reader.read_first(&nine)
    );
    assert_eq!((one, two, nine), (false, false, true));
    assert_eq!(conductor.asked(), [(5, 1), (5, 1), (5, 1), (9, 1)]);
    assert_eq!(map.item("lake", "a").unwrap().segment, "g2");
}
