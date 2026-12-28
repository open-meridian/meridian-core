//! M2 4.2 step 5; I7: a move never lowers the sequence its partition's last
//! move closed at. A database that lost its end since is no source of
//! another move: closed where it stands, it would be served short, and the
//! record would no longer say that anything is missing.

use super::*;
use meridian_changes::moves::points;

/// The record's row of `partition` still names `group` and the close
/// `closed`, no move of it under way.
fn still_closed_at(record: &Scratch, partition: &str, group: u32, closed: u64) {
    let row = now(record, partition);
    assert_eq!(
        (row.writer_group, row.closed_sequence, row.moving_to),
        (group, Some(closed), None),
        "the record's close is lowered or its move left"
    );
}

fn says_both(words: &str, closed: u64, holds: i64) {
    for said in [
        format!("closed at sequence {closed}"),
        format!("holds it through {holds}"),
    ] {
        assert!(words.contains(&said), "{said} not said: {words}");
    }
}

/// Case C2 with one more move before it: the one database's tail lost with
/// two moves in it, so its head reads open at an older sequence, naming
/// group 1, and the record places the partition in group 1 at the close.
/// Its sweep has named it.
fn short_and_named(tag: &str) -> (Scratch, [Arc<PostgresStore>; 2], Scratch, String, u64, i64) {
    let (url, stores, record, partition, closed, left) =
        moved_within_one_database_then_lost(tag, "open");
    losing(&url)
        .execute(
            "UPDATE book_partition_head SET writer_group = 1 WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
    (url, stores, record, partition, closed, left)
}

/// Moved by hand to another group. Before, the record's close became the
/// sequence the database was left at, and the partition was served there.
#[test]
fn a_partition_short_of_its_close_is_not_moved_by_hand() {
    let (url, stores, record, partition, closed, left) = short_and_named("bor_lower_hand");
    let was = head(&url, &partition);
    let ran = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&partition, 0, &Asked::default());
    still_closed_at(&record, &partition, 1, closed);
    says_both(
        &ran.expect_err("moved short of its close").to_string(),
        closed,
        left,
    );
    assert_eq!(head(&url, &partition), was, "let go of or opened");
}

/// The same with no person in it: the sweep moves a partition toward the
/// group the count places it in.
#[test]
fn a_partition_short_of_its_close_is_not_moved_by_the_count() {
    let (url, stores, record, partition, closed, _) = short_and_named("bor_lower_count");
    let was = head(&url, &partition);
    let bus = Bus::single(
        "bor-lower-test",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    );
    let mover = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ended = meridian_bor::partition_moves::rebalance(&bus, stores[0].as_ref(), &mover);
    still_closed_at(&record, &partition, 1, closed);
    assert_eq!(head(&url, &partition), was, "let go of or opened");
    assert!(
        !ended
            .iter()
            .any(|ended| matches!(ended, Ended::Moved(moved) if moved.partition == partition)),
        "{ended:?}"
    );
}

/// A source let go short of the close under a move the record holds
/// `moving`: undone, never finished there, and named. Before, its switch
/// closed it short.
#[test]
fn a_move_whose_source_let_go_short_of_the_close_is_not_finished() {
    let (url, stores, record, partition, closed, left) =
        moved_within_one_database_then_lost("bor_lower_finish", "let-go");
    let read = now(&record, &partition);
    let intent = assignment::Change::Intent {
        read,
        to: (0, 0),
        why: "a test's move back".into(),
    };
    assignment::set(
        &Default::default(),
        &opener(&record),
        &item(&partition),
        &intent,
        &mover_of(&record),
    )
    .unwrap();
    let ended = mover_over(
        vec![Arc::clone(&stores[0])],
        stores[0].groups(),
        &record,
        taken_by(&record, "bor-0-next"),
    )
    .finish_or_undo();
    still_closed_at(&record, &partition, 1, closed);
    assert!(ended.is_empty(), "{ended:?}");
    assert_eq!(head(&url, &partition).3, "let-go", "opened short");
    says_both(
        &stores[0].serves(&partition).expect_err("held unserved"),
        closed,
        left,
    );
}

/// A partition open in database 1, its source let go whole in database 0.
pub(super) fn open_across(tag: &str) -> MovedAcross {
    let moved = moved_across(tag, 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved
}

/// `partition` in `url` back at the entry before its last, its head open.
pub(super) fn end_lost(url: &str, partition: &str) -> i64 {
    let (left, digest) = tail_lost(url, partition);
    losing(url)
        .execute(
            "UPDATE book_partition_head SET sequence = $2, last_digest = $3 WHERE partition = $1",
            &[&partition, &left, &digest],
        )
        .unwrap();
    left
}

impl MovedAcross {
    /// Moved back to group 0, in database 0, by a mover of its own.
    pub(super) fn moved_back(&self) -> meridian_bor::store::Result<Ended> {
        mover_over(
            self.stores.clone(),
            self.stores[0].groups(),
            &self.record,
            taken_by(&self.record, "bor-0-back"),
        )
        .run(&self.partition, 0, &Asked::default())
    }

    /// Database 0 still holds the partition whole at the close, let go,
    /// its accounts with it; and the next sweep copies it to database 1
    /// again, where it is served.
    fn whole_and_served_again(&self) {
        still_closed_at(&self.record, &self.partition, 1, self.closed);
        let source = self.stores[0].tip(&self.partition).unwrap().expect("one");
        assert_eq!(
            (source.head, source.held, source.let_go),
            (self.closed, self.closed, true),
            "the whole copy lowered: {source:?}"
        );
        assert!(
            self.accounts(0).contains(&self.account),
            "the whole copy's accounts let go"
        );
        self.served_again();
    }
}

/// Two databases, the target's copy lost once open, and the partition moved
/// back before the sweep. Before, the whole copy's head was lowered to what
/// the target was left with, and the partition was served by neither.
#[test]
fn a_partition_is_not_moved_back_over_the_one_whole_copy_of_it() {
    let moved = open_across("bor_lower_back");
    let left = end_lost(&moved.urls[1], &moved.partition);
    let ran = moved.moved_back();
    says_both(
        &ran.expect_err("moved short of its close").to_string(),
        moved.closed,
        left,
    );
    moved.whole_and_served_again();
}

/// The end lost after the move's intent, so only the look under the hold
/// can find it: aborted in the record, nothing let go.
#[test]
fn a_source_that_loses_its_end_after_the_intent_is_not_let_go() {
    let moved = open_across("bor_lower_hold");
    let url = moved.urls[1].to_string();
    points::arm(
        "book.move.intended",
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            end_lost(&url, partition);
            Ok(())
        }),
    );
    let ran = moved.moved_back();
    points::disarm("book.move.intended", &moved.partition);
    assert!(ran.is_err(), "moved short of its close: {ran:?}");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open");
    moved.whole_and_served_again();
}

/// The mover stopped after its intent, and the end lost then: the move is
/// undone, and the copy it was to be made over is kept, the one whole one.
/// Before, the undone move let its accounts go.
#[test]
fn a_move_undone_from_a_source_that_lost_its_end_keeps_the_whole_copy() {
    let moved = open_across("bor_lower_undone");
    points::arm(
        "book.move.intended",
        &moved.partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let ran = moved.moved_back();
    points::disarm("book.move.intended", &moved.partition);
    assert!(ran.is_err(), "{ran:?}");
    assert!(now(&moved.record, &moved.partition).moving_to.is_some());
    end_lost(&moved.urls[1], &moved.partition);
    moved.sweep("bor-0-undoes");
    moved.whole_and_served_again();
}

/// A let-go head that holds more than a move closes at is another copy's,
/// further on: never pointed back. The source, which never moved and lost
/// its end, stays open where it is. Before, it let go and nothing opened.
#[test]
fn a_let_go_head_that_holds_more_is_not_lowered_by_a_copy() {
    let (urls, stores, record) = seated_two_databases("bor_lower_point");
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    for _ in 0..2 {
        super::super::super::seats::act_once(stores[0].as_ref(), &account).expect("written");
    }
    let whole = stores[0].tip(&partition).unwrap().expect("a head");
    stores[1]
        .copy_partition_from(&stores[0], &partition, 0)
        .unwrap();
    losing(&urls[1])
        .execute(
            "INSERT INTO book_partition_head (partition, sequence, epoch, origin, writer_group,
                                              state, last_digest)
             VALUES ($1, $2, 0, 'a test', 1, 'let-go', $3)
             ON CONFLICT (partition) DO UPDATE SET sequence = EXCLUDED.sequence,
                state = EXCLUDED.state, last_digest = EXCLUDED.last_digest,
                writer_group = EXCLUDED.writer_group",
            &[&partition, &(whole.head as i64), &whole.head_digest],
        )
        .unwrap();
    end_lost(&urls[0], &partition);
    let ran = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    )
    .run(&partition, 1, &Asked::default());
    let kept = stores[1].tip(&partition).unwrap().expect("a head");
    assert_eq!((kept.head, kept.let_go), (whole.head, true), "lowered");
    assert!(ran.is_err(), "{ran:?}");
    assert_eq!(head(&urls[0], &partition).3, "open", "let go of");
    let row = now(&record, &partition);
    assert_eq!((row.writer_group, row.moving_to), (0, None));
}
