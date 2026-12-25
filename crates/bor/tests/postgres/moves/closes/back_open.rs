//! M2 4.2 step 5, 4.6 (DL 2026-12-23, "PR 1a-moves, the hold on an `open`
//! row"): a move switched, its target let go and whole, and its source back
//! open where a failover lost its let-go. The next sweep finishes it where
//! all eight conditions hold; where any one does not, both stay as they are,
//! held and named. The lake's are the same.

use meridian_changes::moves::points;

use super::*;

/// `moved`, from database 0 to group 1 in database 1 and not opened there,
/// with a third database, its source open again as a writer's take left it.
pub(super) fn beside(moved: MovedAcross) -> MovedAcross {
    moved.set(0, "state = 'open', writer_group = 0, generation = 1");
    moved
}

/// What a sweep changes: each database's head and its accounts.
pub(super) type Heads = Vec<(Option<(i64, String, i32, i64)>, Vec<String>)>;

impl MovedAcross {
    pub(super) fn set(&self, d: usize, what: &str) {
        let set = format!("UPDATE book_partition_head SET {what} WHERE partition = $1");
        let mut client = losing(&self.urls[d]);
        assert_eq!(client.execute(&set, &[&self.partition]).unwrap(), 1);
    }

    pub(super) fn heads(&self) -> Heads {
        let head = |url: &Scratch| {
            losing(url)
                .query_opt(
                    "SELECT sequence, state, generation, epoch FROM book_partition_head
                      WHERE partition = $1",
                    &[&self.partition],
                )
                .unwrap()
                .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        };
        let of = |(d, url)| (head(url), self.accounts(d));
        self.urls.iter().enumerate().map(of).collect()
    }

    /// One sweep changes no head and no account; what it says of the
    /// partition in database 1 is answered.
    fn not_finished(&self) -> String {
        let before = self.heads();
        self.sweep("bor-0-next");
        assert_eq!(self.heads(), before, "a head changed");
        let words = self.said(1);
        self.whole_sweep("bor-0-next");
        assert_eq!(self.heads(), before, "a head changed by the count's moves");
        words
    }

    /// The control group's whole sweep with several groups: what each item
    /// is owed, then the moves by the count.
    fn whole_sweep(&self, holder: &str) {
        let bus = meridian_bus::Bus::single(
            "bor-whole-sweep",
            Arc::new(meridian_bus::MemoryBackend::new()),
            Arc::new(meridian_clock::SystemClock),
        );
        let mover = mover_over(
            self.stores.clone(),
            self.stores[0].groups(),
            &self.record,
            taken_by(&self.record, holder),
        );
        meridian_bor::partition_moves::rebalance(&bus, self.stores[0].as_ref(), &mover);
    }

    fn said(&self, d: usize) -> String {
        let served = self.stores[d].serves(&self.partition);
        served.map_or_else(|held| held.to_string(), |_| "not held".into())
    }

    /// Held by one sweep in database 0 and database 1, for `why`.
    fn stays_held(&self, why: &str) {
        let words = self.not_finished();
        for said in ["book database 1", "until it is reconciled", why] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
        assert_eq!(self.said(0), words, "the source's side");
        // Nor does its own writer's process open a head that is not the copy.
        let copy = self.stores[1].tip(&self.partition).unwrap().expect("one");
        let row = now(&self.record, &self.partition);
        if !copy.whole || row.closed_sequence != Some(copy.head) {
            let before = self.heads();
            let (store, opened) = self.open_asked();
            assert!(opened.is_err(), "opened by its writer: {opened:?}");
            let written = super::super::super::seats::act_once(store.as_ref(), &self.account);
            assert!(written.is_err(), "written: {written:?}");
            assert_eq!(self.heads(), before, "a head changed");
        }
    }

    /// One sweep lets the source go at the close, the record as it was, and
    /// group 1's writer opens the partition with the source's digest and its
    /// accounts.
    fn is_finished(&self) {
        let row = now(&self.record, &self.partition);
        self.sweep("bor-0-next");
        assert_eq!(now(&self.record, &self.partition), row, "the record");
        let source = self.stores[0].tip(&self.partition).unwrap().expect("one");
        assert_eq!(
            (source.let_go, source.head),
            (true, self.closed),
            "{}",
            self.said(1)
        );
        let (store, opened) = self.open_asked();
        assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
        let target = store.tip(&self.partition).unwrap().expect("a head");
        assert_eq!(
            (target.let_go, target.head, &target.head_digest),
            (false, self.closed, &source.head_digest)
        );
        assert!(self.accounts(1).contains(&self.account));
    }
}

pub(super) fn in_record(moved: &MovedAcross, what: &str) {
    let set = format!("UPDATE ownership_assignment SET {what} WHERE store = 'bor' AND item = $1");
    let mut client = losing(&moved.record);
    assert_eq!(client.execute(&set, &[&moved.partition]).unwrap(), 1);
}

#[test]
fn a_move_whose_source_is_back_open_at_its_close_is_finished() {
    beside(moved_across("bor_beside", 3)).is_finished();
}

/// An account placed writes no entry: a partition that holds nothing else
/// closes at 0, and its source back open is one that places it.
#[test]
fn a_move_closed_at_0_whose_source_is_back_open_is_finished() {
    let moved = super::unheld::moved_at_zero("bor_beside_zero");
    // Its writer's open of the target lost with the failover.
    moved.set(1, "state = 'let-go'");
    beside(moved).is_finished();
}

/// An account placed at the source since it came back open: no entry says
/// so, and the finish brings it to the target.
#[test]
fn an_account_placed_at_a_source_back_open_goes_with_the_finish() {
    let moved = beside(moved_across("bor_beside_placed", 3));
    let url = &moved.urls[0];
    let placed = format!("{}-SINCE", moved.account);
    losing(url)
        .execute(
            "INSERT INTO book_account
             SELECT (jsonb_populate_record(a, jsonb_build_object('account_id', $2::text))).*
               FROM book_account a WHERE account_id = $1",
            &[&moved.account, &placed],
        )
        .unwrap();
    moved.is_finished();
    assert!(moved.accounts(1).contains(&placed), "left behind");
}

/// The mover stopped once the source is let go again: both let go, which
/// the partition's writer opens.
#[test]
fn a_finish_stopped_after_its_let_go_is_opened() {
    let moved = beside(moved_across("bor_beside_stop", 3));
    points::arm(
        "book.switch.let-go",
        &moved.partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    moved.sweep("bor-0-stops");
    points::disarm("book.switch.let-go", &moved.partition);
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go");
    moved.is_finished();
}

/// A finish that ends before the let-go leaves the copy marked whole and its
/// accounts there: the next sweep finishes it.
#[test]
fn a_finish_that_ends_before_its_let_go_is_made_again() {
    let moved = beside(moved_across("bor_beside_ends", 3));
    points::arm(
        "book.switch.copied",
        &moved.partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    moved.sweep("bor-0-stops");
    points::disarm("book.switch.copied", &moved.partition);
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "open");
    assert!(moved.accounts(1).contains(&moved.account), "let go");
    moved.is_finished();
}

/// A finish runs within its move's bound, as the move did: its copy takes
/// longer than an open may, and its source is let go. Before, the source's
/// session was ended as it waited, at every sweep.
#[test]
fn a_finish_takes_as_long_as_its_move_may() {
    let moved = beside(moved_across("bor_beside_slow", 3));
    let mover = Mover::new(
        moved.stores.clone(),
        moved.stores[0].groups(),
        Settings {
            switch: std::time::Duration::from_secs(10),
            ..Default::default()
        },
        Arc::new(meridian_clock::SystemClock),
    )
    .through_record(
        opener(&moved.record),
        fixed(taken_by(&moved.record, "bor-0-slow")),
    );
    points::arm(
        "book.look.point-to",
        &moved.partition,
        Arc::new(|_: &str| -> Result<(), String> {
            std::thread::sleep(std::time::Duration::from_millis(1_500));
            Ok(())
        }),
    );
    mover.finish_or_undo();
    points::disarm("book.look.point-to", &moved.partition);
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go");
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
}

/// 1: a row with no close, as one a release before the close was kept
/// switched.
#[test]
fn not_finished_where_the_record_keeps_no_close() {
    let moved = beside(moved_across("bor_beside_1", 3));
    in_record(&moved, "closed_sequence = NULL");
    moved.stays_held("the record holds no close");
}

/// 2: at the close, and not known to hold what the move copied.
#[test]
fn not_finished_where_the_copy_is_not_known_whole() {
    let moved = beside(moved_across("bor_beside_2", 3));
    moved.set(1, "copy_whole = false");
    moved.stays_held("is not let go and whole");
}

/// 3: open in two other databases, each whole at the close: finished from
/// the one the record says its last move came from, and the other judged by
/// the sweep after, as an earlier move's.
#[test]
fn finished_from_its_source_where_two_other_databases_hold_it_open() {
    let moved = beside(moved_across("bor_beside_3_known", 3));
    moved.also_let_go_in(2);
    moved.set(2, "state = 'open', generation = 1, epoch = 1");
    moved.sweep("bor-0-next");
    assert_eq!(
        head(&moved.urls[2], &moved.partition).3,
        "open",
        "judged first"
    );
    moved.is_finished();
    moved.sweep("bor-0-later");
    assert_eq!(head(&moved.urls[2], &moved.partition).3, "let-go");
    assert_eq!(head(&moved.urls[1], &moved.partition).3, "open");
}

/// The same where the record does not say which: a seed raised its row since.
#[test]
fn not_finished_where_two_other_databases_hold_it_open() {
    let moved = beside(moved_across("bor_beside_3", 3));
    moved.also_let_go_in(2);
    moved.set(2, "state = 'open', generation = 1, epoch = 1");
    in_record(&moved, "epoch = epoch + 1");
    moved.stays_held("more than one other database holds it open");
    assert!(moved
        .said(1)
        .contains("book database 0 and book database 2"));
}

/// 3: open short of the close, its end lost too.
#[test]
fn not_finished_where_the_source_is_short_of_the_close() {
    let moved = beside(moved_across("bor_beside_3_short", 3));
    super::lower::end_lost(&moved.urls[0], &moved.partition);
    moved.stays_held("not at its last move's close");
}

/// 3, under the source's own lock: written to between the look and the
/// let-go. Nothing is let go, and the copy is not brought past the close.
#[test]
fn not_finished_where_a_write_lands_on_the_source_after_the_look() {
    let moved = beside(moved_across("bor_beside_3_landed", 3));
    let (url, of) = (moved.urls[0].to_string(), moved.partition.clone());
    points::arm(
        "book.again.read",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let landed =
                "UPDATE book_partition_head SET sequence = sequence + 1 WHERE partition = $1";
            losing(&url).execute(landed, &[&of]).unwrap();
            Ok(())
        }),
    );
    moved.sweep("bor-0-next");
    points::disarm("book.again.read", &moved.partition);
    let (source, target) = (
        moved.stores[0].tip(&moved.partition).unwrap().unwrap(),
        moved.stores[1].tip(&moved.partition).unwrap().unwrap(),
    );
    assert_eq!((source.let_go, source.head), (false, moved.closed + 1));
    assert_eq!((target.let_go, target.head), (true, moved.closed));
    assert!(target.whole, "the copy's mark");
}

/// 4: a head opened by a switch the record lost: above the item's own
/// epoch, and below the one its group's seat was taken at since, which the
/// token carries.
#[test]
fn not_finished_from_a_head_a_lost_switch_opened() {
    let moved = beside(moved_across("bor_beside_4", 3));
    let own = now(&moved.record, &moved.partition).item_epoch;
    let take = |by: &str| {
        let by = super::super::moved_in::take_of(&moved.record, 1, by);
        by.token.expect("a token").epoch
    };
    let lost = take("bor-1-since");
    take("bor-1-later");
    let row = now(&moved.record, &moved.partition);
    assert_eq!(row.item_epoch, own, "a take raised the item's own");
    assert!(
        own < Some(lost) && lost < row.token.epoch,
        "{lost}: {row:?}"
    );
    moved.set(0, &format!("epoch = {lost}"));
    moved.stays_held("opened by a change the record lost");
}

/// 4: a record that does not answer the item's own epoch yet.
#[test]
fn not_finished_where_the_record_does_not_answer_the_items_own_epoch() {
    let moved = beside(moved_across("bor_beside_4_before", 3));
    losing(&moved.record)
        .batch_execute(meridian_changes::scratch::BEFORE_ITEM_EPOCH)
        .unwrap();
    moved.stays_held("configuration migration 0046");
}

/// One sweep of `moved`, its database `d` silent once the sweep has listed
/// the partitions; answers when it fell silent.
fn swept_with_silent(moved: &MovedAcross, d: usize) -> std::time::Instant {
    let url = moved.urls[d].to_string();
    let silent = Arc::new(std::sync::Mutex::new(None));
    let kept = Arc::clone(&silent);
    points::arm(
        "book.owed.asked",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            let mut client = losing(&url);
            client
                .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
                .unwrap();
            *kept.lock().unwrap() = Some((client, std::time::Instant::now()));
            Ok(())
        }),
    );
    moved.sweep("bor-0-next");
    points::disarm("book.owed.asked", &moved.partition);
    let (_client, since) = silent.lock().unwrap().take().expect("the sweep asked");
    since
}

/// Its last move left a database the store does not reach, as the record says
/// it: not opened on what the others answer.
#[test]
fn not_opened_where_its_last_move_left_a_database_not_reached() {
    let moved = beside(moved_across("bor_beside_5_unreached", 3));
    losing(&moved.record)
        .batch_execute(
            "ALTER FUNCTION ownership_item_last_switch(text, text) RENAME TO as_it_was;
             CREATE FUNCTION ownership_item_last_switch(store text, item text)
                RETURNS TABLE (was text, became text) LANGUAGE sql AS
                $$ SELECT replace(w.was, '/0@', '/7@'), w.became FROM as_it_was($1, $2) w $$;",
        )
        .unwrap();
    let before = moved.heads();
    moved.sweep("bor-0-next");
    assert_eq!(moved.heads(), before, "opened");
    let words = moved.said(1);
    assert!(words.contains("book database 7"), "{words}");
}

/// 7: a third database that holds it past the close and answers late, within
/// the time it has, once the others have: not opened, whether the source is
/// back open or not.
#[test]
fn not_opened_where_a_third_database_past_the_close_answers_late() {
    for back_open in [true, false] {
        let mut moved = moved_across("bor_beside_7_late", 3);
        if back_open {
            moved = beside(moved);
        }
        moved.also_let_go_in(2);
        moved.set(2, "sequence = sequence + 1");
        let before = moved.heads();
        let url = moved.urls[2].to_string();
        points::arm(
            "book.owed.asked",
            &moved.partition,
            Arc::new(move |_: &str| -> Result<(), String> {
                let mut client = losing(&url);
                client
                    .batch_execute("BEGIN; LOCK TABLE book_partition_head IN ACCESS EXCLUSIVE MODE")
                    .unwrap();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(350));
                    drop(client);
                });
                Ok(())
            }),
        );
        moved.sweep("bor-0-next");
        points::disarm("book.owed.asked", &moved.partition);
        assert_eq!(moved.heads(), before, "a head changed");
        let words = moved.said(1);
        for said in [
            "book database 2 holds it through",
            "no command settles this yet",
        ] {
            assert!(words.contains(said), "{said} not said: {words}");
        }
    }
}

/// 5: the source does not answer.
#[test]
fn not_finished_where_a_database_does_not_answer() {
    let moved = beside(moved_across("bor_beside_5", 3));
    let before = moved.heads();
    swept_with_silent(&moved, 0);
    assert_eq!(moved.heads(), before, "a head changed");
    let words = moved.said(1);
    assert!(
        words.contains("book database 0 did not answer"),
        "the silent one is not named: {words}"
    );
    // It answers again: the next sweep finishes the move.
    moved.is_finished();
}

/// 5: a third database does not answer, and has nothing to do with the move.
#[test]
fn finished_where_a_third_database_does_not_answer() {
    use meridian_changes::as_read::ANSWERS_WITHIN;
    let moved = beside(moved_across("bor_beside_5_third", 3));
    let decided = Arc::new(std::sync::Mutex::new(None));
    let at = Arc::clone(&decided);
    points::arm(
        "book.again.read",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            at.lock().unwrap().get_or_insert(std::time::Instant::now());
            Ok(())
        }),
    );
    let asked = swept_with_silent(&moved, 2);
    points::disarm("book.again.read", &moved.partition);
    let decided = decided.lock().unwrap().expect("the move is finished");
    // One bound for the one that is silent, not one for each asked.
    let waited = decided - asked;
    assert!(waited >= ANSWERS_WITHIN, "not waited for: {waited:?}");
    assert!(waited < 2 * ANSWERS_WITHIN, "waited {waited:?}");
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go");
    moved.is_finished();
}

/// The copy whose source kept its let-go, a third database silent: not held,
/// and its writer opens it.
#[test]
fn a_copy_is_opened_where_a_third_database_does_not_answer() {
    let moved = moved_across("bor_beside_none_third", 3);
    swept_with_silent(&moved, 2);
    assert_eq!(moved.said(1), "not held");
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
}

/// 7: the source itself written on since it came back open, a third database
/// silent: found, and nothing opened over it.
#[test]
fn not_finished_where_the_source_was_written_on_beside_a_silent_database() {
    let moved = beside(moved_across("bor_beside_7_source", 3));
    moved.set(0, "sequence = sequence + 1");
    let before = moved.heads();
    swept_with_silent(&moved, 2);
    assert_eq!(moved.heads(), before, "a head changed");
    let words = moved.said(1);
    assert!(
        words.contains("book database 0 holds it through"),
        "{words}"
    );
}

/// A move within one database, switched and its open not made: the sweep
/// opens it, a third database silent. It has no other to ask.
#[test]
fn a_move_within_one_database_waits_for_no_other() {
    let moved = written_in_the_first("bor_beside_within", 3);
    moved.set(0, "state = 'let-go', copy_whole = true, writer_group = 1");
    in_record(&moved, "closed_sequence = 2");
    losing(&moved.urls[2])
        .batch_execute("ALTER TABLE book_partition_head RENAME TO head_away")
        .unwrap();
    moved.sweep("bor-0-next");
    let state = head(&moved.urls[0], &moved.partition).3;
    losing(&moved.urls[2])
        .batch_execute("ALTER TABLE head_away RENAME TO book_partition_head")
        .unwrap();
    assert_eq!(state, "open");
}

/// 6: the two hold other entries at the same close: held on their heads
/// alone, nothing copied to compare them again at each sweep.
#[test]
fn not_finished_where_the_two_differ_at_the_close() {
    let moved = beside(moved_across("bor_beside_6", 3));
    moved.set(0, "last_digest = '\\x00'");
    let copies = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let copied = Arc::clone(&copies);
    points::arm(
        "book.copy.accounts",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            copied.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }),
    );
    moved.stays_held("the two differ at its last move's close");
    points::disarm("book.copy.accounts", &moved.partition);
    assert_eq!(
        copies.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "copied"
    );
}

/// 7: let go past the close in a third database: written there by a move
/// the record does not hold.
#[test]
fn not_finished_where_a_third_database_holds_it_past_the_close() {
    let moved = beside(moved_across("bor_beside_7", 3));
    moved.also_let_go_in(2);
    moved.set(2, "sequence = sequence + 1");
    moved.stays_held("book database 2 holds it through");
}

/// 8: the source's head as a restore stamped it, its epoch 0.
#[test]
fn not_finished_from_a_head_a_restore_stamped() {
    let moved = beside(moved_across("bor_beside_8", 3));
    moved.set(0, "epoch = 0");
    moved.stays_held("not settled across a restore or a raise");
}

/// 8: the generation raised since the source was opened.
#[test]
fn not_finished_from_a_head_of_the_generation_before() {
    let moved = beside(moved_across("bor_beside_8_raised", 3));
    raised(&moved.record);
    moved.stays_held("not settled across a restore or a raise");
}

/// The copy again (4.2 step 5), its target's head gone: in the CTO's second
/// state, a third database's head let go past the close by a move the record
/// lost. Copied from the source, what was written there would be stranded.
#[test]
fn not_copied_again_where_a_third_database_holds_it_past_the_close() {
    let moved = beside(moved_across("bor_again_7", 3));
    moved.also_let_go_in(2);
    moved.set(2, "sequence = sequence + 1");
    moved.head_gone();
    let words = moved.not_finished();
    assert!(
        words.contains("book database 2 holds it through"),
        "{words}"
    );
}

/// The same act, from an open head a restore stamped, and from one of the
/// generation before.
#[test]
fn not_copied_again_from_a_head_of_no_known_opening() {
    for stamped in [true, false] {
        let moved = beside(moved_across("bor_again_8", 3));
        moved.head_gone();
        if stamped {
            moved.set(0, "epoch = 0");
        } else {
            raised(&moved.record);
        }
        let words = moved.not_finished();
        let why = "not settled across a restore or a raise";
        assert!(words.contains(why), "{stamped}: {words}");
    }
}

impl MovedAcross {
    /// Database 1 restored to before the copy: neither its accounts nor its
    /// head of the partition.
    fn head_gone(&self) {
        self.accounts_lost();
        let gone = "DELETE FROM book_partition_head WHERE partition = $1";
        losing(&self.urls[1])
            .execute(gone, &[&self.partition])
            .unwrap();
    }
}
