//! M2 4.2, Crashes; I8: a move's source whose let-go a failover lost, back
//! open once the target is open too. The sweep lets it go where all it
//! holds is in the partition the record names; any other head open beside
//! that one is a mismatch, held and named, and never written.

use meridian_changes::moves::points;

use super::*;

/// Moved from database 0 and opened in database 1 by its writer, whose
/// store is answered, with a third database; database 0's head then open
/// again, as before its let-go.
pub(super) fn source_back_open(tag: &str) -> (MovedAcross, Arc<PostgresStore>) {
    let moved = moved_across(tag, 3);
    let by = super::super::moved_in::take_of(&moved.record, 1, "bor-1-next");
    let urls: Vec<&str> = moved.urls.iter().map(|url| &**url).collect();
    let (store, opened) =
        super::super::moved_in::open_asked_once_raised(&urls, &moved.record, &moved.partition, &by);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    moved.set(
        0,
        "state = 'open', writer_group = 0, generation = 1, copy_whole = false",
    );
    (moved, store)
}

impl MovedAcross {
    /// An account placed in database 0 alone, in the partition.
    fn placed_since(&self) -> String {
        let placed = format!("{}-SINCE", self.account);
        losing(&self.urls[0])
            .execute(
                "INSERT INTO book_account
                 SELECT (jsonb_populate_record(a, jsonb_build_object('account_id', $2::text))).*
                   FROM book_account a WHERE account_id = $1",
                &[&self.account, &placed],
            )
            .unwrap();
        placed
    }

    /// One sweep holds the partition in database 0 and 1, for `why`, and
    /// changes no head and no account; nor does a sweep after it, which
    /// serves it at no moment before it holds it anew.
    fn stray_held(&self, why: &str) {
        let before = self.heads();
        self.sweep("bor-0-next");
        assert_eq!(self.heads(), before, "changed");
        let said = |d: usize| {
            let served = self.stores[d].serves(&self.partition);
            served.map_or_else(|held| held.to_string(), |_| "not held".into())
        };
        for d in [0, 1] {
            let words = said(d);
            for part in [&self.partition, "until it is reconciled", why] {
                assert!(words.contains(part), "{part} not said: {words}");
            }
        }
        let served = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (seen, of) = (Arc::clone(&served), self.partition.clone());
        let stores = self.stores.clone();
        points::arm(
            "book.look.stray",
            &self.partition,
            Arc::new(move |_: &str| -> Result<(), String> {
                let held = [0, 1].map(|d: usize| stores[d].serves(&of).is_err());
                seen.lock().unwrap().push(held);
                Ok(())
            }),
        );
        self.sweep("bor-0-later");
        points::disarm("book.look.stray", &self.partition);
        assert_eq!(*served.lock().unwrap(), vec![[true, true]], "served since");
        assert_eq!(self.heads(), before, "changed by the sweep after");
        assert!(said(1).contains(why), "{}", said(1));
        // Nor is it moved, by hand or by the count.
        let ran = mover_by(self, "bor-0-hand").run(&self.partition, 0, &Asked::default());
        assert!(ran.is_err(), "moved: {ran:?}");
        assert_eq!(self.heads(), before, "changed by a move by hand");
    }
}

#[test]
fn a_source_back_open_once_its_target_is_open_is_let_go() {
    let (moved, store) = source_back_open("bor_stray");
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
    let (row, target) = (
        now(&moved.record, &moved.partition),
        head(&moved.urls[1], &moved.partition),
    );
    moved.sweep("bor-0-next");
    let source = moved.stores[0].tip(&moved.partition).unwrap().expect("one");
    assert_eq!(
        (source.let_go, source.head, source.writer_group),
        (true, moved.closed, Some(1)),
        "{source:?}"
    );
    assert!(!source.whole, "what is left there is an earlier stay's");
    assert_eq!(head(&moved.urls[1], &moved.partition), target);
    assert_eq!(now(&moved.record, &moved.partition), row, "the record");
    for store in &moved.stores {
        store.serves(&moved.partition).expect("not held");
    }
}

/// A later move within its database, whose open is still owed: before, the
/// source back open, behind that move's close, kept it held for good.
#[test]
fn a_source_let_go_again_keeps_no_later_move_held() {
    let (moved, store) = source_back_open("bor_stray_later");
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("written");
    moved.sweep("bor-0-next");
    let closed = moved.stores[1].tip(&moved.partition).unwrap().expect("one");
    assert!(closed.head > moved.closed);
    super::back_open::in_record(&moved, &format!("closed_sequence = {}", closed.head));
    moved.set(1, "state = 'let-go', copy_whole = true");
    moved.sweep("bor-0-later");
    moved.stores[1].serves(&moved.partition).expect("not held");
    let (store, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    super::super::seats::act_once(store.as_ref(), &moved.account).expect("served");
}

/// A partition closed at 0 writes no entry: its source back open is one that
/// still places its accounts.
#[test]
fn a_source_back_open_at_0_is_let_go() {
    let moved = super::unheld::moved_at_zero("bor_stray_zero");
    moved.set(
        0,
        "state = 'open', writer_group = 0, generation = 1, copy_whole = false",
    );
    moved.sweep("bor-0-next");
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "let-go");
}

#[test]
fn a_head_open_past_the_close_beside_the_one_the_record_names_is_held() {
    let (moved, _) = source_back_open("bor_stray_past");
    moved.set(0, "sequence = sequence + 1");
    moved.stray_held("past its last move's close");
}

#[test]
fn a_head_open_beside_the_one_the_record_names_that_differs_is_held() {
    let (moved, _) = source_back_open("bor_stray_differs");
    moved.set(0, "last_digest = '\\x00'");
    moved.stray_held("the two differ there");
}

/// An account placed there since it came back open writes no entry, and is
/// in no other database.
#[test]
fn a_source_back_open_that_places_an_account_the_target_does_not_is_held() {
    let (moved, _) = source_back_open("bor_stray_places");
    let placed = moved.placed_since();
    moved.stray_held(&placed);
}

/// The record read for such an account, its session refused for a right the
/// mover's login lacks: an answer, and the partitions after it are swept.
#[test]
fn a_stray_whose_accounts_are_refused_for_a_right_ends_no_sweep() {
    use meridian_changes::scratch::refusing::WORDS;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    let (moved, _) = source_back_open("bor_stray_right");
    moved.placed_since();
    // The sessions opened since the stray's head was looked at: the second
    // reads its accounts, the first its row again.
    let since = Arc::new(AtomicUsize::new(usize::MAX));
    points::arm("book.look.stray", &moved.partition, {
        let since = Arc::clone(&since);
        Arc::new(move |_: &str| -> Result<(), String> {
            since.store(0, SeqCst);
            Ok(())
        })
    });
    let (record, opened) = (moved.record.to_string(), Arc::clone(&since));
    let open = move || {
        let counted = |n: usize| n.checked_add(1);
        match opened.fetch_update(SeqCst, SeqCst, counted) {
            Ok(1) => Err(WORDS.to_string()),
            _ => postgres::Client::connect(&record, postgres::NoTls).map_err(|e| e.to_string()),
        }
    };
    let after = super::super::group_zeros(&moved.record, 1);
    assert!(after > moved.partition, "swept after it");
    let let_go = "UPDATE book_partition_head SET state = 'let-go' WHERE partition = $1";
    let mut first = losing(&moved.urls[0]);
    assert_eq!(first.execute(let_go, &[&after]).unwrap(), 1);
    let by = taken_by(&moved.record, "bor-0-next");
    super::not_known::mover_opened_by(&moved, Arc::new(open), by).finish_or_undo();
    points::disarm("book.look.stray", &moved.partition);
    assert!(since.load(SeqCst) >= 2, "never refused");
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "open", "let go");
    assert_eq!(head(&moved.urls[0], &after).3, "open", "{after} not swept");
}

/// A third database that does not answer keeps nothing from the source.
#[test]
fn a_source_back_open_is_let_go_beside_a_silent_database() {
    let (moved, _) = source_back_open("bor_stray_silent");
    losing(&moved.urls[2])
        .batch_execute("ALTER TABLE book_partition_head RENAME TO head_away")
        .unwrap();
    moved.sweep("bor-0-next");
    let state = head(&moved.urls[0], &moved.partition).3;
    losing(&moved.urls[2])
        .batch_execute("ALTER TABLE head_away RENAME TO book_partition_head")
        .unwrap();
    assert_eq!(state, "let-go");
}

/// The copy the record names let go and whole at the close, its open lost,
/// and an earlier move's source back open below that close: the one the
/// record names is opened by its own mover, then the other is let go.
#[test]
fn a_whole_copy_is_opened_before_an_older_head_open_below_it_is_let_go() {
    let (moved, _) = source_back_open("bor_stray_below");
    moved.set(0, "state = 'let-go'");
    let ran = moved.moved_back();
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    moved.set(0, "state = 'let-go', copy_whole = true");
    super::lower::end_lost(&moved.urls[1], &moved.partition);
    moved.set(1, "state = 'open', copy_whole = false");
    moved.sweep("bor-0-next");
    let state = |d: usize| head(&moved.urls[d], &moved.partition).3;
    assert_eq!((state(0), state(1)), ("open".into(), "let-go".into()));
    let served = moved.stores[0].serves(&moved.partition);
    assert!(served.is_ok(), "{served:?}");
}
