//! A write held in the database its account leaves, through the whole of
//! the account's move to another of its group's databases (M2 4.2, steps 2
//! to 5; 4.5, "the record is read on a member's cache miss").

use super::*;

/// The tries of one held act, as a test orders them: the first thread to
/// reach the point is the act's, and while `shut` its next try waits.
#[derive(Default)]
struct Tries {
    by: Option<std::thread::ThreadId>,
    made: u32,
    shut: bool,
    waiting: bool,
}

/// M2 4.2 ("between steps 2 and 4 the item has no writer: writes are held
/// up to `moves.holdSeconds`"; step 5, a write the source held is answered
/// from where the account went) and 4.5 (the record's row wins; it is read
/// on a member's miss): a write held in the database its account closed
/// in, none of its tries made while the move switches, opens in another of
/// the group's databases and lets the account go where it left. Its next
/// try finds no row of the account there and nothing of it in that
/// store's view: the record names where it is, and the write is written
/// there. Before, that try took the account for one never placed and the
/// write was refused "not placed in a partition yet: its owner label was
/// not read", to be asked again in five seconds, inside the hold: by luck
/// of the tries' timing (one in a run of the suite, 2026-12-29), which
/// this test's point holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_held_where_its_account_is_let_go_by_its_moves_settle_is_written_where_it_went() {
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let h = blocking({
        let placed = [(to.clone(), 1)];
        move || databases_placing(2, None, &placed)
    });
    let account = accounts_in("ACC-HELD-SETTLED", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let tries = Arc::new((
        std::sync::Mutex::new(Tries::default()),
        std::sync::Condvar::new(),
    ));
    let point = "book.act.tried";
    meridian_changes::moves::points::arm(point, &account, {
        let tries = Arc::clone(&tries);
        Arc::new(move |_| {
            let (held, told) = &*tries;
            let mut held = held.lock().unwrap();
            let me = std::thread::current().id();
            if *held.by.get_or_insert(me) != me {
                // The move's own open of the account: never held.
                return Ok(());
            }
            held.made += 1;
            // Never past the test's own end, should it fail meanwhile.
            let until = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while held.shut && std::time::Instant::now() < until {
                held.waiting = true;
                told.notify_all();
                held = told
                    .wait_timeout(held, std::time::Duration::from_millis(100))
                    .unwrap()
                    .0;
            }
            told.notify_all();
            Ok(())
        })
    });
    let write = {
        let (bus, account) = (h.zero.0.clone(), account.clone());
        tokio::spawn(async move {
            write_within(
                &bus,
                &account,
                "held through its move's settle",
                std::time::Duration::from_secs(5),
            )
            .await
        })
    };
    // Held once at least, between the close and the switch; then its next
    // try waits at the point.
    let waits = blocking(|| {
        let (held, told) = &*tries;
        let within = std::time::Duration::from_secs(4);
        let (mut held, _) = told
            .wait_timeout_while(held.lock().unwrap(), within, |held| held.made < 2)
            .unwrap();
        held.shut = true;
        let (held, _) = told
            .wait_timeout_while(held, within, |held| !held.waiting)
            .unwrap();
        held.waiting
    });
    assert!(
        waits,
        "held between its close and its switch, its next try waiting"
    );
    let switched = moved_by_request(&h, 0, &account, &to).await;
    assert!(
        switched.is_ok(),
        "switched, opened and settled: {switched:?}"
    );
    let left = blocking(|| book_row(&h.urls[0], &account));
    assert_eq!(
        left, None,
        "let go in the database it left, before the write's next try"
    );
    {
        let (held, told) = &*tries;
        held.lock().unwrap().shut = false;
        told.notify_all();
    }
    let written = write.await.unwrap();
    meridian_changes::moves::points::disarm(point, &account);
    assert!(
        written.is_ok(),
        "written where the account went, not refused as never placed: {written:?}"
    );
    assert!(blocking(|| opened_in(&h, &account, &to)), "opened in {to}");
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(to.as_str()),
        "the record's row names the target"
    );
    let rows = blocking(|| [0, 1].map(|d| book_row(&h.urls[d], &account)));
    assert_eq!(
        rows,
        [None, Some(to.clone())],
        "one row of the account, in the database it went to"
    );
    blocking(move || drop(h));
}
