//! A write held in the database its account leaves, through the whole of
//! the account's move to another of its group's databases (M2 4.2, steps 2
//! to 5; 4.5, "the record is read on a member's cache miss").

use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_changes::moves::points;
use meridian_changes::scratch::silence::Silence;

/// The tries of one held act, as a test orders them: the first thread to
/// reach the point is the act's, and while `shut` its next try waits.
#[derive(Default)]
struct Tries {
    by: Option<std::thread::ThreadId>,
    made: u32,
    shut: bool,
    waiting: bool,
}

/// The point a test arms at each try of an act.
const TRIED: &str = "book.act.tried";

/// How long a test waits for a try it expects.
const TRIED_WITHIN: std::time::Duration = std::time::Duration::from_secs(4);

/// One account's held act, its tries a test's to shut and to let go.
struct Held {
    account: String,
    tries: Arc<(std::sync::Mutex<Tries>, std::sync::Condvar)>,
}

impl Held {
    /// Armed for the first act on `account` to reach the point.
    fn armed(account: &str) -> Held {
        let tries = Arc::new((
            std::sync::Mutex::new(Tries::default()),
            std::sync::Condvar::new(),
        ));
        points::arm(TRIED, account, {
            let tries = Arc::clone(&tries);
            Arc::new(move |_| {
                let (held, told) = &*tries;
                let mut held = held.lock().unwrap();
                let me = std::thread::current().id();
                if *held.by.get_or_insert(me) != me {
                    // A move's own act on the account: never held.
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
        Held {
            account: account.to_string(),
            tries,
        }
    }

    /// Held once at least, then shut: whether its next try waits at the
    /// point.
    fn shut(&self) -> bool {
        let (held, told) = &*self.tries;
        let (mut held, _) = told
            .wait_timeout_while(held.lock().unwrap(), TRIED_WITHIN, |held| held.made < 2)
            .unwrap();
        held.shut = true;
        let (held, _) = told
            .wait_timeout_while(held, TRIED_WITHIN, |held| !held.waiting)
            .unwrap();
        held.waiting
    }

    /// Its waiting try let go, and those after it: how many it had made.
    fn let_go(&self) -> u32 {
        let (held, told) = &*self.tries;
        let mut held = held.lock().unwrap();
        held.shut = false;
        told.notify_all();
        held.made
    }

    /// Whether it tried again after its `made`-th try: that one was held.
    fn tried_after(&self, made: u32) -> bool {
        let (held, told) = &*self.tries;
        let (held, _) = told
            .wait_timeout_while(held.lock().unwrap(), TRIED_WITHIN, |held| held.made <= made)
            .unwrap();
        held.made > made
    }

    fn disarm(&self) {
        points::disarm(TRIED, &self.account);
    }
}

/// One write of `account` through group 0's member, its caller waiting five
/// seconds and asking no more than the one re-route ([`asker::once`]): a
/// refusal with a retry-after is the test's to read, never asked again
/// unheld.
fn written_once(
    h: &TwoDatabases,
    account: &str,
    reason: &'static str,
) -> tokio::task::JoinHandle<Result<(), String>> {
    let (bus, account) = (h.zero.0.clone(), account.to_string());
    tokio::spawn(asker::once(async move {
        let within = std::time::Duration::from_secs(5);
        write_within(&bus, &account, reason, within).await
    }))
}

/// Every entry of `account` with `reason`, in whichever of `h`'s databases:
/// the database and the partition of each.
fn entries_with(h: &TwoDatabases, account: &str, reason: &str) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    for (d, url) in h.urls.iter().enumerate() {
        let rows = postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .query(
                "SELECT partition, meta FROM book_entry WHERE account_id = $1",
                &[&account],
            )
            .unwrap();
        for row in rows {
            let meta = EntryMeta::decode(row.get::<_, &[u8]>(1)).unwrap();
            if meta.reason == reason {
                found.push((d, row.get(0)));
            }
        }
    }
    found
}

/// A move of `account` to `to`, asked of group 0's member, its mover
/// stopped after the switch in the record and before the open: whether it
/// stopped.
async fn stopped_after_its_switch(h: &TwoDatabases, account: &str, to: &str) -> bool {
    let point = "book.account.switched";
    points::arm(
        point,
        account,
        Arc::new(|_| Err("its mover stopped".to_string())),
    );
    let stopped = asker::once(moved_by_request(h, 0, account, to)).await;
    points::disarm(point, account);
    stopped.is_err()
}

/// One pass of the control group's sweep over `h`'s two databases, for the
/// closes committed before `before_ns`: how many opens it made.
fn swept(h: &TwoDatabases, before_ns: i64) -> usize {
    let databases: Vec<_> = (0..2).map(|d| h.zero.1.database(d).clone()).collect();
    meridian_bor::moves::finish_opens(&h.zero.0, h.zero.1.as_ref(), &databases, before_ns)
}

/// M2 4.2 ("between steps 2 and 4 the item has no writer: writes are held
/// up to `moves.holdSeconds`"; step 5, a write the source held is answered
/// from where the account went) and 4.5 (the record's row wins; it is read
/// on a member's miss): a write held in the database its account closed
/// in, none of its tries made while the move switches, opens in another of
/// the group's databases and lets the account go where it left. Its next
/// try finds no row of the account there and nothing of it in that
/// store's view: the record names where it is, and the write is written
/// there, once. Before, that try took the account for one never placed and
/// the write was refused "not placed in a partition yet: its owner label
/// was not read", to be asked again in five seconds, inside the hold: by
/// luck of the tries' timing (one in a run of the suite, 2026-12-29), which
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
    let tries = Held::armed(&account);
    let reason = "held through its move's settle";
    let write = written_once(&h, &account, reason);
    // Held once at least, between the close and the switch; then its next
    // try waits at the point.
    assert!(
        blocking(|| tries.shut()),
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
    tries.let_go();
    let written = write.await.unwrap();
    tries.disarm();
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
    assert_eq!(
        blocking(|| entries_with(&h, &account, reason)),
        [(1, to.clone())],
        "written once, in the partition it went to"
    );
    blocking(move || drop(h));
}

/// M2 section 5 rule 8 ("no answer is never read as 'no row'"; T12) on
/// that same miss: the control database falls silent after the move's
/// settle and before the held write's next try. That try finds no row of
/// the account where it left and asks the record, which does not answer:
/// the write is refused, to be asked again, naming the control database,
/// and nothing is written. Before, the record's silence was dropped and
/// the write refused as an account "not placed in a partition yet: its
/// owner label was not read" -- the answer for an account never placed.
#[test]
fn a_write_held_where_its_account_is_let_go_is_refused_naming_the_control_database_while_the_record_is_silent(
) {
    silent::run(held_beside_a_silent_record());
}

async fn held_beside_a_silent_record() -> Result<(), String> {
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let control = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let (control, placed) = (Arc::clone(&control), [(to.clone(), 1)]);
        move || {
            databases_reached(2, None, &placed, &|d, url| match d {
                2 => control.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = silent::Swept::after(&h);
    let account = accounts_in("ACC-HELD-SILENT", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let tries = Held::armed(&account);
    let reason = "held, then the record silent";
    let write = written_once(&h, &account, reason);
    if !blocking(|| tries.shut()) {
        return Err("not held between its close and its switch, its next try waiting".into());
    }
    moved_by_request(&h, 0, &account, &to)
        .await
        .map_err(|failed| format!("not switched, opened and settled: {failed}"))?;
    if let Some(left) = blocking(|| book_row(&h.urls[0], &account)) {
        return Err(format!("not let go in the database it left: {left}"));
    }
    control.falls();
    tries.let_go();
    let answered = write.await.unwrap();
    tries.disarm();
    let mut faults = Vec::new();
    match &answered {
        Err(refused)
            if refused.contains("control database")
                && !refused.contains("not placed")
                && !refused.contains("owner label") => {}
        _ => faults.push(format!(
            "not refused naming the control database: {answered:?}"
        )),
    }
    // Past the stores, by the databases themselves: the record's is not
    // silent to the test.
    let rows = blocking(|| [0, 1].map(|d| book_row(&h.urls[d], &account)));
    if rows != [None, Some(to.clone())] {
        faults.push(format!("its rows changed: {rows:?}"));
    }
    let entries = blocking(|| entries_with(&h, &account, reason));
    if !entries.is_empty() {
        faults.push(format!("a write refused was written: {entries:?}"));
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// M5 5.3 ("the record names it as the item's owner and its head is not
/// open yet: it holds the request until its head opens") and M2 4.2 step
/// 5, on that same miss: the account comes back. Its move to another of
/// the group's databases switched, opened and settled, it closes where it
/// went toward the partition it left, and the record is switched, that
/// open not made. The held write's next try finds no row and no view
/// where the record names the account again, by a move. It is held for
/// that open, and written in the partition the account came back to once
/// the sweep makes it, once. Before, the try was refused as an account
/// "not placed in a partition yet", to be asked again in five seconds,
/// inside the hold; with a view of the account the same state was held.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_held_where_its_account_is_let_go_is_held_for_its_open_where_the_account_came_back()
{
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let h = blocking({
        let placed = [(to.clone(), 1)];
        move || databases_placing(2, None, &placed)
    });
    let account = accounts_in("ACC-HELD-BACK", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let tries = Held::armed(&account);
    let reason = "held for its open where it came back";
    let write = written_once(&h, &account, reason);
    assert!(
        blocking(|| tries.shut()),
        "held between its close and its switch, its next try waiting"
    );
    let switched = moved_by_request(&h, 0, &account, &to).await;
    assert!(
        switched.is_ok(),
        "switched, opened and settled: {switched:?}"
    );
    assert!(
        stopped_after_its_switch(&h, &account, &from).await,
        "closed again toward {from} and switched, its mover stopped before the open"
    );
    assert_eq!(
        blocking(|| held_in(&h, &account)).as_deref(),
        Some(from.as_str()),
        "switched back in the record"
    );
    let rows = blocking(|| [0, 1].map(|d| book_row(&h.urls[d], &account)));
    assert_eq!(
        rows,
        [None, Some(from.clone())],
        "let go in the database it left; closed where it went, toward {from}, not opened"
    );
    let made = tries.let_go();
    if !blocking(|| tries.tried_after(made)) {
        let answered = write.await.unwrap();
        tries.disarm();
        panic!("held for its open in {from}, not answered before it: {answered:?}");
    }
    let opened = blocking(|| swept(&h, meridian_changes::now_ns() + 1_000_000_000));
    assert_eq!(opened, 1, "opened in {from}");
    let written = write.await.unwrap();
    tries.disarm();
    assert!(
        written.is_ok(),
        "written where the account came back, once it opened: {written:?}"
    );
    assert_eq!(
        blocking(|| book_row(&h.urls[0], &account)).as_deref(),
        Some(from.as_str()),
        "open in the database it came back to"
    );
    assert_eq!(
        blocking(|| entries_with(&h, &account, reason)),
        [(0, from.clone())],
        "written once, in the partition it came back to"
    );
    blocking(move || drop(h));
}

/// M2 4.5 (a member's view is a guess its act's batch corrects): an account
/// placed in one of its group's partitions written in another database, as
/// the member's own store learnt it, moves on within that other database.
/// The next act finds it where it went, and every view the member holds of
/// it is corrected. Before, that database's store alone was: the member asks
/// its own store's view first, so each later act began in the partition left
/// and took one batch more.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_followed_within_another_database_is_followed_in_every_view_of_its_member() {
    let (from, to) = (partition_of(0, 0), partition_of(0, 1));
    let h = blocking({
        let placed = [(from.clone(), 1), (to.clone(), 1)];
        move || databases_placing(2, None, &placed)
    });
    let account = accounts_in("ACC-FOLLOWED", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let views = || {
        blocking(|| [0, 1].map(|d| Store::partition_of(h.zero.1.database(d).as_ref(), &account)))
    };
    assert_eq!(views()[0].as_deref(), Some(from.as_str()), "learnt");
    let moved = moved_by_request(&h, 0, &account, &to).await;
    assert!(moved.is_ok(), "switched, opened and settled: {moved:?}");
    write_once(&h.zero.0, &account, 1).await.expect("written");
    let stale: Vec<_> = (views().into_iter().flatten())
        .filter(|view| *view != to)
        .collect();
    assert!(stale.is_empty(), "a view left where it was: {stale:?}");
    assert_eq!(
        blocking(|| h.zero.1.partition_of(&account)).as_deref(),
        Some(to.as_str()),
        "where the member's next act of it begins"
    );
    blocking(move || drop(h));
}

/// Where each of the member's two databases' stores holds `account` to be.
fn views(h: &TwoDatabases, account: &str) -> [Option<String>; 2] {
    [0, 1].map(|d| Store::partition_of(h.zero.1.database(d).as_ref(), account))
}

/// An account of writer group 0 written in `from`, and one of group 1's
/// partitions, `to`, in the databases numbered so.
async fn viewed(its: u32, beside: u32) -> (TwoDatabases, String, [String; 2]) {
    let (from, to) = (partition_of(0, 0), partition_of(1, 0));
    let h = blocking({
        let placed = [(from.clone(), its), (to.clone(), beside)];
        move || databases_placing(2, None, &placed)
    });
    let account = accounts_in("ACC-VIEWED", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    (h, account, [from, to])
}

/// The same of an account its member closes toward another group's
/// partition: every view the member holds names it once the close commits,
/// with no act of it after.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_closed_by_its_member_is_followed_in_every_view_of_it() {
    let (h, account, [from, to]) = viewed(1, 1).await;
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let views = blocking(|| views(&h, &account));
    assert_eq!(views, [Some(to.clone()), Some(to)]);
    blocking(move || drop(h));
}

/// And of one closed by another member, its row let go where it was: an act
/// answered from the close leaves no view where the account is no longer.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_found_closed_is_followed_in_every_view_of_its_member() {
    let (h, account, [from, to]) = viewed(1, 0).await;
    let moved = moved_by_request(&h, 0, &account, &to).await;
    assert!(moved.is_ok(), "switched, opened and settled: {moved:?}");
    let left = blocking(|| {
        for d in [0, 1] {
            // As a member that did not make the close still holds it.
            h.zero.1.database(d).learn_placement(&account, &from);
        }
        book_row(&h.urls[1], &account)
    });
    assert_eq!(left, None, "its row is where it was closed");
    let written = asker::once(write_once(&h.zero.0, &account, 1)).await;
    assert!(written.is_ok(), "re-routed once: {written:?}");
    let views = blocking(|| views(&h, &account));
    assert_eq!(views, [Some(to.clone()), Some(to)]);
    blocking(move || drop(h));
}

/// And of one back in its group's partition, which the member still holds to
/// be another group's: found before the act, in every view.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_back_with_its_group_is_followed_in_every_view_of_its_member() {
    let (h, account, [from, to]) = viewed(0, 1).await;
    let views = blocking(|| {
        for d in [0, 1] {
            h.zero.1.database(d).learn_placement(&account, &to);
        }
        super::super::seats::act_once(h.zero.1.as_ref(), &account).expect("written");
        views(&h, &account)
    });
    assert_eq!(views, [Some(from.clone()), Some(from)]);
    blocking(move || drop(h));
}

/// M2 4.2 step 5 and M5 5.3, the same miss by a partition's move: a write
/// held while its account's whole partition moves to the other writer
/// group's database, none of its tries made until the partition is open
/// there and its accounts are let go where they were. Its next try finds no
/// row and no view, and the record names the other group: answered "not the
/// owner", it is asked of that group's member once and written there, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_write_held_through_its_whole_partitions_move_to_another_group_is_written_there_once() {
    const SWITCHING: &str = "book.switch.committed";
    let h = Arc::new(blocking(two_databases));
    let partition = partition_of(0, 0);
    let account = accounts_in(
        "ACC-HELD-WHOLE",
        &partition,
        1,
        &h.zero.0,
        h.zero.1.as_ref(),
    )
    .await
    .remove(0);
    let ((reached, is_reached), (go_on, goes_on)) =
        (std::sync::mpsc::channel(), std::sync::mpsc::channel());
    let goes_on = std::sync::Mutex::new(goes_on);
    points::arm(
        SWITCHING,
        &partition,
        Arc::new(move |_| {
            let _ = reached.send(());
            // Never past the test's own end, should it fail meanwhile.
            let _ = (goes_on.lock().unwrap()).recv_timeout(std::time::Duration::from_secs(8));
            Ok(())
        }),
    );
    let moving = tokio::task::spawn_blocking({
        let (h, partition) = (Arc::clone(&h), partition.clone());
        move || {
            h.mover.begin(&partition);
            h.mover.run(&partition, 1, &Asked::default())
        }
    });
    blocking(|| is_reached.recv_timeout(TRIED_WITHIN)).expect("let go and not switched");
    let tries = Held::armed(&account);
    let reason = "held through its partition's move";
    let write = written_once(&h, &account, reason);
    assert!(
        blocking(|| tries.shut()),
        "held while its partition is let go, its next try waiting"
    );
    go_on.send(()).expect("the mover waits");
    let moved = moving.await.unwrap();
    points::disarm(SWITCHING, &partition);
    assert!(matches!(moved, Ok(Ended::Moved(..))), "{moved:?}");
    blocking(|| {
        followed_once(&h.one.1);
        h.mover.let_go_copies(&partition).expect("let go");
    });
    assert_eq!(
        blocking(|| book_row(&h.urls[0], &account)),
        None,
        "let go with its partition, before the write's next try"
    );
    tries.let_go();
    let written = write.await.unwrap();
    tries.disarm();
    assert!(
        written.is_ok(),
        "written by the group it went to: {written:?}"
    );
    assert_eq!(
        blocking(|| entries_with(&h, &account, reason)),
        [(1, partition.clone())],
        "written once, in the database it went to"
    );
    blocking(move || drop(h));
}
