//! An account's move between databases settled: the database it left lets
//! go of its rows, by where the ownership record names it (DL 2026-12-25
//! 03:48).

use super::*;
use meridian_changes::moves::points;

/// An account of group 0's moved to a partition of group 1's, asked of
/// group 0's member: the member, the request, and the row each database
/// holds of the account.
struct Moving {
    h: Arc<TwoDatabases>,
    bus: Arc<meridian_bus::Bus>,
    spread: Arc<meridian_bor::spread::Spread>,
    asked: MoveAccountRequest,
}

impl Moving {
    async fn begun(account: &str) -> Moving {
        let h = Arc::new(blocking(two_databases));
        let (bus, spread) = member_of(&h, 0);
        let account = accounts_in(account, &partition_of(0, 1), 1, &bus, spread.as_ref())
            .await
            .remove(0);
        let asked = MoveAccountRequest {
            account_id: account,
            target_partition: partition_of(1, 1),
            reason: "there".into(),
            idempotency_key: String::new(),
        };
        Moving {
            h,
            bus,
            spread,
            asked,
        }
    }

    async fn ask(&self) -> Result<Vec<u8>, String> {
        let kind = meridian_bor::moves::MOVE_ACCOUNT;
        send(&self.bus, kind, &self.asked, Some(PERSON)).await
    }

    /// Asked, its source silent as it is to let go: made all the same.
    async fn ask_not_let_go(&self) {
        let (point, account) = ("book.account.left", &self.asked.account_id);
        points::arm(
            point,
            account,
            Arc::new(|_| Err("its source fell silent".into())),
        );
        let moved = self.ask().await;
        points::disarm(point, account);
        moved.expect("open, whatever is left where it was");
    }

    fn rows(&self) -> [Option<String>; 2] {
        let row = |d| self.spread.database(d).account_row(&self.asked.account_id);
        blocking(|| [0, 1].map(|d| row(d).unwrap()))
    }

    /// One pass of the control group's sweep: how many opens it made.
    fn swept(&self) -> usize {
        let databases: Vec<_> = (0..2).map(|d| self.spread.database(d).clone()).collect();
        blocking(|| {
            meridian_bor::moves::finish_opens(
                &self.bus,
                self.spread.as_ref(),
                &databases,
                meridian_changes::now_ns() + 1_000_000_000,
            )
        })
    }

    fn there(&self) -> Option<String> {
        Some(self.asked.target_partition.clone())
    }

    /// Asked, its mover stopped after the switch, and the open made by the
    /// member of the group the account goes to, as a pass of the sweep makes
    /// it: in no caller's time, so what a test arms at a point of the open,
    /// or of its settle, is ended by no deadline (CI 52197429598: a hook
    /// that outlasted its request's on a slow runner). How many opens that
    /// pass made: one, where the open came past what was armed.
    async fn asked_and_opened_by_its_writer(&self) -> usize {
        let (point, account) = ("book.account.switched", &self.asked.account_id);
        let stop = Arc::new(|_: &str| -> Result<(), String> { Err("stopped here".into()) });
        points::arm(point, account, stop);
        let stopped = super::super::asker::once(self.ask()).await;
        points::disarm(point, account);
        assert!(stopped.is_err(), "{stopped:?}");
        opened_by(&self.h, 1)
    }
}

/// One pass of the sweep by writer group `group`'s member over `h`'s
/// databases: how many opens it made, each its own act where its group
/// writes the partition.
fn opened_by(h: &TwoDatabases, group: u32) -> usize {
    let (bus, spread) = member_of(h, group);
    let databases: Vec<_> = (0..2).map(|d| spread.database(d).clone()).collect();
    let before = meridian_changes::now_ns() + 1_000_000_000;
    blocking(|| meridian_bor::moves::finish_opens(&bus, spread.as_ref(), &databases, before))
}

/// Open in database 1, its row in database 0 not let go, and this member's
/// view still placing its partition in database 0: the request sent again
/// lets go of the row in database 0. Before, it deleted the live one, and
/// every later act of the account was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_settle_by_an_old_view_keeps_the_row_the_record_names() {
    let m = Moving::begun("ACC-SETTLE-VIEW").await;
    m.ask_not_let_go().await;
    let source = m.spread.database(0).clone();
    let account = m.asked.account_id.clone();
    assert_eq!(m.rows(), [m.there(), m.there()]);
    source.groups().place(&m.asked.target_partition, 1, Some(0));
    m.ask().await.expect("answered as it opened");
    assert_eq!(m.rows(), [None, m.there()], "database 1 holds it, open");
    let (one_bus, _one) = member_of(&m.h, 1);
    let wrote = write_once(&one_bus, &account, 1).await;
    wrote.expect("written where it is open");
    blocking(move || drop(m));
}

/// Opened, and its source not let go for a failure there: the move is
/// answered as made, and the same request sent again lets go. Before, it
/// was answered as failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_opened_and_not_settled_is_answered_as_made_and_settled_when_asked_again() {
    let m = Moving::begun("ACC-SETTLE-LATER").await;
    m.ask_not_let_go().await;
    assert_eq!(m.rows(), [m.there(), m.there()], "not let go");
    m.ask().await.expect("answered as it opened");
    assert_eq!(m.rows(), [None, m.there()]);
    blocking(move || drop(m));
}

/// Opened, and its source not let go for a failure there: no one asks for
/// the move again, and the control group's sweep, which finds the close
/// opened elsewhere, lets go. A pass that finds the source silent still
/// leaves the row to the next. Before, only the same request sent again or
/// the account's next move did.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_a_failed_let_go_left_is_let_go_by_the_sweep() {
    let m = Moving::begun("ACC-SETTLE-SWEPT").await;
    m.ask_not_let_go().await;
    assert_eq!(m.rows(), [m.there(), m.there()], "not let go");
    let (left, account) = ("book.account.left", &m.asked.account_id);
    let silent = Arc::new(|_: &str| -> Result<(), String> { Err("still silent".into()) });
    points::arm(left, account, silent);
    let opened = m.swept();
    points::disarm(left, account);
    assert_eq!((opened, m.rows()), (0, [m.there(), m.there()]));
    assert_eq!((m.swept(), m.rows()), (0, [None, m.there()]));
    let (bus, _one) = member_of(&m.h, 1);
    let wrote = write_once(&bus, account, 1).await;
    wrote.expect("written where it is open");
    blocking(move || drop(m));
}

/// The partition the account went to moves into the database it left, after
/// the settle read where it is and before it lets go there: the account's
/// row there is the partition's copy by then, and is kept and written.
/// Before, it was deleted where it was open.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_settle_keeps_the_row_its_partition_brought_back_meanwhile() {
    let m = Moving::begun("ACC-SETTLE-BACK").await;
    let account = m.asked.account_id.clone();
    let (h, to) = (Arc::clone(&m.h), m.asked.target_partition.clone());
    let point = "book.account.left";
    let back = move |account: &str| -> Result<(), String> {
        points::disarm(point, account);
        let moved = || super::super::moved_in::moved_counting_opens(&h, &to, 0);
        let (ended, _) = std::thread::scope(|scope| scope.spawn(moved).join().unwrap());
        assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
        Ok(())
    };
    points::arm(point, &account, Arc::new(back));
    let opened = m.asked_and_opened_by_its_writer().await;
    assert_eq!(opened, 1, "moved there and opened");
    points::disarm(point, &account);
    assert_eq!(m.rows()[0], m.there(), "in database 0 with its partition");
    let (bus, _member) = member_of(&m.h, 0);
    let wrote = write_once(&bus, &account, 1).await;
    wrote.expect("written where it is open");
    blocking(move || drop(m));
}

/// Switched in the record and not opened yet: nothing is let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_not_opened_where_the_record_names_it_is_let_go_nowhere() {
    let m = Moving::begun("ACC-SETTLE-UNOPENED").await;
    let (point, account) = ("book.account.switched", m.asked.account_id.clone());
    let stop = Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) });
    points::arm(point, &account, stop);
    let stopped = m.ask().await;
    points::disarm(point, &account);
    assert!(stopped.is_err(), "{stopped:?}");
    blocking(|| m.spread.settle_move(&account)).unwrap();
    assert_eq!(m.rows(), [m.there(), None], "kept until it is open");
    blocking(move || drop(m));
}

/// The account moves back into the database it left, after the settle read
/// the record and before it reads the row there: that row is its open one by
/// then, and is kept and written. Before, it named another partition than
/// the record had, and was deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_settle_keeps_the_row_its_account_came_back_to_meanwhile() {
    let m = Moving::begun("ACC-SETTLE-CAME-BACK").await;
    let (account, home) = (m.asked.account_id.clone(), partition_of(0, 1));
    let (h, to) = (Arc::clone(&m.h), home.clone());
    let runtime = tokio::runtime::Handle::current();
    let point = "book.account.settling";
    let back = move |account: &str| -> Result<(), String> {
        points::disarm(point, account);
        let moved = super::super::placing::moved_by_request(&h, 1, account, &to);
        runtime.block_on(moved)
    };
    points::arm(point, &account, Arc::new(back));
    let opened = m.asked_and_opened_by_its_writer().await;
    assert_eq!(opened, 1, "moved there and opened");
    points::disarm(point, &account);
    assert_eq!(m.rows(), [Some(home), None], "open in database 0 again");
    let (bus, _member) = member_of(&m.h, 0);
    let wrote = write_once(&bus, &account, 1).await;
    wrote.expect("written where it is open");
    blocking(move || drop(m));
}

/// The account moves back into the database it left, into `back`, and
/// closes there again toward the partition it first went to, that open not
/// made yet, while a settle of the first move waits: before it reads the
/// row there, and as it is to let go. The row is the one the open copies,
/// and is kept.
async fn a_row_closed_with_again_is_kept(tag: &str, back: String) {
    for point in ["book.account.settling", "book.account.left"] {
        let m = Moving::begun(&format!("ACC-{tag}-{}", &point[13..])).await;
        let (account, to) = (m.asked.account_id.clone(), m.asked.target_partition.clone());
        let (h, there, back) = (Arc::clone(&m.h), to.clone(), back.clone());
        let runtime = tokio::runtime::Handle::current();
        let again = move |account: &str| -> Result<(), String> {
            points::disarm(point, account);
            let moved = |group, to| super::super::placing::moved_by_request(&h, group, account, to);
            runtime.block_on(moved(1, &back))?;
            let stop = Arc::new(|_: &str| -> Result<(), String> { Err("stopped here".into()) });
            points::arm("book.account.switched", account, stop);
            let stopped = runtime.block_on(super::super::asker::once(moved(0, &there)));
            points::disarm("book.account.switched", account);
            assert!(stopped.is_err(), "{stopped:?}");
            Ok(())
        };
        points::arm(point, &account, Arc::new(again));
        let opened = m.asked_and_opened_by_its_writer().await;
        assert_eq!(opened, 1, "{point}: moved there and opened");
        points::disarm(point, &account);
        assert_eq!(m.rows(), [m.there(), None], "{point}: closed, not open yet");
        let opened = || super::super::placing::swept_until_opened(&m.h, &account, &to);
        assert!(blocking(opened), "{point}: opened by the sweep");
        assert_eq!(m.rows()[1], m.there(), "{point}");
        let (bus, _member) = member_of(&m.h, 1);
        let wrote = write_once(&bus, &account, 1).await;
        wrote.expect("written where it is open");
        blocking(move || drop(m));
    }
}

/// Back into the partition it left. Before, the row was deleted by the
/// first close, and the account was never opened again.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_settle_keeps_the_row_its_account_closed_with_again_meanwhile() {
    a_row_closed_with_again_is_kept("CLOSED-AGAIN", partition_of(0, 1)).await;
}

/// Back into another partition of the database it left: its two closes
/// there are two partitions', their sequences no order. Before, deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_settle_keeps_the_row_its_account_closed_with_from_another_partition() {
    a_row_closed_with_again_is_kept("CLOSED-ELSEWHERE", partition_of(0, 0)).await;
}

/// Brought back over a row never let go, another member opening it first,
/// and the account moved on from there to the partition that old row named,
/// which is in this database by now: the row is its open one, and is kept.
/// Before, the first to bring it back deleted it by what it had read.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_row_opened_since_an_old_one_was_read_is_kept_by_the_open_that_read_it() {
    let m = Moving::begun("ACC-BROUGHT-ON").await;
    let account = m.asked.account_id.clone();
    let (named, home) = (m.asked.target_partition.clone(), partition_of(0, 1));
    m.ask_not_let_go().await;
    let left = "book.account.left";
    let silent = Arc::new(|_: &str| -> Result<(), String> { Err("still silent".into()) });
    points::arm(left, &account, silent);
    let moved = |group, to: String| {
        let (h, account) = (Arc::clone(&m.h), account.clone());
        async move { super::super::placing::moved_by_request(&h, group, &account, &to).await }
    };
    moved(1, partition_of(1, 0)).await.expect("moved on");
    points::disarm(left, &account);
    assert_eq!(m.rows()[0], Some(named.clone()), "never let go");
    let runtime = tokio::runtime::Handle::current();
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let ended = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (once, done, again, on) = (
        ran.clone(),
        ended.clone(),
        std::sync::Mutex::new(Some(moved(1, home.clone()))),
        std::sync::Mutex::new(Some(moved(0, named.clone()))),
    );
    let (h, into) = (Arc::clone(&m.h), named.clone());
    let meanwhile = Arc::new(move |_: &str| -> Result<(), String> {
        if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let (again, on) = (again.lock().unwrap().take(), on.lock().unwrap().take());
            runtime.block_on(again.expect("asked once"))?;
            let moved = || super::super::moved_in::moved_counting_opens(&h, &into, 0);
            let (ended, _) = std::thread::scope(|scope| scope.spawn(moved).join().unwrap());
            assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
            runtime.block_on(on.expect("asked once"))?;
            done.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(())
    });
    // Closed and switched by group 1's member, which stops there; its open
    // is group 0's member's own act, a pass of the sweep, in no caller's
    // time: what is armed at its copy ends before the rows are read, and
    // the open that read the old row goes on from it.
    let switched = "book.account.switched";
    let stop = Arc::new(|_: &str| -> Result<(), String> { Err("stopped here".into()) });
    points::arm(switched, &account, stop);
    let first = super::super::asker::once(moved(1, home.clone())).await;
    points::disarm(switched, &account);
    assert!(first.is_err(), "{first:?}");
    points::arm(left, &account, meanwhile.clone());
    points::arm("book.account.copying", &account, meanwhile);
    let opened = m.swept();
    points::disarm(left, &account);
    points::disarm("book.account.copying", &account);
    assert!(ran.load(std::sync::atomic::Ordering::SeqCst), "{first:?}");
    assert!(ended.load(std::sync::atomic::Ordering::SeqCst), "{first:?}");
    assert_eq!(
        opened, 1,
        "the open that read the old row went on: {first:?}"
    );
    assert_eq!(m.rows()[0], Some(named), "open there: {first:?}");
    let (bus, _member) = member_of(&m.h, 0);
    let wrote = write_once(&bus, &account, 1).await;
    wrote.expect("written where it is open");
    blocking(move || drop(m));
}

/// Every row of the schema at `url` as it is now, kept beside it.
fn kept_as_it_is(url: &str) -> Vec<String> {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let tables = "SELECT relname::text FROM pg_class
                   WHERE relnamespace = current_schema()::regnamespace
                     AND relkind IN ('r', 'p') AND NOT relispartition";
    let tables = client.query(tables, &[]).unwrap();
    let tables: Vec<String> = tables.iter().map(|row| row.get(0)).collect();
    for table in &tables {
        let keep = format!("CREATE TABLE \"kept_{table}\" AS SELECT * FROM \"{table}\"");
        client.batch_execute(&keep).unwrap();
    }
    tables
}

/// The database at `url` back as [`kept_as_it_is`] left it: failed over to a
/// replica that had none of its commits since.
fn failed_over_to(url: &str, tables: &[String]) {
    let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
    let mut back = "BEGIN; SET LOCAL session_replication_role = replica;".to_string();
    for table in tables {
        back += &format!(
            "DELETE FROM \"{table}\"; INSERT INTO \"{table}\" SELECT * FROM \"kept_{table}\";"
        );
    }
    client.batch_execute(&(back + "COMMIT;")).unwrap();
}

/// Its target's database failed over to before the open, `settled` or not
/// where it was before that: the open is made again, by the control group's
/// sweep or by the same request sent again, and once; the other of the two
/// then opens nothing more, and the account is written.
async fn an_open_lost_is_made_again_once(settled: bool) {
    for (tag, by_sweep) in [("SWEPT", true), ("ASKED", false)] {
        let m = Moving::begun(&format!("ACC-OPEN-LOST-{tag}")).await;
        let (account, to) = (m.asked.account_id.clone(), m.asked.target_partition.clone());
        let (point, url) = ("book.account.switched", m.h.urls[1].to_string());
        let kept = Arc::new(std::sync::OnceLock::new());
        let keep = kept.clone();
        let keeps = move |_: &str| -> Result<(), String> {
            let as_it_is = || kept_as_it_is(&url);
            keep.get_or_init(|| std::thread::scope(|on| on.spawn(as_it_is).join().unwrap()));
            Ok(())
        };
        points::arm(point, &account, Arc::new(keeps));
        match settled {
            true => drop(m.ask().await.expect("moved there and opened")),
            false => m.ask_not_let_go().await,
        }
        points::disarm(point, &account);
        assert_eq!(m.rows(), [m.there().filter(|_| !settled), m.there()]);
        let opens = || {
            let opens = |d| {
                let journal = m.spread.database(d).journal(&account).unwrap();
                let opens = journal.iter().filter(|e| meridian_bor::journal::opens(e));
                opens.count()
            };
            blocking(|| [0, 1].map(opens))
        };
        assert_eq!(opens(), [0, 1]);
        blocking(|| failed_over_to(&m.h.urls[1], kept.get().expect("kept")));
        assert_eq!(opens(), [0, 0], "its open lost");
        if by_sweep {
            let swept = || super::super::placing::swept_until_opened(&m.h, &account, &to);
            assert!(blocking(swept), "opened by the sweep");
        }
        m.ask().await.expect("open there");
        assert_eq!((m.swept(), opens()), (0, [0, 1]), "once");
        assert_eq!(m.rows(), [None, m.there()]);
        let (bus, _one) = member_of(&m.h, 1);
        let wrote = write_once(&bus, &account, 1).await;
        wrote.expect("written where it is open");
        blocking(move || drop(m));
    }
}

/// Lost before the database the account left had let go of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_open_its_targets_failover_lost_is_made_again_once() {
    an_open_lost_is_made_again_once(false).await;
}

/// Lost once the database the account left had let go of it: the line at
/// placing.rs `brought_from`.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "a known gap until v33: an account whose open is lost once the database it left let go of it stays closed"]
async fn a_settled_open_its_targets_failover_lost_is_made_again_once() {
    an_open_lost_is_made_again_once(true).await;
}

/// A first placement that stalls after the record's answer, while its
/// account is placed, moved to another database and settled: its row isn't
/// made in the database the account left. The act is refused, to be asked
/// again, and is answered then where the account is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_first_placement_later_than_its_accounts_move_makes_no_row() {
    let h = Arc::new(blocking(two_databases));
    let (bus, spread) = member_of(&h, 0);
    let there = partition_of(1, 1);
    let account = (0..)
        .map(|n| unique(&format!("ACC-LATE-PLACED-{n}")))
        .find(|account| meridian_bor::store::placement_of(account, 8) == partition_of(0, 1))
        .unwrap();
    let point = "book.place.recorded";
    let runtime = tokio::runtime::Handle::current();
    let meanwhile = {
        let (h, bus, there) = (Arc::clone(&h), Arc::clone(&bus), there.clone());
        move |account: &str| {
            points::disarm(point, account);
            runtime.block_on(async {
                open(&bus, account, "INS-AAPL").await;
                super::super::placing::moved_by_request(&h, 0, account, &there).await
            })
        }
    };
    points::arm(point, &account, Arc::new(meanwhile));
    let placed = blocking(|| spread.place_first(&account, &account));
    let row = |d| spread.database(d).account_row(&account).unwrap();
    assert_eq!(blocking(|| [0, 1].map(row)), [None, Some(there.clone())]);
    let refused = placed.expect_err("not placed").to_string();
    assert!(refused.contains("ask again"), "{refused}");
    let (at_one, _) = member_of(&h, 1);
    write_once(&at_one, &account, 1).await.expect("written");
    let read = blocking(|| spread.book(&account)).unwrap();
    assert_eq!(read.partition, there, "asked again");
    assert!(!blocking(|| spread.placement_needed(&account)).unwrap());
    write_once(&bus, &account, 2)
        .await
        .expect("asked again where it was refused");
    drop((spread, bus, at_one));
    blocking(move || drop(h));
}
