//! Rows PR 1b: what a database lets go of a partition's accounts once the
//! partition is written in another. An account closed there toward that
//! partition, its open not made yet, is not one of them: the open copies it
//! from there (M2 4.2 step 3, and its last paragraph).

use super::moved_in::left::{held_whole, moved_and_never_let_go, moved_and_written};
use super::moved_in::{projected, swept};
use super::placing::{moved_by_request, stopped_after_its_close, swept_until_opened};
use super::*;
use meridian_bor::partition_moves::Asked;
use meridian_changes::moves::points;

/// `account`, held in database `d` of `h` as `held` says it closed toward
/// `to`, still held there so; then opened in `to`, in database `at`, with
/// all it held.
fn kept_and_opened(
    h: &TwoDatabases,
    (d, at): (usize, usize),
    account: &str,
    to: &str,
    held: &(Option<String>, Vec<String>),
    counted: &[(&'static str, i64)],
) {
    assert_eq!(
        &blocking(|| held_whole(h, d, account)),
        held,
        "kept in database {d} for its open"
    );
    assert!(
        blocking(|| swept_until_opened(h, account, to)),
        "opened in {to}"
    );
    assert_eq!(
        blocking(|| projected(h, at, account)),
        counted,
        "opened with what it held"
    );
    assert_eq!(
        blocking(|| held_whole(h, at, account)).1.last(),
        held.1.last(),
        "opened with its attributes as written last"
    );
    assert_eq!(
        blocking(|| held_whole(h, d, account)).0,
        None,
        "let go in database {d} once opened"
    );
}

/// The control group's sweep lets go what an earlier move of a partition
/// left in the database it was moved out of. An account closed there toward
/// it since, its member stopped before the open, is kept, and its open is
/// made with all it held; one opened already, whose let-go failed, is let
/// go. Before, the sweep dropped both, and the first account's open was
/// refused for good: the database its close was made in held no row of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn the_sweep_keeps_an_account_closed_toward_a_partition_that_left_until_it_opens() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 3), partition_of(1, 0));
    let mut theirs = accounts_in("ACC-LETGO-SWEEP", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let (account, opened) = (theirs.remove(0), theirs.remove(0));
    let there = accounts_in("ACC-LETGO-THERE", &to, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    // Out and back: database 0 holds a let-go head of it.
    moved_and_written(&h, &to, 0, &there).await;
    moved_and_written(&h, &to, 1, &there).await;
    moved_and_never_let_go(&h, &opened, &to).await;
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let counted = blocking(|| projected(&h, 0, &account));
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let held = blocking(|| held_whole(&h, 0, &account));
    assert_eq!(held.0.as_deref(), Some(to.as_str()), "closed toward {to}");
    blocking(|| swept(&h));
    assert_eq!(
        blocking(|| held_whole(&h, 0, &opened)).0,
        None,
        "one opened already is let go"
    );
    kept_and_opened(&h, (0, 1), &account, &to, &held, &counted);
    blocking(move || drop(h));
}

/// The same where a move of the partition back into the account's database,
/// which it was in before, is stopped after its copy: what the move copied
/// there is let go, and not the account closed there toward the partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stopped_partition_move_keeps_an_account_closed_toward_it_in_its_target() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 1), partition_of(0, 3));
    let account = accounts_in("ACC-LETGO-ABORT", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let there = accounts_in("ACC-LETGO-MOVED", &to, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    // Out and back: database 1 holds a let-go head of it.
    moved_and_written(&h, &to, 1, &there).await;
    moved_and_written(&h, &to, 0, &there).await;
    write_once(&h.one.0, &account, 1).await.unwrap();
    let counted = blocking(|| projected(&h, 1, &account));
    stopped_after_its_close(&h, 1, &account, &from, &to).await;
    let held = blocking(|| held_whole(&h, 1, &account));
    assert_eq!(held.0.as_deref(), Some(to.as_str()), "closed toward {to}");
    points::arm(
        "book.switch.copied",
        &to,
        Arc::new(|_| Err("its mover stopped".into())),
    );
    let ended = blocking(|| {
        h.mover.begin(&to);
        h.mover.run(
            &to,
            1,
            &Asked {
                by_hand: true,
                moved_by: PERSON.into(),
                reason: "stopped after its copy".into(),
            },
        )
    });
    points::disarm("book.switch.copied", &to);
    assert!(ended.is_err(), "stopped after its copy: {ended:?}");
    assert_eq!(
        blocking(|| held_whole(&h, 1, &there)).0,
        None,
        "what the move copied is let go"
    );
    assert_eq!(
        blocking(|| held_whole(&h, 1, &account)),
        held,
        "kept as its move left it, the partition's move stopped"
    );
    blocking(|| swept(&h));
    kept_and_opened(&h, (1, 0), &account, &to, &held, &counted);
    blocking(move || drop(h));
}

/// An account the sweep listed to let go with its partition moves out of it
/// meanwhile, into the database being swept, and back toward it, its member
/// stopped before the open: kept, for what it holds there is all there is
/// of it, and opened. Before, which accounts wait for an open was asked
/// once before them all, so it was let go and its open refused for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_back_toward_its_partition_while_the_others_are_let_go_is_kept() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 3), partition_of(1, 0));
    let theirs = accounts_in("ACC-LETGO-BACK", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let there = accounts_in("ACC-LETGO-STAY", &to, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    // Out and back: database 0 holds a let-go head of it.
    moved_and_written(&h, &to, 0, &there).await;
    moved_and_written(&h, &to, 1, &there).await;
    for account in &theirs {
        moved_and_never_let_go(&h, account, &to).await;
    }
    let account = theirs.iter().max().expect("two").clone();
    let (moving, back, of, on) = (Arc::clone(&h), account.clone(), from.clone(), to.clone());
    let runtime = tokio::runtime::Handle::current();
    let point = "book.look.forget-account";
    points::arm(
        point,
        &to,
        Arc::new(move |partition: &str| {
            points::disarm(point, partition);
            let (h, account, from, to) = (&moving, &back, &of, &on);
            let moves = async {
                moved_by_request(h, 1, account, from).await.map(|_| ())?;
                let switched = "book.account.switched";
                points::arm(
                    switched,
                    account,
                    Arc::new(|_| Err("its member stopped".into())),
                );
                let stopped = asker::once(moved_by_request(h, 0, account, to)).await;
                points::disarm(switched, account);
                stopped.expect_err("stopped before its open");
                Ok(())
            };
            std::thread::scope(|scope| scope.spawn(|| runtime.block_on(moves)).join().unwrap())
        }),
    );
    let gone = blocking(|| h.mover.let_go_copies(&to));
    points::disarm(point, &to);
    gone.expect("let go");
    let held = blocking(|| held_whole(&h, 0, &account));
    assert_eq!(held.0.as_deref(), Some(to.as_str()), "kept for its open");
    let counted = blocking(|| projected(&h, 0, &account));
    kept_and_opened(&h, (0, 1), &account, &to, &held, &counted);
    let other = theirs.iter().min().expect("two");
    assert_eq!(blocking(|| held_whole(&h, 0, other)).0, None, "let go");
    blocking(move || drop(h));
}

/// Two members open one account's move. The second copies it only once the
/// first has opened it and the account has moved on, its old database not
/// let go: nothing of the late copy is kept. Before, it set the account's
/// row back to the partition it had left.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_copy_for_an_open_made_meanwhile_leaves_the_account_where_it_is() {
    let h = Arc::new(blocking(two_databases));
    let (from, to, on) = (partition_of(0, 3), partition_of(1, 0), partition_of(1, 1));
    let account = accounts_in("ACC-LATE-COPY", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    stopped_after_its_close(&h, 0, &account, &from, &to).await;
    let left = "book.account.left";
    points::arm(left, &account, Arc::new(|_| Err("not let go".into())));
    let runtime = tokio::runtime::Handle::current();
    let (moving, there, onward) = (Arc::clone(&h), to.clone(), on.clone());
    let point = "book.account.copying";
    points::arm(
        point,
        &account,
        Arc::new(move |account: &str| {
            points::disarm(point, account);
            let (h, to, on) = (&moving, &there, &onward);
            let moves = async {
                moved_by_request(h, 0, account, to).await?;
                moved_by_request(h, 1, account, on).await.map(|_| ())
            };
            std::thread::scope(|scope| scope.spawn(|| runtime.block_on(moves)).join().unwrap())
        }),
    );
    let opened = blocking(|| swept_until_opened(&h, &account, &on));
    points::disarm(point, &account);
    points::disarm(left, &account);
    assert!(opened, "opened in {on}");
    let held = blocking(|| held_whole(&h, 1, &account));
    assert_eq!(held.0.as_deref(), Some(on.as_str()), "where it moved on to");
    blocking(move || drop(h));
}
