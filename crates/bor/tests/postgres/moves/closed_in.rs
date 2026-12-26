//! A partition doesn't change database while an account is closed in it
//! and not opened (CTO batch 1226c, Q2; M2 4.2 step 3): the account's rows
//! are in the database its close was made in, and its open looks for them
//! where that partition is.

use super::super::moved_in::{left, projected, row_of};
use super::super::placing::{moved_by_request, swept_until_opened};
use super::*;
use meridian_changes::moves::points;

/// `account`'s move to `to` asked of group `group`'s member, stopped once
/// its row is switched in the record: closed, and not opened.
async fn closed_and_not_opened(h: &TwoDatabases, group: u32, account: &str, to: &str) {
    let point = "book.account.switched";
    points::arm(
        point,
        account,
        Arc::new(|_| Err("its member stopped".into())),
    );
    let stopped = moved_by_request(h, group, account, to).await;
    points::disarm(point, account);
    assert!(stopped.is_err(), "closed, and not opened: {stopped:?}");
}

/// `partition` moved to writer group `to` by the mover: how it ended, and
/// the group the record holds it moving to after.
fn moved(h: &TwoDatabases, partition: &str, to: u32) -> (Result<Ended, String>, Option<u32>) {
    h.mover.begin(partition);
    let ended = h.mover.run(partition, to, &Asked::default());
    let moving = row_of(h, partition).moving_to.map(|(group, _)| group);
    (ended.map_err(|failed| failed.to_string()), moving)
}

/// What a refusal of `partition`'s move says and leaves.
fn assert_refused(
    h: &TwoDatabases,
    partition: &str,
    account: &str,
    (ended, moving): (Result<Ended, String>, Option<u32>),
) {
    let refused = ended.expect_err("moved, an account closed in it and not opened");
    assert!(
        refused.contains(partition) && refused.contains(account),
        "refused naming the account: {refused}"
    );
    assert_eq!(moving, None, "aborted in the record");
    let tip = blocking(|| h.zero.1.database(0).tip(partition));
    let tip = tip.unwrap().expect("a head");
    assert!(!tip.let_go, "not let go: {tip:?}");
}

/// The member stopped between the account's switch and its open: its
/// partition's move to database 1 is refused naming it, and writes there go
/// on. Once the sweep opens it, with what it held, the partition moves.
/// Before, the partition moved, and the account was opened nowhere until it
/// was moved back.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_an_account_is_closed_in_and_not_opened_does_not_change_database() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 3), partition_of(1, 3));
    let mut theirs = accounts_in("ACC-CLOSED-IN", &from, 2, &h.zero.0, h.zero.1.as_ref()).await;
    let (account, stays) = (theirs.remove(0), theirs.remove(0));
    write_once(&h.zero.0, &account, 1).await.unwrap();
    let held = blocking(|| projected(&h, 0, &account));
    closed_and_not_opened(&h, 0, &account, &to).await;
    assert_refused(&h, &from, &account, blocking(|| moved(&h, &from, 1)));
    write_once(&h.zero.0, &stays, 1)
        .await
        .expect("still written");
    assert!(blocking(|| swept_until_opened(&h, &account, &to)));
    assert_eq!(blocking(|| projected(&h, 1, &account)), held);
    let (ended, moving) = blocking(|| moved(&h, &from, 1));
    assert!(matches!(ended, Ok(Ended::Moved(..))), "{ended:?}");
    assert_eq!(moving, None);
    blocking(move || drop(h));
}

/// Closed after the move copied the partition's accounts and before it held
/// the partition: found under the hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_closed_as_its_partitions_move_comes_to_hold_it_stops_that_move() {
    let h = Arc::new(blocking(two_databases));
    let (from, to) = (partition_of(0, 3), partition_of(1, 3));
    let account = accounts_in("ACC-CLOSED-LATE", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let runtime = tokio::runtime::Handle::current();
    let (inner, closes, target) = (Arc::downgrade(&h), account.clone(), to.clone());
    points::arm(
        "book.switch.warmed",
        &from,
        Arc::new(move |_| {
            let h = inner.upgrade().expect("the book");
            runtime.block_on(closed_and_not_opened(&h, 0, &closes, &target));
            Ok(())
        }),
    );
    let ended = blocking(|| moved(&h, &from, 1));
    points::disarm("book.switch.warmed", &from);
    assert_refused(&h, &from, &account, ended);
    assert!(blocking(|| swept_until_opened(&h, &account, &to)));
    blocking(move || drop(h));
}

/// An account opened in another database, its row where it closed never let
/// go: it waits for nothing, and its partition moves.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_opened_elsewhere_and_not_let_go_keeps_no_partition_where_it_is() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(0, 3), partition_of(1, 3));
    let account = accounts_in("ACC-CLOSED-LEFT", &from, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    left::moved_and_never_let_go(&h, &account, &to).await;
    let (ended, _) = blocking(|| moved(&h, &from, 1));
    assert!(matches!(ended, Ok(Ended::Moved(..))), "{ended:?}");
    blocking(move || drop(h));
}
