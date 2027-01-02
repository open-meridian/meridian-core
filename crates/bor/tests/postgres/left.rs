//! Rows PR 1b, review R5 F5: an account's row its old database never let
//! go, met by its partition as that arrives (M2 4.2 step 3; 4.5).

use super::*;

/// What database `d` of `h` holds of `account`: the partition its row
/// names, and each row the book projects it into, word for word.
pub(in super::super) fn held_whole(
    h: &TwoDatabases,
    d: usize,
    account: &str,
) -> (Option<String>, Vec<String>) {
    let mut client = postgres::Client::connect(&h.urls[d], postgres::NoTls).unwrap();
    let placed = client
        .query_opt(
            "SELECT partition FROM book_account WHERE account_id = $1",
            &[&account],
        )
        .unwrap()
        .map(|row| row.get(0));
    let projected = [
        "book_position",
        "book_lot",
        "book_figures",
        "book_attributes",
    ]
    .into_iter()
    .map(|table| {
        let rows: String = client
            .query_one(
                &format!(
                    "SELECT coalesce(string_agg(t::text, E'\\n' ORDER BY t::text), '')
                       FROM {table} t WHERE account_id = $1"
                ),
                &[&account],
            )
            .unwrap()
            .get(0);
        format!("{table}: {rows}")
    })
    .collect();
    (placed, projected)
}

/// `account` moved from database 0 to `to` in database 1 and written there
/// once, database 0 failing to let it go once it opened (M2 4.2: the let-go
/// follows the open): database 0 keeps its row, naming `to`, and what it
/// projected before the move.
pub(in super::super) async fn moved_and_never_let_go(h: &TwoDatabases, account: &str, to: &str) {
    let admin = |statements: String| {
        blocking(|| {
            postgres::Client::connect(&h.urls[0], postgres::NoTls)
                .unwrap()
                .batch_execute(&statements)
                .unwrap()
        })
    };
    admin(format!(
        "CREATE OR REPLACE FUNCTION not_let_go() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN RAISE EXCEPTION 'the database went out of reach'; END $$;
         CREATE TRIGGER not_let_go BEFORE DELETE ON book_account FOR EACH ROW
             WHEN (OLD.account_id = '{account}') EXECUTE FUNCTION not_let_go()"
    ));
    let answered = super::super::placing::moved_by_request(h, 0, account, to).await;
    admin("DROP TRIGGER not_let_go ON book_account".into());
    // Open where it went, whatever its let-go came to (DL 2026-12-25 03:48, 3).
    assert!(answered.is_ok(), "{answered:?}");
    write_once(&h.one.0, account, 2).await.unwrap();
    let (stale, now) = blocking(|| (held_whole(h, 0, account), held_whole(h, 1, account)));
    assert_eq!(stale.0.as_deref(), Some(to), "a row never let go");
    assert_eq!(now.0.as_deref(), Some(to), "opened in {to}");
    assert_ne!(stale.1, now.1, "written since where it opened");
}

/// `partition` moved to writer group `to`, and opened there by a write of
/// `account`, which is placed in it.
pub(in super::super) async fn moved_and_written(
    h: &TwoDatabases,
    partition: &str,
    to: u32,
    account: &str,
) {
    let (ended, _) = blocking(|| moved_counting_opens(h, partition, to));
    assert!(matches!(ended, Ended::Moved(..)), "{ended:?}");
    write_once(&member_of(h, to).0, account, 1).await.unwrap();
}

/// The partition database `d` of `h` places `account` in, by its row, said
/// to be `partition`: what it was before.
fn placed_as(h: &TwoDatabases, d: usize, account: &str, partition: &str) -> String {
    let mut client = postgres::Client::connect(&h.urls[d], postgres::NoTls).unwrap();
    let mut place = |partition: &str| {
        client
            .execute(
                "UPDATE book_account SET partition = $2 WHERE account_id = $1",
                &[&account, &partition],
            )
            .unwrap()
    };
    let before = held_whole(h, d, account).0.expect("a row");
    assert_eq!(place(partition), 1);
    before
}

/// `moves`, which move a partition `accounts` are closed in and not opened
/// out of database `d`, as a release before this one made them: refused now
/// (`moves::closed_in`), but what such a move left is still met. Their rows
/// in `d`, which the refusal goes by, name another partition while it runs,
/// and are as they were after.
pub(in super::super) async fn as_before_the_refusal<T>(
    h: &TwoDatabases,
    d: usize,
    accounts: &[&str],
    moves: impl std::future::Future<Output = T>,
) -> T {
    let aside = meridian_bor::store::CONTROL_PARTITION;
    let rows: Vec<(String, &str)> = blocking(|| {
        let accounts = accounts.iter();
        accounts
            .map(|account| (placed_as(h, d, account, aside), *account))
            .collect()
    });
    let moved = moves.await;
    blocking(|| {
        for (partition, account) in &rows {
            placed_as(h, d, account, partition);
        }
    });
    moved
}

/// What `moved_in`'s
/// `a_partition_moved_out_and_back_leaves_an_account_that_left_it_as_it_is`
/// shows, between the two moves, with the account closed toward a
/// partition of group 0's (M2 4.2 step 3; 4.5): its old partition arrives
/// in database 0, which holds the row it never let go, naming that very
/// partition. No write of the account is made over it there, and its move's
/// open, whose close came from database 1, is refused naming the partition
/// it left, until that is back beside what the account holds. Before, a
/// write at group 0 was taken in the partition the account had left, and
/// the open was made over what database 0 projected before its first move.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_partition_that_arrives_never_takes_back_an_account_that_left_it() {
    let h = blocking(two_databases);
    let (first, left, to) = (partition_of(0, 3), partition_of(1, 0), partition_of(0, 1));
    assert_ne!(first, to);
    let account = accounts_in("ACC-F5-ARRIVES", &first, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    let there = accounts_in("ACC-F5-BESIDE", &left, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    moved_and_never_let_go(&h, &account, &left).await;
    super::super::placing::stopped_after_its_close(&h, 1, &account, &left, &to).await;
    let held = blocking(|| held_whole(&h, 1, &account));
    let arrives = moved_and_written(&h, &left, 0, &there);
    as_before_the_refusal(&h, 1, &[&account], arrives).await;
    let within = std::time::Duration::from_secs(3);
    let written = write_within(&h.zero.0, &account, "between its moves", within).await;
    assert!(
        written.is_err(),
        "never written in {left}, which it left: {written:?}"
    );
    // Asked once: the refusal says to ask again, and an asker that did, until
    // its time was spent, left its last ask too little of it to be answered
    // in, which was told "its caller's time ended" and never the refusal
    // (merge queue run 53240446081).
    let opened = asker::once(super::super::placing::moved_by_request(
        &h, 0, &account, &to,
    ))
    .await;
    let refused = opened.expect_err("never opened without what it holds");
    assert!(
        refused.contains(left.as_str()) && refused.contains("holds no row"),
        "refused naming where it comes from: {refused}"
    );
    moved_and_written(&h, &left, 1, &there).await;
    assert_eq!(
        blocking(|| held_whole(&h, 1, &account)),
        held,
        "kept where it closed"
    );
    assert!(
        blocking(|| super::super::placing::swept_until_opened(&h, &account, &to)),
        "opened in {to} once the partition it left is back"
    );
    assert_eq!(
        blocking(|| held_whole(&h, 0, &account)).1.last(),
        held.1.last(),
        "opened with its attributes as written last"
    );
    blocking(move || drop(h));
}

/// The same over a row an earlier release left where the partition is
/// written now, put back in database 0 once the partition is there: the
/// open of the account's move is not made over it, and the partition's move
/// back does not copy it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_stale_row_beside_its_partition_is_neither_opened_over_nor_copied() {
    let h = blocking(two_databases);
    let (left, to) = (partition_of(1, 0), partition_of(0, 1));
    let mut theirs = accounts_in("ACC-F5-STALE", &left, 2, &h.one.0, h.one.1.as_ref()).await;
    let (account, there) = (theirs.remove(0), theirs.remove(0));
    write_once(&h.one.0, &account, 2).await.unwrap();
    super::super::placing::stopped_after_its_close(&h, 1, &account, &left, &to).await;
    let held = blocking(|| held_whole(&h, 1, &account));
    let arrives = moved_and_written(&h, &left, 0, &there);
    as_before_the_refusal(&h, 1, &[&account], arrives).await;
    blocking(|| {
        postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)
                 ON CONFLICT (account_id) DO UPDATE SET partition = EXCLUDED.partition",
                &[&account, &left],
            )
            .unwrap()
    });
    // Asked once, as above.
    let opened = asker::once(super::super::placing::moved_by_request(
        &h, 0, &account, &to,
    ))
    .await;
    let refused = opened.expect_err("never opened over a stale row");
    assert!(refused.contains("holds no row"), "{refused}");
    moved_and_written(&h, &left, 1, &there).await;
    assert_eq!(
        blocking(|| held_whole(&h, 1, &account)),
        held,
        "kept where it closed"
    );
    assert!(
        blocking(|| super::super::placing::swept_until_opened(&h, &account, &to)),
        "opened in {to} once the partition it left is back"
    );
    blocking(move || drop(h));
}
