//! An account's move closed and never opened, opened by the sweep: only the
//! databases the record places the close's two partitions in are asked for
//! its open (M2 4.2 step 5, 6.2; DL 2026-12-25, "CTO batch 1225c", A4).

use super::super::placing::moved_by_request;
use super::*;
use meridian_bor::partition_moves::{Asked, Ended};
use meridian_changes::moves::points;

/// A move of `account` to `to` asked of group 0's member, stopped after its
/// switch and before its open.
async fn stopped_before_its_open(h: &TwoDatabases, account: &str, to: &str) {
    let point = "book.account.switched";
    points::arm(
        point,
        account,
        Arc::new(|_| Err("its member stopped".to_string())),
    );
    let stopped = moved_by_request(h, 0, account, to).await;
    points::disarm(point, account);
    assert!(stopped.is_err(), "stopped before its open: {stopped:?}");
}

/// One pass of the sweep over `h`'s databases, each open asked of `store`:
/// how many it opened.
fn one_pass(h: &TwoDatabases, store: &dyn Store) -> usize {
    let databases: Vec<Arc<PostgresStore>> = (0..h.urls.len() as u32)
        .map(|d| h.zero.1.database(d).clone())
        .collect();
    meridian_bor::moves::finish_opens(
        &h.zero.0,
        store,
        &databases,
        &meridian_changes::moves::Settings::default(),
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 1_000_000_000,
    )
}

/// The opens of `account` in `partition` in each of `h`'s databases.
fn opens_in_each(h: &TwoDatabases, account: &str, partition: &str) -> Vec<i64> {
    let count = |url: &Scratch| {
        postgres::Client::connect(url, postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT count(*) FROM book_entry WHERE account_id = $1 AND partition = $2
                    AND idempotency_key LIKE 'account-open:%'",
                &[&account, &partition],
            )
            .unwrap()
            .get(0)
    };
    h.urls.iter().map(count).collect()
}

/// A close between two partitions of database 0, database 1 silent: one
/// sweep opens it. Its open is asked of database 0's store alone: what a
/// member's own store asks to answer an account's journal is not this
/// sweep's.
#[test]
fn a_close_is_opened_while_a_database_of_neither_its_partitions_is_silent() {
    run(async {
        let (from, to) = (partition_of(0, 0), partition_of(0, 1));
        let silence = Arc::new(Silence::before(&url()));
        // Never dropped: its pools would wait for their silent sessions.
        let h = std::mem::ManuallyDrop::new(blocking({
            let silence = Arc::clone(&silence);
            move || {
                databases_reached(2, None, &[], &|d, url| match d {
                    1 => silence.through(url),
                    _ => url.to_string(),
                })
            }
        }));
        let _swept = Swept::after(&h);
        let account = accounts_in("ACC-OPEN-S", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        stopped_before_its_open(&h, &account, &to).await;
        silence.falls();
        let opened = blocking(|| one_pass(&h, h.zero.1.database(0).as_ref()));
        if opened != 1 || blocking(|| opens_in_each(&h, &account, &to)) != [1, 0] {
            return Err(format!("the sweep opened {opened} of the one close owed"));
        }
        Ok(())
    });
}

/// The partition a close goes to moved to database 1 before the close is
/// opened: its open is made there, where the record names the partition by
/// then, and by no later pass a second time, though database 0, which still
/// holds the close, holds no open of it.
#[test]
fn a_close_whose_target_moved_since_is_opened_once_where_the_record_names_it() {
    run(async {
        let (from, to) = (partition_of(0, 0), partition_of(0, 1));
        let h = blocking(two_databases);
        let account = accounts_in("ACC-OPEN-M", &from, 1, &h.zero.0, h.zero.1.as_ref())
            .await
            .remove(0);
        stopped_before_its_open(&h, &account, &to).await;
        let moved = blocking(|| h.mover.run(&to, 1, &Asked::default()));
        assert!(matches!(moved, Ok(Ended::Moved(_))), "{moved:?}");
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 0]);
        blocking(|| one_pass(&h, h.zero.1.as_ref()));
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 1]);
        assert_eq!(
            blocking(|| one_pass(&h, h.zero.1.as_ref())),
            0,
            "opened a second time"
        );
        assert_eq!(blocking(|| opens_in_each(&h, &account, &to)), [0, 1]);
        blocking(move || drop(h));
        Ok(())
    });
}
