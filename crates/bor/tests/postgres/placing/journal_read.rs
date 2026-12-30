//! An account's move reads its entries where the ownership record places
//! each partition, never where its member's view does (M2 4.5; section 5
//! rule 8).

use super::*;
use meridian_bor::decide::Context;
use meridian_bor::spread::Spread;
use meridian_bor::StoreError;
use meridian_changes::moves::points;
use meridian_domain::v1::AccountMoved;

/// The request `id` to move `account` to `to`, as `store`'s member takes it.
fn asked(
    h: &TwoDatabases,
    store: &Spread,
    account: &str,
    to: &str,
    id: &str,
) -> Result<AccountMoved, StoreError> {
    meridian_bor::moves::move_account_with(
        &h.one.0,
        store,
        &Context {
            message_id: id.to_string(),
            acting_for: PERSON.to_string(),
            ..Context::default()
        },
        &meridian_domain::v1::MoveAccountRequest {
            account_id: account.to_string(),
            target_partition: to.to_string(),
            reason: "to the other partition".into(),
            idempotency_key: String::new(),
        },
        &meridian_changes::moves::Settings::default(),
    )
}

/// Group 1's member, its view of the owners read now and never again.
fn viewing_now(h: &TwoDatabases) -> Spread {
    let groups = Groups::new(1, 2).unwrap();
    let stores = reading(h, groups);
    PostgresStore::read_owners_from(&stores).unwrap();
    Spread::new(stores, groups)
}

/// An account of `from` closed and switched toward `to` by the request
/// `there`, `to` then moved to database 1 and the account opened in it
/// there, with a member whose view is from before that.
async fn opened_where_its_partition_went(tag: &str) -> (TwoDatabases, Spread, [String; 3]) {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let account = accounts_in(tag, &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let old = blocking(|| {
        let old = viewing_now(&h);
        let switched = asked(&h, &h.one.1, &account, &to, "there");
        assert!(
            matches!(switched, Err(StoreError::NotOwned { .. })),
            "closed and switched, its open the other group's: {switched:?}"
        );
        switched_to_one(&h, &to);
        for d in 0..2 {
            h.one.1.database(d).read_owners().ok();
        }
        asked(&h, &h.one.1, &account, &to, "there").expect("opened where it went");
        old
    });
    (h, old, [account, from, to])
}

/// The first request sent again after the account came back, by a member
/// whose view is from before the partition moved: answered as made, and the
/// account's row stays where it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_request_sent_again_by_an_old_view_after_its_account_came_back_never_moves_its_row() {
    let (h, old, [account, from, to]) = opened_where_its_partition_went("ACC-OLD-VIEW").await;
    blocking(|| {
        asked(&h, &h.one.1, &account, &from, "back").expect("moved back");
        let again = asked(&h, &old, &account, &to, "there");
        assert_eq!(
            account_causes(&h, &account),
            ["first-placement", "AccountMoved", "AccountMoved"],
            "switched there and back, and never again: {again:?}"
        );
        assert_eq!(held_in(&h, &account).as_deref(), Some(from.as_str()));
        let again = again.expect("answered as already made");
        assert_eq!((again.from_partition, again.to_partition), (from, to));
    });
    blocking(move || drop((old, h)));
}

/// An account written where its partition went and stopped on its way back,
/// after its switch: its entries are read whole by a member whose view is
/// from before, its last close with them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_on_its_way_back_is_read_whole_by_an_old_view() {
    let (h, old, [account, from, _]) = opened_where_its_partition_went("ACC-WAY-BACK").await;
    write_once(&h.one.0, &account, 1).await.unwrap();
    blocking(|| {
        let point = "book.account.switched";
        points::arm(point, &account, Arc::new(|_: &str| Err("stopped".into())));
        let stopped = asked(&h, &h.one.1, &account, &from, "back");
        points::disarm(point, &account);
        assert!(stopped.is_err(), "{stopped:?}");
        let whole = h.one.1.journal(&account).unwrap();
        let close = whole.last().and_then(meridian_bor::journal::moved_of);
        assert_eq!(close.expect("its close last").to_partition, from);
        assert_eq!(old.journal(&account).unwrap(), whole);
    });
    blocking(move || drop((old, h)));
}

/// The record silent as a move reads where the partitions are: refused in
/// time, to be asked again, and nothing closed.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn a_move_whose_read_of_the_partitions_is_unanswered_closes_nothing() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(0, 0));
    let account = accounts_in("ACC-UNREAD", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let groups = Groups::new(1, 2).unwrap();
        let member = Spread::new(reading(&h, groups), groups);
        // Its database's own entries of the account, the record not asked.
        let entries = || h.one.1.database(1).journal(&account).unwrap();
        let before = entries();
        // The list of the items never answers; every other read does.
        let mut record = postgres::Client::connect(&h.record, postgres::NoTls).unwrap();
        let answers: String = record
            .query_one(
                "SELECT pg_get_functiondef('ownership_list_items'::regproc)",
                &[],
            )
            .unwrap()
            .get(0);
        let body = "AS $function$";
        assert!(answers.contains(body), "{answers}");
        let silent = answers.replacen(body, &format!("{body} SELECT pg_sleep(20);"), 1);
        record.batch_execute(&silent).unwrap();
        let began = std::time::Instant::now();
        let refused = asked(&h, &member, &account, &to, "there");
        assert!(began.elapsed() < std::time::Duration::from_secs(10));
        assert!(
            matches!(&refused, Err(StoreError::RecordUnread(why)) if why.contains("ask again")),
            "{refused:?}"
        );
        assert_eq!(entries(), before, "nothing closed");
        assert_eq!(account_causes(&h, &account), ["first-placement"]);
        record.batch_execute(&answers).unwrap();
        drop(member);
        // The read given up on still sleeps, and keeps its last clone: dropped
        // here, once its session lets go of what it reads.
        h.record.drop_now();
    });
    blocking(move || drop(h));
}

/// Group 0's seat taken again in the record and no head raised by it yet,
/// as a take cut off leaves it: its never-moved partitions' heads are at an
/// earlier epoch than their rows. Every entry of theirs is where their rows
/// say all the same, so another group's account is moved, not held for a
/// take that may never end.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn an_account_is_moved_while_another_groups_take_has_raised_no_head() {
    let h = blocking(two_databases);
    let (from, to) = (partition_of(1, 0), partition_of(1, 1));
    let account = accounts_in("ACC-TAKE-CUT", &from, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    blocking(|| {
        let theirs = partition_of(0, 0);
        let (_, taken) = seat_taken(&h.record, 0, 2);
        let row = taken.items.iter().find(|held| held.item == theirs);
        let row = &row.expect("group 0's partition").assigned;
        let head: i64 = postgres::Client::connect(&h.urls[0], postgres::NoTls)
            .unwrap()
            .query_one(
                "SELECT epoch FROM book_partition_head WHERE partition = $1",
                &[&theirs],
            )
            .unwrap()
            .get(0);
        assert!(row.token.epoch > head as u64, "{row:?}, its head at {head}");
        assert_eq!(row.closed_sequence, None, "never moved");
        let moved = asked(&h, &h.one.1, &account, &to, "there").expect("moved");
        assert_eq!(
            (moved.from_partition, moved.to_partition),
            (from, to.clone())
        );
        assert_eq!(held_in(&h, &account), Some(to));
    });
    blocking(move || drop(h));
}
