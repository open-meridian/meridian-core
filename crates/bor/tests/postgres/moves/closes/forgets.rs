//! M2 4.2 step 5: a source's accounts go once its target serves them. They
//! go one at a time, and each only while the head there is still let go and
//! says so: a partition moved back meanwhile is served from them.

use super::*;
use meridian_changes::moves::points;
use std::sync::Mutex;

/// Two of one member's acts at once, at the one seat it holds.
pub(super) fn both_by(moved: &MovedAcross, holder: &str) -> [Mover; 2] {
    let seat = taken_by(&moved.record, holder);
    [seat.clone(), seat].map(|seat| {
        let groups = moved.stores[0].groups();
        mover_over(moved.stores.clone(), groups, &moved.record, seat)
    })
}

/// A partition moved and opened in database 1, and moved back to database
/// 0, open there, while the first sweep is still letting its accounts go
/// from database 0. Before, the sweep went on and took them from the open
/// partition, and nothing said so.
#[test]
fn accounts_are_not_let_go_from_a_partition_moved_back_and_open_there() {
    let moved = moved_across("bor_forget_back", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let [sweeping, back] = both_by(&moved, "bor-0-sweeps");
    points::arm(
        "book.forget.marked",
        &moved.partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            points::disarm("book.forget.marked", partition);
            let ran = back.run(partition, 0, &Asked::default());
            assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
            Ok(())
        }),
    );
    let gone = sweeping.let_go_copies(&moved.partition);
    points::disarm("book.forget.marked", &moved.partition);
    assert_eq!(head(&moved.urls[0], &moved.partition).3, "open");
    assert!(
        moved.accounts(0).contains(&moved.account),
        "taken from an open partition: {gone:?}"
    );
    assert!(moved.stores[0].read_owner(&moved.partition).unwrap());
    super::super::super::seats::act_once(moved.stores[0].as_ref(), &moved.account)
        .expect("written with what the account holds");
}

/// An open head is never marked, and its accounts stay. Before, they went,
/// the mark having changed nothing.
#[test]
fn accounts_of_an_open_partition_are_never_let_go() {
    let moved = moved_across("bor_forget_open", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let was = moved.accounts(1);
    assert!(was.contains(&moved.account), "{was:?}");
    assert_eq!(
        moved.stores[1]
            .forget_partition(&moved.partition, None, &|_| Ok(Some(&*moved.stores[1])))
            .unwrap(),
        0
    );
    assert_eq!(moved.accounts(1), was, "taken from an open partition");
}

/// A move undone whose target's head can't be read: what it copied there is
/// kept, for a sweep that can. Before, a head not read was taken for one
/// not written, and the copy's accounts went.
#[test]
fn a_copy_whose_head_is_not_read_keeps_its_accounts() {
    let moved = moved_across("bor_forget_unread", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let point = "book.move.intended";
    points::arm(
        point,
        &moved.partition,
        Arc::new(|_: &str| -> Result<(), String> { Err("the mover stopped here".into()) }),
    );
    let ran = mover_by(&moved, "bor-0-back").run(&moved.partition, 0, &Asked::default());
    points::disarm(point, &moved.partition);
    assert!(ran.is_err(), "{ran:?}");
    let mut client = losing(&moved.urls[0]);
    client
        .batch_execute("ALTER TABLE book_partition_head RENAME TO heads_away")
        .unwrap();
    assert!(moved.stores[0].tip(&moved.partition).is_err(), "not read");
    moved.sweep("bor-0-undoes");
    client
        .batch_execute("ALTER TABLE heads_away RENAME TO book_partition_head")
        .unwrap();
    assert_eq!(now(&moved.record, &moved.partition).moving_to, None);
    assert!(
        moved.accounts(0).contains(&moved.account),
        "let go, its head not read"
    );
}

/// `N` more accounts with a row in database `d` of `moved`, in its account's
/// partition and after it in order.
fn also_placed<const N: usize>(moved: &MovedAcross, d: usize) -> [String; N] {
    std::array::from_fn(|n| {
        let account = format!("{}-{n}", moved.account);
        losing(&moved.urls[d])
            .execute(
                "INSERT INTO book_account (account_id, partition, placement_key)
                 VALUES ($1, $2, $1)",
                &[&account, &moved.partition],
            )
            .unwrap();
        account
    })
}

/// An account whose rows take longer to delete than a let-go waits for a
/// copy's lock is let go, and so is the one after it. Before, that wait's
/// bound was each delete's too: the account was cancelled at every sweep,
/// and it and those after it stayed for good.
#[test]
fn an_account_with_much_to_delete_is_let_go_and_so_are_those_after_it() {
    let moved = moved_across("bor_forget_long", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let [after] = also_placed(&moved, 0);
    assert_eq!(moved.accounts(0), [moved.account.clone(), after]);
    losing(&moved.urls[0])
        .batch_execute(&format!(
            "CREATE FUNCTION takes_long() RETURNS trigger LANGUAGE plpgsql AS
             $$ BEGIN PERFORM pg_sleep(1.5); RETURN OLD; END $$;
             CREATE TRIGGER takes_long BEFORE DELETE ON book_account
                FOR EACH ROW WHEN (OLD.account_id = '{}') EXECUTE FUNCTION takes_long()",
            moved.account
        ))
        .unwrap();
    let gone = mover_by(&moved, "bor-0-sweeps").let_go_copies(&moved.partition);
    gone.expect("let go, however long an account takes");
    assert_eq!(moved.accounts(0), [""; 0], "every one let go");
}

/// An account's move settled, and the account moved back before its rows
/// were let go in the database it had left: its row there names another
/// partition by then, and it is that one's. Before, its rows were deleted
/// where it was open.
#[test]
fn an_account_moved_back_since_its_move_was_settled_is_kept() {
    let moved = moved_across("bor_settle_back", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    // As a settle that read the row there a moment ago asks it.
    let let_go =
        || moved.stores[0].forget_moved_out(&moved.account, &moved.partition, &moved.stores[1]);
    let back = group_zeros(&moved.record, 1);
    let named = || -> Vec<String> {
        losing(&moved.urls[0])
            .query(
                "SELECT partition FROM book_account WHERE account_id = $1",
                &[&moved.account],
            )
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect()
    };
    assert_eq!(
        named(),
        std::slice::from_ref(&moved.partition),
        "left there"
    );
    let (url, account, to) = (
        moved.urls[0].to_string(),
        moved.account.clone(),
        back.clone(),
    );
    meridian_changes::moves::points::arm(
        "book.account.left",
        &moved.account,
        Arc::new(move |_: &str| -> Result<(), String> {
            losing(&url)
                .execute(
                    "UPDATE book_account SET partition = $2 WHERE account_id = $1",
                    &[&account, &to],
                )
                .unwrap();
            Ok(())
        }),
    );
    let_go().unwrap();
    meridian_changes::moves::points::disarm("book.account.left", &moved.account);
    assert_eq!(named(), [back], "let go where it is open");
    // Its row there naming the partition it left for: let go.
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_account SET partition = $2 WHERE account_id = $1",
            &[&moved.account, &moved.partition],
        )
        .unwrap();
    let_go().unwrap();
    assert!(named().is_empty(), "{:?}", named());
}

/// Held unserved until it is reconciled, as a reconcile holds one (M2 4.7).
fn held_until_reconciled(store: &PostgresStore, partition: &str) {
    store.hold_one(
        partition,
        format!("{partition} is held: not reconciled yet"),
    );
}

/// As the let-go of `partition`'s accounts lists them, `home` holds it
/// unserved: `act` runs with that so.
fn held_within_the_let_go(home: &Arc<PostgresStore>, partition: &str, act: impl FnOnce()) {
    let (home, reached) = (Arc::clone(home), Arc::new(Mutex::new(false)));
    let then = Arc::clone(&reached);
    points::arm(
        "book.forget.listed",
        partition,
        Arc::new(move |partition: &str| -> Result<(), String> {
            held_until_reconciled(&home, partition);
            *then.lock().unwrap() = true;
            Ok(())
        }),
    );
    act();
    points::disarm("book.forget.listed", partition);
    assert!(*reached.lock().unwrap(), "let go of nothing");
}

/// A partition moved home and held unserved there until it is reconciled
/// is not known to be whole there: what it left in its source stays until
/// it is served. Before, the move's own let-go took it.
#[test]
fn a_moves_source_keeps_its_accounts_while_its_target_is_held_unserved() {
    let moved = moved_across("bor_forget_held_moved", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let back = mover_by(&moved, "bor-0-back");
    held_within_the_let_go(&moved.stores[0], &moved.partition, || {
        let ran = back.run(&moved.partition, 0, &Asked::default());
        assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    });
    assert!(moved.accounts(1).contains(&moved.account), "let go");
    moved.stores[0].serve([moved.partition.as_str()]);
    assert_eq!(back.let_go_copies(&moved.partition).unwrap(), 1);
    assert!(moved.accounts(1).is_empty(), "served: let go");
}

/// The same of what an aborted move copied, its source held unserved.
#[test]
fn an_aborted_moves_copies_stay_while_its_source_is_held_unserved() {
    let moved = written_in_the_first("bor_forget_held_aborted", 2);
    let mover = mover_by(&moved, "bor-0-moves");
    held_within_the_let_go(&moved.stores[0], &moved.partition, || {
        stopped_at(&mover, "book.switch.copied", &moved.partition);
    });
    assert!(moved.accounts(1).contains(&moved.account), "let go");
    moved.stores[0].serve([moved.partition.as_str()]);
    assert_eq!(mover.let_go_copies(&moved.partition).unwrap(), 1);
    assert!(moved.accounts(1).is_empty(), "served: let go");
}

/// The same of one undone after its source let go: the hold it met there
/// is asked before the undo's own takes its place.
#[test]
fn an_undone_moves_copies_stay_where_its_source_was_held_unserved() {
    let moved = written_in_the_first("bor_forget_held_undone", 2);
    let (first, silent) = super::super::super::sweep::silenced_mover(&moved.stores, &moved.record);
    // Its switch in the record not made, its source let go.
    points::arm(
        "book.switch.committed",
        &moved.partition,
        Arc::new(move |_: &str| -> Result<(), String> {
            silent();
            Ok(())
        }),
    );
    let ran = first.run(&moved.partition, 1, &Asked::default());
    points::disarm("book.switch.committed", &moved.partition);
    assert!(ran.is_err(), "stopped before its switch: {ran:?}");
    // Its copy not known to be whole: not to be finished.
    losing(&moved.urls[1])
        .execute(
            "UPDATE book_partition_head SET copy_whole = false WHERE partition = $1",
            &[&moved.partition],
        )
        .unwrap();
    let next = mover_by(&moved, "bor-0-next");
    held_until_reconciled(&moved.stores[0], &moved.partition);
    assert!(next.finish_or_undo().is_empty(), "nothing moved");
    let row = now(&moved.record, &moved.partition);
    assert_eq!((row.database, row.moving_to), (Some(0), None), "undone");
    assert!(moved.accounts(1).contains(&moved.account), "let go");
}
