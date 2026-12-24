//! M2 4.2 step 5: a source's accounts go once its target serves them. They
//! go one at a time, and each only while the head there is still let go and
//! says so: a partition moved back meanwhile is served from them.

use super::*;
use meridian_changes::moves::points;

/// Two of one member's acts at once, at the one seat it holds.
pub(super) fn both_by(moved: &MovedAcross, holder: &str) -> [Mover; 2] {
    let seat = taken_by(&moved.record, holder);
    [seat.clone(), seat].map(|seat| {
        let groups = moved.stores[0].groups();
        mover_over(moved.stores.clone(), groups, &moved.record, seat)
    })
}

fn mover_by(moved: &MovedAcross, holder: &str) -> Mover {
    mover_over(
        moved.stores.clone(),
        moved.stores[0].groups(),
        &moved.record,
        taken_by(&moved.record, holder),
    )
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
            .forget_partition(&moved.partition, None, &|_| Ok(true))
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

/// An account's move settled, and the account moved back before its rows
/// were let go in the database it had left: its row there names another
/// partition by then, and it is that one's. Before, its rows were deleted
/// where it was open.
#[test]
fn an_account_moved_back_since_its_move_was_settled_is_kept() {
    use meridian_bor::Store as _;
    let moved = moved_across("bor_settle_back", 2);
    let (_, opened) = moved.open_asked();
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    let spread = meridian_bor::spread::Spread::new(moved.stores.clone(), moved.stores[0].groups());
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
    spread.settle_move(&moved.account).unwrap();
    meridian_changes::moves::points::disarm("book.account.left", &moved.account);
    assert_eq!(named(), [back], "let go where it is open");
    // Its row there naming the partition it left for: let go.
    losing(&moved.urls[0])
        .execute(
            "UPDATE book_account SET partition = $2 WHERE account_id = $1",
            &[&moved.account, &moved.partition],
        )
        .unwrap();
    spread.settle_move(&moved.account).unwrap();
    assert!(named().is_empty(), "{:?}", named());
}
