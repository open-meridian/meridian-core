//! Rows PR 1b: what an aborted move of a partition between databases copied
//! into its target is let go there by the ownership record's word (M2 4.2,
//! Abort; DL 2026-12-22, "rows PR 1b session 3's traces", ruling 3): the
//! partition's row open and naming another database, whatever the target's
//! own head says.

use super::moves::{
    group_zeros, mover_of, mover_over, now, placed_in, seated_databases, stopped_at,
};
use super::*;
use meridian_bor::partition_moves::{Asked, Ended, Mover};
use meridian_bor::spread::Spread;
use meridian_changes::moves::points;

/// The accounts whose row in the database at `url` names `partition`.
fn naming(url: &Scratch, partition: &str) -> Vec<String> {
    postgres::Client::connect(url, postgres::NoTls)
        .unwrap()
        .query(
            "SELECT account_id FROM book_account WHERE partition = $1 ORDER BY account_id",
            &[&partition],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A book of two groups over `count` databases, an account written in a
/// partition of group 0's, and that partition's first move to group 1's
/// database stopped once its copies were made, and aborted in the record.
fn aborted_move(
    tag: &str,
    count: usize,
) -> (
    Vec<Scratch>,
    Vec<Arc<PostgresStore>>,
    Scratch,
    String,
    String,
) {
    let (urls, stores, record) = seated_databases(tag, count);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    stopped_at(&mover, "book.switch.copied", &partition);
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to),
        (0, Some(0), None),
        "aborted in the record"
    );
    (urls, stores, record, partition, account)
}

/// `mover`'s move of `partition` to group 1 stopped once its copies are
/// made, aborted in the record, and stopped again before it lets them go.
pub(super) fn aborted_with_its_copies_left(mover: &Mover, partition: &str) {
    points::arm(
        "book.forget.listed",
        partition,
        Arc::new(|_: &str| Err("the mover stopped here".into())),
    );
    stopped_at(mover, "book.switch.copied", partition);
    points::disarm("book.forget.listed", partition);
}

/// Two databases: the target was never written, its head of the partition
/// as its database was made. Before, that head, open and naming the
/// partition's owner, was taken for one written there: the copies stayed,
/// for good, the sweep letting go only beside a head let go.
#[test]
fn an_aborted_moves_copies_are_let_go_in_a_target_never_written() {
    let (urls, stores, record, partition, account) = aborted_move("bor_copies_abort", 2);
    assert_eq!(naming(&urls[1], &partition), [] as [String; 0]);
    assert_eq!(naming(&urls[0], &partition), std::slice::from_ref(&account));
    super::seats::act_once(stores[0].as_ref(), &account).expect("written on where it is");
    // And the next move takes it there, whole.
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    let ran = mover.run(&partition, 1, &Asked::default());
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    assert_eq!(naming(&urls[1], &partition), std::slice::from_ref(&account));
    // Its source keeps them until the target's own writer opened it (M2 4.2
    // step 5), and the sweep after lets them go.
    assert_eq!(mover.let_go_copies(&partition).unwrap(), 0);
    assert_eq!(naming(&urls[0], &partition), std::slice::from_ref(&account));
    let of: Vec<&str> = urls.iter().map(|url| &**url).collect();
    let (_, opened) = super::moved_in::open_asked_of_its_writer(&of, &record, &partition);
    assert!(matches!(opened, Ok(Some(_))), "{opened:?}");
    assert_eq!(mover.let_go_copies(&partition).unwrap(), 1);
    assert_eq!(naming(&urls[1], &partition), [account]);
    assert_eq!(naming(&urls[0], &partition), [] as [String; 0]);
}

/// The same found by a sweep: a move whose mover stopped with its copies
/// made and the record left `moving`, undone from the record by the next
/// holder of its seat.
#[test]
fn a_move_undone_from_the_record_lets_its_copies_go_in_a_target_never_written() {
    let (urls, stores, record) = seated_databases("bor_copies_undone", 2);
    let partition = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &partition, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let (first, silent) = super::sweep::silenced_mover(&stores, &record);
    // Stopped with its copies made, and nothing said in the record since.
    points::arm(
        "book.forget.listed",
        &partition,
        Arc::new(move |_: &str| {
            silent();
            Err("the mover stopped here".into())
        }),
    );
    stopped_at(&first, "book.switch.copied", &partition);
    points::disarm("book.forget.listed", &partition);
    let row = now(&record, &partition);
    assert!(row.moving_to.is_some(), "left moving: {row:?}");
    assert_eq!(naming(&urls[1], &partition), std::slice::from_ref(&account));
    let next = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        super::moves::taken_by(&record, "bor-0-next"),
    );
    assert!(next.finish_or_undo().is_empty(), "nothing moved");
    let row = now(&record, &partition);
    assert_eq!((row.database, row.moving_to), (Some(0), None), "undone");
    assert_eq!(naming(&urls[1], &partition), [] as [String; 0]);
    assert_eq!(naming(&urls[0], &partition), [account]);
}

/// `account` as the database at `from` holds it, held by the one at `to` in
/// `partition`, the furthest on there: where an account's own move takes it.
fn held_in(from: &Scratch, to: &Scratch, account: &str, partition: &str) {
    let mut source = postgres::Client::connect(from, postgres::NoTls).unwrap();
    let mut target = postgres::Client::connect(to, postgres::NoTls).unwrap();
    for table in ["book_account", "book_attributes"] {
        let rows = source
            .query(
                &format!("SELECT to_jsonb(t)::text FROM {table} t WHERE account_id = $1"),
                &[&account],
            )
            .unwrap();
        for row in rows {
            let row: String = row.get(0);
            target
                .execute(
                    &format!(
                        "INSERT INTO {table}
                         SELECT * FROM jsonb_populate_record(NULL::{table}, $1::text::jsonb)"
                    ),
                    &[&row],
                )
                .unwrap();
        }
    }
    target
        .execute(
            "UPDATE book_account SET partition = $2 WHERE account_id = $1",
            &[&account, &partition],
        )
        .unwrap();
    target
        .execute(
            "UPDATE book_partition_head SET sequence = 1, writer_group = 0 WHERE partition = $1",
            &[&partition],
        )
        .unwrap();
}

/// Three databases, and the account moved on to the third since: a read of
/// every account answers it once, from there. Before, the copy the aborted
/// move left in its target, naming a partition its source writes and no
/// longer holding the account, was taken for an account between its move's
/// close and its open, and read there too: stale beside the right one.
#[test]
fn an_account_is_read_once_after_an_aborted_move_copied_it_and_it_moved_on() {
    let (urls, stores, record) = seated_databases("bor_copies_read", 3);
    let left = group_zeros(&record, 0);
    let account = placed_in(stores[0].as_ref(), &left, 8);
    super::seats::act_once(stores[0].as_ref(), &account).expect("written before the move");
    let mover = mover_over(
        stores.clone(),
        stores[0].groups(),
        &record,
        mover_of(&record),
    );
    aborted_with_its_copies_left(&mover, &left);
    let on = group_zeros(&record, 1);
    held_in(&urls[0], &urls[2], &account, &on);
    // The record places it there, and it is open there under its token.
    let token = now(&record, &on).token;
    for (url, set) in [
        (
            &record,
            "UPDATE ownership_assignment SET database = 2 WHERE store = 'bor' AND item = $1",
        ),
        (
            &urls[2],
            &*format!(
                "UPDATE book_partition_head SET generation = {}, epoch = {} WHERE partition = $1",
                token.generation, token.epoch
            ),
        ),
    ] {
        let mut client = postgres::Client::connect(url, postgres::NoTls).unwrap();
        assert_eq!(client.execute(set, &[&on]).unwrap(), 1);
    }
    stores[0]
        .forget_moved_out(&account, &left, &stores[2])
        .expect("let go at its source");
    assert_eq!(naming(&urls[0], &left), [] as [String; 0]);
    assert_eq!(naming(&urls[1], &left), std::slice::from_ref(&account));
    assert_eq!(naming(&urls[2], &on), std::slice::from_ref(&account));
    // The member's look at the owners, as its timer makes.
    PostgresStore::read_owners_from(&stores).unwrap();
    let spread = Spread::new(stores.clone(), stores[0].groups());
    assert_eq!((spread.of(&left), spread.of(&on)), (0, 2));
    let read = spread
        .attributes(&meridian_bor::store::AttributesRead {
            scope: meridian_bor::store::Scope::Everything,
            account_id: String::new(),
            since: None,
            limit: 100,
            cursor: String::new(),
        })
        .unwrap();
    let answered = read
        .records
        .iter()
        .filter(|row| row.account_id == account)
        .count();
    assert_eq!(answered, 1, "{:?}", read.records);
}
