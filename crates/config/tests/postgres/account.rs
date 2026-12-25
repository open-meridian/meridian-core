//! An account's partition in the record (M2 2.2, 2.5, 4.5; v32 item 1):
//! the first placement, the accounts' seed from the book's journals and the
//! read on a miss (configuration migration 0041); an account's move, one
//! compare-and-set on its row (0043; DL 2026-12-20, 4e option B).

use super::assignment::{changed_after, item, last_change};
use super::ownership::{client, seed, take};
use super::*;
use meridian_changes::assignment;

/// The book's partitions `names` as items of one writer group in database
/// 0, as the book's seed leaves them.
fn book_partitions(record: &mut postgres::Client, names: &[&str]) {
    seed(record, "bor", 1, 0, 2).unwrap();
    for name in names {
        assignment::seed(record, &item("bor", name), 0, 0, 2).unwrap();
    }
}

/// M2 4.5: a first placement is the account's row and its change row; the
/// row is unique, so a second first placement answers the first's
/// partition and writes nothing; the read on a miss answers it, and none
/// for an account never placed.
#[test]
fn a_first_placement_is_unique_and_recorded_once() {
    use meridian_changes::account;
    let (url, _store) = store_at("own_account_placed");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0", "P1"]);
    let before = last_change(&mut record);
    assert_eq!(account::place(&mut record, "ACC-1", "P1").unwrap(), "P1");
    assert_eq!(
        account::place(&mut record, "ACC-1", "P0").unwrap(),
        "P1",
        "fixed at its first placement"
    );
    assert_eq!(
        changed_after(&mut record, before),
        vec![(
            "account:ACC-1".to_string(),
            None,
            "P1".to_string(),
            "first-placement".to_string()
        )]
    );
    assert_eq!(
        account::now(&mut record, "ACC-1").unwrap().as_deref(),
        Some("P1")
    );
    assert_eq!(account::now(&mut record, "ACC-2").unwrap(), None);
}

/// M2 4.5: an account is placed only in a partition the record holds for
/// the book; one named in none is refused by name and nothing is written.
#[test]
fn a_placement_in_a_partition_the_record_does_not_hold_is_refused() {
    use meridian_changes::account::{self, PLACEMENT_REFUSED};
    let (url, _store) = store_at("own_account_nowhere");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0"]);
    let before = last_change(&mut record);
    let refused = account::place(&mut record, "ACC-1", "P9").expect_err("no such partition");
    assert!(
        refused.starts_with(PLACEMENT_REFUSED) && refused.contains("P9"),
        "{refused}"
    );
    assert_eq!(last_change(&mut record), before, "nothing recorded");
    assert_eq!(account::now(&mut record, "ACC-1").unwrap(), None);
}

/// M2 2.5 ("account rows from the journals' close and open entries";
/// "re-runnable"): the accounts' seed makes each row once, with its change
/// row, and a run again makes none; an account the journals name open in
/// two partitions is refused by name, and a refused batch writes nothing.
#[test]
fn the_accounts_seed_is_re_runnable_and_never_guesses_a_partition() {
    use meridian_changes::account::{self, SEED_REFUSED};
    let (url, _store) = store_at("own_account_seed");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0", "P1"]);
    let placed = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(account, partition)| (account.to_string(), partition.to_string()))
            .collect()
    };
    let before = last_change(&mut record);
    assert_eq!(
        account::seed(&mut record, &placed(&[("ACC-B", "P1"), ("ACC-A", "P0")]))
            .unwrap()
            .made,
        2
    );
    assert_eq!(
        account::seed(&mut record, &placed(&[("ACC-A", "P0"), ("ACC-B", "P1")]))
            .unwrap()
            .made,
        0,
        "a run again makes nothing"
    );
    let seeded = last_change(&mut record);
    assert_eq!(
        changed_after(&mut record, before),
        vec![
            (
                "account:ACC-A".to_string(),
                None,
                "P0".to_string(),
                "seed".to_string()
            ),
            (
                "account:ACC-B".to_string(),
                None,
                "P1".to_string(),
                "seed".to_string()
            ),
        ]
    );
    let said = "more than one partition";
    let refused =
        account::seed(&mut record, &placed(&[("ACC-C", "P0"), ("ACC-C", "P1")])).expect_err(said);
    assert!(
        refused.starts_with(SEED_REFUSED) && refused.contains(said),
        "{said}: {refused}"
    );
    assert_eq!(last_change(&mut record), seeded, "nothing recorded");
    assert_eq!(account::now(&mut record, "ACC-C").unwrap(), None);
    assert_eq!(
        account::now(&mut record, "ACC-A").unwrap().as_deref(),
        Some("P0")
    );
}

/// M2 4.5 ("which wins, in normal running: the record's row"), 2.5
/// (re-runnable), review-b1-rows-1-2 F3: a seed run again whose journals
/// place an account elsewhere than the record -- a move caught between its
/// close and the record's switch, or one the record lags -- keeps the
/// record's row, writes no change row for it, and reports the difference;
/// the rest of the batch is seeded.
#[test]
fn a_seed_run_again_keeps_the_records_partition_and_reports_the_difference() {
    use meridian_changes::account::{self, Seeded};
    let (url, _store) = store_at("own_account_rerun");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0", "P1"]);
    let placed = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(account, partition)| (account.to_string(), partition.to_string()))
            .collect()
    };
    account::seed(&mut record, &placed(&[("ACC-A", "P0")])).unwrap();
    let before = last_change(&mut record);
    let seeded = account::seed(&mut record, &placed(&[("ACC-A", "P1"), ("ACC-D", "P0")]))
        .expect("the record's row wins: kept, not refused");
    assert_eq!(
        seeded,
        Seeded {
            made: 1,
            differences: vec![
                "account ACC-A: this database's journals place it in partition P1, and the \
                 record places it in P0: the record's row is kept (M2 4.5)"
                    .to_string()
            ],
        }
    );
    assert_eq!(
        changed_after(&mut record, before),
        vec![(
            "account:ACC-D".to_string(),
            None,
            "P0".to_string(),
            "seed".to_string()
        )],
        "ACC-A's row unchanged, so no change row"
    );
    assert_eq!(
        account::now(&mut record, "ACC-A").unwrap().as_deref(),
        Some("P0")
    );
}

/// M2 4.5 sizing (DL 2026-11-28 P5: 100k accounts at v32): the seed takes
/// a batch of ten thousand accounts in one call, each row with its change
/// row, numbered without a hole.
#[test]
fn the_accounts_seed_takes_a_batch_in_one_call() {
    use meridian_changes::account;
    let (url, _store) = store_at("own_account_batch");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0", "P1", "P2"]);
    let before = last_change(&mut record);
    let placed: Vec<(String, String)> = (0..10_000)
        .map(|n| (format!("ACC-{n:05}"), format!("P{}", n % 3)))
        .collect();
    assert_eq!(account::seed(&mut record, &placed).unwrap().made, 10_000);
    assert_eq!(last_change(&mut record), before + 10_000);
    let (rows, lowest, highest): (i64, i64, i64) = {
        let row = record
            .query_one(
                "SELECT count(*), min(sequence), max(sequence) FROM ownership_change
                  WHERE sequence > $1 AND what LIKE 'account:%'",
                &[&before],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    };
    assert_eq!(
        (rows, lowest, highest),
        (10_000, before + 1, before + 10_000)
    );
    assert_eq!(
        account::now(&mut record, "ACC-09998").unwrap().as_deref(),
        Some("P2")
    );
}

/// M2 2.4 (T14), the 2026-12-14 consensus on the rows plan: every row a
/// seed writes is marked backfilled, an account's with its open entry's
/// time as its valid time and none (a gap) where the journals keep none;
/// a first placement's is not. A reader of the history reads the rows not
/// backfilled by their own index, never paging through the seeded ones.
#[test]
fn a_seeds_rows_are_marked_backfilled_with_their_valid_time() {
    use meridian_changes::account::{self, Placed};
    let (url, _store) = store_at("own_account_backfill");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0", "P1"]);
    let before = last_change(&mut record);
    let placed = vec![
        Placed {
            account: "ACC-OPENED".into(),
            partition: "P1".into(),
            valid_from_ns: Some(1_700_000_000_000_000_000),
        },
        Placed {
            account: "ACC-CLOSED".into(),
            partition: "P0".into(),
            valid_from_ns: None,
        },
    ];
    assert_eq!(
        account::seed_valid_from(&mut record, &placed).unwrap().made,
        2
    );
    assert_eq!(account::place(&mut record, "ACC-NEW", "P0").unwrap(), "P0");
    let rows: Vec<(String, String, bool, Option<i64>)> = record
        .query(
            "SELECT what, cause, backfilled, valid_from_ns FROM ownership_change
              WHERE sequence > $1 ORDER BY sequence",
            &[&before],
        )
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
        .collect();
    assert_eq!(
        rows,
        vec![
            ("account:ACC-CLOSED".into(), "seed".into(), true, None),
            (
                "account:ACC-OPENED".into(),
                "seed".into(),
                true,
                Some(1_700_000_000_000_000_000)
            ),
            (
                "account:ACC-NEW".into(),
                "first-placement".into(),
                false,
                None
            ),
        ]
    );
    let indexed: bool = record
        .query_one(
            "SELECT pg_get_expr(i.indpred, i.indrelid) = '(NOT backfilled)'
               FROM pg_index i
               JOIN pg_class c ON c.oid = i.indexrelid
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE n.nspname = current_schema()
                AND c.relname = 'ownership_change_not_backfilled'",
            &[],
        )
        .unwrap()
        .get(0);
    assert!(
        indexed,
        "the history's read of rows not backfilled has its index"
    );
}

/// M2 2.5: an account is placed in a partition the record holds for the
/// book. A move closed toward another database's partition names an item
/// that database seeds later, so the seed takes it and the check, once
/// every database has seeded, refuses one no database seeded, by name.
#[test]
fn the_check_refuses_an_account_in_a_partition_no_database_seeded() {
    use meridian_changes::account;
    let (url, _store) = store_at("own_account_check");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0"]);
    let placed = vec![
        ("ACC-C".to_string(), "P0".to_string()),
        ("ACC-D".to_string(), "P7".to_string()),
    ];
    assert_eq!(account::seed(&mut record, &placed).unwrap().made, 2);
    let refused = meridian_changes::seat::check_seed(&mut record, "bor").expect_err("P7");
    assert!(
        refused.contains("account seed refused: account ACC-D is placed in partition P7")
            && refused.contains("no database of the book seeded it"),
        "{refused}"
    );
    assignment::seed(&mut record, &item("bor", "P7"), 0, 0, 2).unwrap();
    meridian_changes::seat::check_seed(&mut record, "bor").expect("every partition seeded");
}

/// T12 (M2 6.1, 4.5; rows part 3b): a first placement, and the read on a
/// miss, whose statement on the record runs past its timeout are refused
/// naming the control database, as a take is: no first placement can
/// happen until it answers. Before, they were refused as any failed
/// statement, the control database not named.
#[test]
fn a_placement_and_a_miss_on_a_silent_record_name_the_control_database() {
    use meridian_changes::account;
    use meridian_changes::seat::CONTROL_SILENT;
    let (url, _store) = store_at("own_account_silent");
    let mut record = client(&url);
    book_partitions(&mut record, &["P0"]);
    let mut bounded = client(&url);
    bounded
        .batch_execute("SET statement_timeout = 300")
        .unwrap();
    record
        .batch_execute("BEGIN; LOCK TABLE ownership_account IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let placed = account::place(&mut bounded, "ACC-silent", "P0").expect_err("the record silent");
    assert!(placed.contains(CONTROL_SILENT), "{placed}");
    let read = account::now(&mut bounded, "ACC-silent").expect_err("the record silent");
    assert!(read.contains(CONTROL_SILENT), "{read}");
    record.batch_execute("ROLLBACK").unwrap();
    assert_eq!(
        account::place(&mut bounded, "ACC-silent", "P0").unwrap(),
        "P0"
    );
}

/// The book's partitions P0 and P2 in writer group 0 and P1 in group 1,
/// each group's seat taken (`bor-0`, `bor-1`), and ACC-1 placed in P0:
/// the record, and each seat's holder at its token.
pub(super) fn moving_accounts(tag: &str) -> (Scratch, PostgresStore, [assignment::Mover; 2]) {
    use meridian_changes::account;
    let (url, kept) = store_at(tag);
    let mut record = client(&url);
    seed(&mut record, "bor", 2, 0, 4).unwrap();
    seed(&mut record, "bor", 2, 1, 9).unwrap();
    let holder = |record: &mut postgres::Client, group: i32, epoch: i64| {
        let name = format!("bor-{group}");
        let (generation, epoch) = take(record, "bor", group, 2, (None, epoch), &name).unwrap();
        assignment::Mover {
            holder: name,
            seat: meridian_changes::token::Token {
                generation: generation as u32,
                epoch: epoch as u64,
            },
        }
    };
    let holders = [holder(&mut record, 0, 4), holder(&mut record, 1, 9)];
    for (name, group) in [("P0", 0), ("P1", 1), ("P2", 0)] {
        assignment::seed(&mut record, &item("bor", name), group, group, 2).unwrap();
    }
    assert_eq!(account::place(&mut record, "ACC-1", "P0").unwrap(), "P0");
    (url, kept, holders)
}

/// ACC-1's newest change, as its mover reads it.
pub(super) fn newest(url: &str) -> Option<i64> {
    meridian_changes::account::last_change(&mut client(url), "ACC-1").unwrap()
}

fn refused_move(answer: Result<String, assignment::NotSet>) -> String {
    match answer {
        Err(assignment::NotSet::Refused(words)) => words,
        other => panic!("not refused: {other:?}"),
    }
}

/// DL 2026-12-20, 4e option B (M2 4.2's last paragraph, 4.5): an account's
/// move is one compare-and-set on its row, partition from -> to, won by
/// the holder of the seat of the source partition's writer group, and one
/// change row, `AccountMoved`. Before, the record had no such call and an
/// account's row never moved.
#[test]
fn an_accounts_move_is_one_compare_and_set_won_by_the_source_groups_seat_holder() {
    use meridian_changes::account;
    let (url, _store, [zero, one]) = moving_accounts("own_account_move");
    let open = super::assignment::opener(&url);
    let mut record = client(&url);
    let before = last_change(&mut record);
    assert_eq!(
        account::move_to(
            &Default::default(),
            &open,
            "ACC-1",
            "P0",
            "P1",
            &zero,
            newest(&url)
        )
        .unwrap(),
        "P1"
    );
    assert_eq!(
        account::now(&mut record, "ACC-1").unwrap().as_deref(),
        Some("P1")
    );
    assert_eq!(
        changed_after(&mut record, before),
        vec![(
            "account:ACC-1".to_string(),
            Some("P0".to_string()),
            "P1".to_string(),
            "AccountMoved".to_string()
        )]
    );
    // From P1, group 1's: its seat's holder moves it on.
    assert_eq!(
        account::move_to(
            &Default::default(),
            &open,
            "ACC-1",
            "P1",
            "P2",
            &one,
            newest(&url)
        )
        .unwrap(),
        "P2"
    );
}

/// DL 2026-12-20, 4e option B: an account's move is refused by name, and
/// writes nothing, for an account the record holds no row of, a stale
/// `from` (another moved it), a member not holding the source partition's
/// group's seat, a partition the record does not hold, and one partition
/// named twice. The switch no longer records `AccountMoved`: an account's
/// move is never a switch of an item. Before, none of it was refused.
#[test]
fn an_accounts_move_is_refused_by_name_for_each_row_or_seat_not_as_read() {
    use meridian_changes::account::{self, MOVE_REFUSED};
    let (url, _store, [zero, one]) = moving_accounts("own_account_move_no");
    let open = super::assignment::opener(&url);
    let mut record = client(&url);
    let before = last_change(&mut record);
    for (account, from, to, holder, says) in [
        (
            "ACC-9",
            "P0",
            "P1",
            &zero,
            "the record holds no row of account ACC-9",
        ),
        (
            "ACC-1",
            "P2",
            "P1",
            &zero,
            "account ACC-1 is in partition P0 now, not P2",
        ),
        (
            "ACC-1",
            "P0",
            "P1",
            &one,
            "partition P0's writer group 0 seat is bor-0@",
        ),
        (
            "ACC-1",
            "P0",
            "P9",
            &zero,
            "no book partition P9 to move account ACC-1 to",
        ),
        ("ACC-1", "P0", "P0", &zero, "not P0 and P0"),
    ] {
        let words = refused_move(account::move_to(
            &Default::default(),
            &open,
            account,
            from,
            to,
            holder,
            account::last_change(&mut record, account).unwrap(),
        ));
        assert!(
            words.starts_with(MOVE_REFUSED) && words.contains(says),
            "{says}: {words}"
        );
    }
    let (generation, epoch) = zero.seat.stored().unwrap();
    let switched = record.query_one(
        "SELECT generation, epoch
           FROM ownership_move_switch('bor', 'P0', 0, 0, 4, 1, 1, 'AccountMoved', 'bor-0', $1, $2, 7)",
        &[&generation, &epoch],
    );
    let words = switched
        .err()
        .and_then(|failed| failed.as_db_error().map(|db| db.message().to_string()))
        .unwrap_or_default();
    assert!(
        words.contains("records PartitionMoved, not AccountMoved"),
        "{words}"
    );
    assert_eq!(last_change(&mut record), before, "nothing written");
    assert_eq!(
        account::now(&mut record, "ACC-1").unwrap().as_deref(),
        Some("P0")
    );
}
