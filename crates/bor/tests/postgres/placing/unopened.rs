//! Rows part 5k: an account its partition's database holds no row of, as a
//! member decides an act on it (M2 4.5; DL 2026-12-20, rows part 5 item 4).

use super::*;

/// A partition of writer group 0's at two groups other than the one an
/// account starts in, and a new account its key places there.
pub(super) fn a_later_group_zero() -> (String, String) {
    let partition = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| {
            meridian_changes::groups::owner(p, 2) == 0 && p != meridian_bor::store::FIRST_PARTITION
        })
        .expect("group 0 owns a partition past the first");
    let account = account_for(&partition);
    (partition, account)
}

/// Another partition of writer group 0's than `to`: an account's move
/// within the group starts there.
pub(super) fn group_zero_but(to: &str) -> String {
    (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 0 && p != to)
        .expect("group 0 owns two partitions")
}

/// An act on `account` through `book`'s member, decided where it is
/// reached (never committed): the partition its decision was asked in,
/// or the refusal.
pub(super) fn decided_in(book: &Placing, account: &str, key: &str) -> Result<String, String> {
    let mut reached = None;
    let acted = Store::act(
        book.spread.as_ref(),
        account,
        "",
        key,
        key.as_bytes(),
        &mut |b, _| {
            reached = Some(b.partition.clone());
            Err(meridian_bor::store::StoreError::Invalid("decided".into()))
        },
    );
    match (reached, acted) {
        (Some(partition), _) => Ok(partition),
        (None, Err(refused)) => Err(format!("{refused:?}")),
        (None, Ok(_)) => Err("answered without a decision".into()),
    }
}

/// `account`, which the record holds in `to` by a cause other than its
/// first placement, while `to`'s database holds no row of it: a first
/// placement of it is refused to be asked again, naming it and `to`, and
/// places nothing; an act on it, by a member that found it there before,
/// is held, then refused the same way, and never decided.
fn held_for_its_open(book: &Placing, account: &str, to: &str) {
    match Store::place_first(book.spread.as_ref(), account, account) {
        Err(meridian_bor::store::StoreError::Held(words)) => assert!(
            words.contains(account) && words.contains(to),
            "named the account and its partition: {words}"
        ),
        other => panic!("held for its open, never placed: {other:?}"),
    }
    for url in &book.urls {
        assert_eq!(book_row(url, account), None, "nothing placed in the book");
    }
    book.spread.database(0).learn_placement(account, to);
    let began = std::time::Instant::now();
    match decided_in(book, account, "q1-held") {
        Err(refused) => assert!(
            refused.starts_with("Held(") && refused.contains(account) && refused.contains(to),
            "held, then refused naming the account and its partition: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition}, before its open"),
    }
    assert!(
        began.elapsed() >= meridian_changes::moves::hold() / 2,
        "held within the hold before it was refused"
    );
    for url in &book.urls {
        assert_eq!(book_row(url, account), None, "nothing placed in the book");
    }
}

/// DL 2026-12-20, rows part 5 item 4, Q1 (M2 4.5; 4.2 step 5): an
/// account whose move was switched in the record and not opened -- its
/// target's database holds no row of it -- is decided by the record's
/// change cause alone, with no other database's journal read: held for
/// the book's own open, then refused, naming the account and the target;
/// never placed there afresh. Before, a first placement of it made a new,
/// empty row in the target, and an act was taken for one in the partition
/// an account starts in.
#[test]
fn an_account_switched_in_the_record_and_not_opened_is_held_for_its_open_and_never_placed() {
    let book = placing("bor_q1_switched", false);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &from).unwrap();
    let holder = seat_of(&book.record, 0, 2)().expect("group 0's seat taken");
    lost_switch::switched(&mut client, &account, &from, &to, &holder);
    held_for_its_open(&book, &account, &to);
}

/// The same for a row seeded from a close whose open the journals do not
/// hold (M2 2.5; DL 2026-12-20, item 4: "a seeded row at an unopened
/// target holds"): its cause is the seed's, not a first placement's.
#[test]
fn an_account_seeded_at_a_target_not_opened_is_held_for_its_open_and_never_placed() {
    let book = placing("bor_q1_seeded", false);
    let (to, account) = a_later_group_zero();
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::seed(&mut client, &[(account.clone(), to.clone())]).unwrap();
    held_for_its_open(&book, &account, &to);
}

/// Q1's other half (M2 4.5): an account the record placed first in a
/// partition whose database holds no row of it -- its writer stopped
/// between the two rows -- is placed again there by its next act, which
/// a member that found it there before decides in that partition, no
/// other database asked. Before, no other database holding a row of it,
/// it was taken for one in the partition an account starts in.
#[test]
fn an_account_placed_first_in_the_record_alone_is_acted_on_where_the_record_holds_it() {
    let book = placing("bor_q1_first", false);
    let (to, account) = a_later_group_zero();
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &to).unwrap();
    book.spread.database(0).learn_placement(&account, &to);
    assert_eq!(
        decided_in(&book, &account, "q1-placed"),
        Ok(to.clone()),
        "decided where the record placed it"
    );
}

/// DL 2026-12-20, rows part 5 item 4 ("a silent record on a miss refuses
/// retryably, naming the control database, and never falls to Nowhere";
/// M2 section 5 rule 8, T12): with the record silent, an act on an
/// account its database holds no row of is refused, to be asked again,
/// naming the control database -- never decided, and never placed in the
/// partition an account starts in; and an account this member never found
/// is neither taken as placed nor read from another database's row. Before,
/// the record's silence was taken for no row: every other database was
/// asked, and holding none, the act was taken for one in the first
/// partition.
#[test]
fn a_miss_with_the_record_silent_is_refused_naming_the_control_database() {
    let book = placing("bor_silent_miss", true);
    let (to, account) = a_later_group_zero();
    book.spread.database(0).learn_placement(&account, &to);
    match decided_in(&book, &account, "silent-miss") {
        Err(refused) => assert!(
            refused.starts_with("RecordUnread(") && refused.contains(CONTROL_SILENT),
            "refused, naming the control database: {refused}"
        ),
        Ok(partition) => panic!("decided in {partition} with the record silent"),
    }
    for url in &book.urls {
        assert_eq!(book_row(url, &account), None, "nothing placed in the book");
    }
    let (_, unseen) = a_later_group_zero();
    postgres::Client::connect(&book.urls[1], postgres::NoTls)
        .unwrap()
        .execute(
            "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
            &[&unseen, &to],
        )
        .unwrap();
    match Store::placement_needed(book.spread.as_ref(), &unseen) {
        Err(meridian_bor::store::StoreError::RecordUnread(words)) => assert!(
            words.contains(CONTROL_SILENT),
            "refused, naming the control database: {words}"
        ),
        other => panic!("refused while the record is silent: {other:?}"),
    }
}

/// DL 2026-12-20, rows part 5 item 4, Q3 (M2 4.5: without an index, "a
/// member that has never seen the account must probe databases, which
/// rule 1 forbids"; section 9, T16): with the record wired, an account's
/// partition is the record's row, read on a miss, and no other database
/// is asked for one -- a stray row in another database names nothing,
/// and an account the record holds no row of is placed nowhere. The
/// no-record path keeps its probe, an interim of v32. Before, every database
/// was asked, the first first, wherever the database of the record's
/// partition held no row of the account.
#[test]
fn with_the_record_wired_no_other_database_is_asked_where_an_account_is() {
    let book = placing("bor_q3_no_probe", false);
    let (to, account) = a_later_group_zero();
    let from = group_zero_but(&to);
    let mut client = postgres::Client::connect(&book.record, postgres::NoTls).unwrap();
    meridian_changes::account::place(&mut client, &account, &from).unwrap();
    let holder = seat_of(&book.record, 0, 2)().expect("group 0's seat taken");
    lost_switch::switched(&mut client, &account, &from, &to, &holder);
    let one = (0..8)
        .map(meridian_bor::store::partition_named)
        .find(|p| meridian_changes::groups::owner(p, 2) == 1)
        .expect("group 1 owns a partition");
    let stray = account_for(&one);
    let mut other = postgres::Client::connect(&book.urls[1], postgres::NoTls).unwrap();
    for held in [&account, &stray] {
        other
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[held, &one],
            )
            .unwrap();
    }
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &account).as_deref(),
        Some(to.as_str()),
        "the record's partition, not another database's row"
    );
    assert_eq!(
        Store::partition_of(book.spread.as_ref(), &stray),
        None,
        "the record holds no row of it: placed nowhere"
    );
}
