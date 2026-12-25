//! B1 rows part 5j: a seat's take and the ranges a move let go (M2 3.3,
//! 4.1 steps 2 and 4; 4.2 step 5 and Abort; DL 2026-12-20, rows 5h's
//! questions, 3): the lake's raise through the record stamps each let-go
//! range the take's answer gives its group in that database, so an open or
//! a reopen under a token before the take's is refused at the row.

use super::moves::{mover_of, now, opener, range_row, record_of};
use super::seats::{rows_held, token, with_items_in};
use super::*;
use meridian_changes::seat::Seat;
use meridian_changes::token::Token;
use meridian_lake::partition_moves::{Asked, Ended};
use meridian_lake::store::StoreError;

/// One lake database and its one writer at the record's token 41, each of
/// `count` datasets written once there: the database, the writer, the
/// datasets and each one's head.
fn written(tag: &str, count: usize) -> (Scratch, PostgresStore, Vec<String>, Vec<u64>) {
    let (url, writer) = isolated(tag);
    assert_eq!(writer.adopt().unwrap(), 1);
    assert_eq!(writer.take_over(&token(41)).unwrap(), 41);
    let subject = unique("LCL-BTC");
    let datasets: Vec<String> = (0..count)
        .map(|n| unique(&format!("coinbase-{n}:daily")))
        .collect();
    let heads = datasets
        .iter()
        .map(|dataset| {
            writer
                .record(
                    dataset,
                    vec![close(dataset, "a", &subject, "2026-10-01", 1)],
                    10,
                )
                .unwrap();
            writer.range_tip(dataset).unwrap().expect("its row").head
        })
        .collect();
    (url, writer, datasets, heads)
}

/// Each of `datasets`' rows let go, as a move's close leaves them.
fn let_go(admin: &mut postgres::Client, datasets: &[&String]) {
    for dataset in datasets {
        let rows = admin
            .execute(
                "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1",
                &[dataset],
            )
            .unwrap();
        assert_eq!(rows, 1, "{dataset} has one row");
    }
}

/// `dataset`'s row: its epoch and state.
fn held(admin: &mut postgres::Client, dataset: &str) -> (i64, String) {
    match rows_held(admin, dataset).as_slice() {
        [(_, _, epoch, state)] => (*epoch, state.clone()),
        rows => panic!("{dataset} has one row: {rows:?}"),
    }
}

fn at(epoch: u64) -> Token {
    Token {
        generation: 1,
        epoch,
    }
}

/// L1 (M2 4.1 step 2; 3.3): a takeover through the record stamps each
/// let-go range the record gives its group in this database to its item's
/// token, let go still. One the record names in another database, and one
/// the take answered nothing of, are left as they are. Before, the raise
/// passed over every let-go range: it stayed below the take's token.
#[test]
fn a_takeover_stamps_each_let_go_range_the_record_gives_it_here_to_its_items_token_and_opens_none()
{
    let (url, writer, datasets, _) = written("lake-let-go-stamp", 4);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[&datasets[0], &datasets[1], &datasets[2]]);
    let by = with_items_in(
        45,
        &[
            (&datasets[0], 0, 50),
            (&datasets[1], 1, 50),
            (&datasets[3], 0, 45),
        ],
    );
    assert_eq!(writer.take_over(&by).unwrap(), 45);
    let rows: Vec<(i64, String)> = datasets
        .iter()
        .map(|dataset| held(&mut admin, dataset))
        .collect();
    let said = |epoch: i64, state: &str| (epoch, state.to_string());
    assert_eq!(
        rows,
        [
            said(50, "let-go"),
            said(41, "let-go"),
            said(41, "let-go"),
            said(45, "open"),
        ],
        "the first the record gives it here; the second it names elsewhere; the third the take \
         answered nothing of"
    );
}

/// L2 (M2 3.3, lower; 4.1 step 4; 4.2 step 5): a range let go by a move,
/// its group's seat then taken, is not opened under a token before the
/// take's -- a switch's that an earlier holder or mover read: refused as
/// fenced at the row, which stays let go at the take's token. Before, the
/// take left the row below its token and the open landed after the raise,
/// the range open under a token the take had passed.
#[test]
fn an_open_of_a_let_go_range_under_a_token_before_its_groups_take_is_refused_as_fenced() {
    let (url, writer, datasets, heads) = written("lake-let-go-open", 1);
    let (dataset, head) = (&datasets[0], heads[0]);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[dataset]);
    assert_eq!(
        writer
            .take_over(&with_items_in(50, &[(dataset, 0, 50)]))
            .unwrap(),
        50
    );
    let opened = writer.open_under(&writer, dataset, head, 0, None, Some(at(44)), None);
    assert!(
        matches!(opened, Err(StoreError::Fenced(_))),
        "the open under a token before the take's was not refused as fenced: {opened:?}"
    );
    assert_eq!(
        held(&mut admin, dataset),
        (50, "let-go".to_string()),
        "let go still, at the take's token"
    );
}

/// L3 (M2 3.3, lower; 4.2, Abort): the same for the reopen after an abort
/// -- a source's row let go, its group's seat then taken, is not reopened
/// under the token the row held before the take. Before, the reopen's
/// compare passed: the row was still below it.
#[test]
fn a_reopen_of_a_let_go_range_under_a_token_before_its_groups_take_is_refused_as_fenced() {
    let (url, writer, datasets, _) = written("lake-let-go-reopen", 1);
    let dataset = &datasets[0];
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[dataset]);
    assert_eq!(
        writer
            .take_over(&with_items_in(50, &[(dataset, 0, 50)]))
            .unwrap(),
        50
    );
    let reopened = writer.reopen_let_go(dataset, 0, at(44), None);
    assert!(
        matches!(reopened, Err(StoreError::Fenced(_))),
        "the reopen under a token before the take's was not refused as fenced: {reopened:?}"
    );
    assert_eq!(
        held(&mut admin, dataset),
        (50, "let-go".to_string()),
        "let go still, at the take's token"
    );
}

/// Guard (the other order): a range opened under its switch's token before
/// its group's seat is taken is open, and the take raises it with the
/// group's open ranges; an open under the earlier token after that is
/// refused as fenced.
#[test]
fn a_range_opened_before_its_groups_take_is_raised_with_the_open_ranges() {
    let (url, writer, datasets, heads) = written("lake-let-go-first", 1);
    let (dataset, head) = (&datasets[0], heads[0]);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[dataset]);
    let opened = writer.open_under(&writer, dataset, head, 0, None, Some(at(44)), None);
    assert!(matches!(opened, Ok(44)), "{opened:?}");
    assert_eq!(held(&mut admin, dataset), (44, "open".to_string()));
    assert_eq!(
        writer
            .take_over(&with_items_in(50, &[(dataset, 0, 50)]))
            .unwrap(),
        50
    );
    assert_eq!(
        held(&mut admin, dataset),
        (50, "open".to_string()),
        "raised with the open ranges"
    );
    let again = writer.open_under(&writer, dataset, head, 0, None, Some(at(44)), None);
    assert!(matches!(again, Err(StoreError::Fenced(_))), "{again:?}");
}

/// Guard (M2 3.3: a token only grows): a let-go range held above the token
/// the take answered for it -- the other side's fence at a later token --
/// is never brought down by the takeover.
#[test]
fn a_takeover_never_brings_down_a_let_go_range_held_above_its_items_token() {
    let (url, writer, datasets, _) = written("lake-let-go-above", 2);
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[&datasets[0]]);
    admin
        .execute(
            "UPDATE lake_partition SET epoch = 60 WHERE dataset = $1",
            &[&datasets[0]],
        )
        .unwrap();
    let by = with_items_in(50, &[(&datasets[0], 0, 50), (&datasets[1], 0, 50)]);
    assert_eq!(writer.take_over(&by).unwrap(), 50);
    assert_eq!(
        (
            held(&mut admin, &datasets[0]),
            held(&mut admin, &datasets[1])
        ),
        ((60, "let-go".to_string()), (50, "open".to_string())),
        "the first kept above the take's token, let go; the second raised"
    );
}

/// Guard: a takeover with no token (a sole member's, no seat through the
/// record) mints its epoch and raises its open ranges as before, and
/// leaves a let-go range as it is.
#[test]
fn a_takeover_with_no_token_leaves_a_let_go_range_as_it_is() {
    let (url, writer) = isolated("lake-let-go-sole");
    assert_eq!(writer.adopt().unwrap(), 1);
    let subject = unique("LCL-BTC");
    let datasets = [unique("coinbase-0:daily"), unique("coinbase-1:daily")];
    for dataset in &datasets {
        writer
            .record(
                dataset,
                vec![close(dataset, "a", &subject, "2026-10-01", 1)],
                10,
            )
            .unwrap();
    }
    let mut admin = postgres::Client::connect(&url, postgres::NoTls).unwrap();
    let_go(&mut admin, &[&datasets[0]]);
    let before = held(&mut admin, &datasets[0]);
    let raised = writer
        .take_over(&meridian_changes::TookOver::unnamed("a test"))
        .unwrap() as i64;
    assert_eq!(held(&mut admin, &datasets[0]), before, "left as it is");
    assert!(raised > before.0, "{raised} {before:?}");
    assert_eq!(
        held(&mut admin, &datasets[1]),
        (raised, "open".to_string()),
        "the open range raised to the epoch minted"
    );
}

/// L4, at the mover and the record (M2 4.1 steps 1, 2 and 4; 4.2 steps 4
/// and 5): a range's move between databases is switched in the record, and
/// before its mover opens the target's row the target group's seat is
/// taken and its new holder raises that database from the take's answer.
/// The mover's open, under its switch's token -- below the take's -- is
/// refused at the row, which stays let go at the take's token; the sweep
/// then opens it under the record's token. Before, the take passed over
/// the let-go row and the open landed after the raise: the range open
/// under a token its group's take had passed.
#[test]
fn a_range_switched_before_its_groups_seat_is_taken_is_not_opened_under_the_switchs_token_after() {
    use meridian_changes::moves::points;
    let a = across("lake-let-go-take", false);
    let partition = a.dataset.clone();
    let record = record_of("lake_let_go_take_record", &partition, 2, (0, 0));
    let mover = a.mover().through_record(opener(&record), mover_of(&record));
    let took: Arc<std::sync::Mutex<Option<Token>>> = Arc::default();
    points::arm(
        "lake.switch.between",
        &partition,
        Arc::new({
            let (record, next, took) = (record.clone(), Arc::clone(&a.ones[1]), Arc::clone(&took));
            move |_: &str| -> Result<(), String> {
                let seat = Seat {
                    store: "lake".into(),
                    writer_group: 1,
                    writer_groups: 2,
                };
                let taken = meridian_changes::seat::take_items(
                    &*opener(&record),
                    &seat,
                    "lake-1-next",
                    "a later holder",
                )
                .map_err(|refused| format!("{refused:?}"))?;
                let by = meridian_changes::TookOver {
                    token: Some(taken.token),
                    items: taken.items,
                    ..meridian_changes::TookOver::unnamed("a test")
                };
                next.take_over(&by).map_err(|failed| failed.to_string())?;
                *took.lock().unwrap() = Some(taken.token);
                Ok(())
            }
        }),
    );
    assert!(mover.begin(&partition));
    let ran = mover.run(
        &partition,
        1,
        &Asked {
            by_hand: true,
            moved_by: "https://directory.example.org|8812".into(),
            reason: "to group 1's database".into(),
        },
    );
    points::disarm("lake.switch.between", &partition);
    assert!(matches!(ran, Ok(Ended::Moved(_))), "{ran:?}");
    let took = took
        .lock()
        .unwrap()
        .expect("group 1's seat taken and its database raised between the switch and the open");
    let row = now(&record, &partition);
    assert_eq!(
        (row.writer_group, row.database, row.moving_to, row.token),
        (1, Some(1), None, took),
        "switched in the record, its token the take's: {row:?}"
    );
    let (group, epoch, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, took.epoch, took.generation, "let-go"),
        "the open under the switch's token refused: let go still, at the take's token"
    );
    assert!(mover.finish_or_undo().is_empty());
    let (group, epoch, generation, state) = range_row(&a.urls[1], &partition);
    assert_eq!(
        (group, epoch as u64, generation as u32, state.as_str()),
        (1, took.epoch, took.generation, "open"),
        "opened by the sweep under the record's token"
    );
}
