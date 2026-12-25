//! Rows PR 1c: the ownership record's migration 0048, an item's last
//! switch read by the item (`ownership_item_last_switch`; DL 2026-12-25,
//! "CTO batch 1225c", A4), and the source of its last move read from it.

use super::assignment::{intent, item, movable, opener};
use super::ownership::{client, ExecuteOnly};
use super::*;
use meridian_changes::assignment::{self, Assigned, Change, Item, Moved, Mover};
use meridian_changes::last_switch::source_of;
use postgres::error::SqlState;

struct Moving {
    url: Scratch,
    _store: PostgresStore,
    mover: Mover,
    p1: Item,
}

impl Moving {
    fn new(tag: &str) -> Self {
        let (url, _store, mover) = movable(tag, "bor");
        Self {
            url,
            _store,
            mover,
            p1: item("bor", "P1"),
        }
    }

    fn row(&self) -> Assigned {
        let row = assignment::now(&mut client(&self.url), &self.p1).unwrap();
        row.expect("the item's row")
    }

    fn set(&self, change: &Change) {
        let open = opener(&self.url);
        assignment::set(&Default::default(), &open, &self.p1, change, &self.mover).unwrap();
    }

    fn moved(&self, to: (u32, u32), closed_sequence: u64) {
        self.set(&intent(&self.row(), to, "moved"));
        self.set(&Change::Switch {
            read: self.row(),
            kind: Moved::Partition,
            closed_sequence,
        });
    }

    fn source(&self) -> Result<Option<u32>, String> {
        source_of(&mut client(&self.url), &self.p1, &self.row())
    }
}

/// The last switch's source, whatever was undone since; none of an item no
/// switch moved, though it answers; and none where the row is not as that
/// switch left it.
#[test]
fn an_items_last_move_names_its_source_and_an_item_never_moved_names_none() {
    let of = Moving::new("own_last_switch");
    assert_eq!(of.source(), Ok(None), "seeded, and never moved");
    of.moved((1, 1), 3);
    of.moved((1, 2), 5);
    assert_eq!(of.source(), Ok(Some(1)), "the last move's, not the first's");
    of.set(&intent(&of.row(), (0, 0), "moved"));
    of.set(&Change::Abort { read: of.row() });
    assert_eq!(of.source(), Ok(Some(1)), "an undone move since");
    let mut other = of.row();
    other.closed_sequence = Some(4);
    let read = source_of(&mut client(&of.url), &of.p1, &other);
    assert_eq!(read, Ok(None), "a row that switch did not leave");
}

/// As a component's own login on a provisioned install, narrowed as every
/// migrate ends: it reads the source, and no table of the feed.
#[test]
fn a_seat_holders_login_reads_the_last_switch_and_not_the_feed() {
    let of = Moving::new("own_last_switch_login");
    of.moved((1, 1), 3);
    let schema = of.url.name().to_string();
    let (holder, serving) = (
        ExecuteOnly::on(&of.url, &schema),
        ExecuteOnly::on(&of.url, &schema),
    );
    meridian_changes::serving::narrow_the_record_among(
        &mut client(&of.url),
        &serving.name,
        std::slice::from_ref(&holder.name),
    )
    .unwrap();
    let mut caller = holder.client();
    assert_eq!(source_of(&mut caller, &of.p1, &of.row()), Ok(Some(0)));
    let read = meridian_changes::account::last_change(&mut caller, "ACC-1");
    assert_eq!(read, Ok(None), "an account never placed");
    let refused = |client: &mut postgres::Client, statement: &str| {
        let read = client.query(statement, &[]);
        read.err().and_then(|failed| failed.code().cloned())
    };
    let denied = Some(SqlState::INSUFFICIENT_PRIVILEGE);
    let feed = "SELECT was FROM ownership_change";
    assert_eq!(refused(&mut caller, feed), denied);
    let asked = "SELECT * FROM ownership_item_last_switch('bor', 'P1')";
    assert_eq!(refused(&mut serving.client(), asked), denied, "no holder");
    let asked = "SELECT * FROM ownership_account_last_change('ACC-1')";
    assert_eq!(refused(&mut serving.client(), asked), denied, "no holder");
}

/// A record its conductor has not brought to 0048 yet names no source. Any
/// other failure is no answer.
#[test]
fn a_record_without_the_function_names_no_source_and_a_failed_read_is_no_answer() {
    let of = Moving::new("own_last_switch_older");
    of.moved((1, 1), 3);
    let row = of.row();
    let mut record = client(&of.url);
    record
        .batch_execute("ALTER TABLE ownership_change RENAME TO change_away")
        .unwrap();
    let failed = source_of(&mut record, &of.p1, &row);
    assert!(
        failed.is_err_and(|words| words.contains("ownership_item_last_switch")),
        "a read that failed was answered"
    );
    record
        .batch_execute("DROP FUNCTION ownership_item_last_switch(text, text)")
        .unwrap();
    assert_eq!(source_of(&mut record, &of.p1, &row), Ok(None));
}
