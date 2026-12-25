//! The database an item's last move came from, which the record's row of it
//! does not name and its last switch's change row does
//! (`ownership_item_last_switch`, configuration migration 0048): what is
//! asked, with the one the row names, before that move's copy is opened
//! (M2 4.2 step 5, 6.2; DL 2026-12-25, "CTO batch 1225c", A4).

use postgres::error::SqlState;

use crate::assignment::{Assigned, Item};
use crate::generation::said;

/// The database the last switch of `item` left, in one call, where its
/// change row is the one `row` stands as. None where no change says it, so
/// every database may be the source: the feed holds no switch of the item
/// (seeded, placed first, or a split's child), or none that left it as `row`
/// is (an epoch a seed raised since). A read that is not answered is refused.
// INTERIM(v32): a member can be started before the conductor's migrate has made the function, and then no source is known and every database is asked before an open, so one that is silent and has nothing to do with the item holds it unopened, and a lost copy is made again from the one database whole at the close, though an earlier move left it there; an item whose epoch a seed raised since its last move is left so too; ended by the release after this one, whose record always has it
pub fn source_of(
    client: &mut postgres::Client,
    item: &Item,
    row: &Assigned,
) -> Result<Option<u32>, String> {
    const READ: &str = "the read of the item's last switch (SELECT ownership_item_last_switch)";
    let read = client.query_opt(
        "SELECT was, became FROM ownership_item_last_switch($1, $2)",
        &[&item.store, &item.item],
    );
    let change = match read {
        Ok(change) => change,
        Err(failed) if failed.code() == Some(&SqlState::UNDEFINED_FUNCTION) => return Ok(None),
        Err(failed) => return Err(format!("{READ}: {}", said(&failed))),
    };
    let Some(change) = change else {
        return Ok(None);
    };
    let column = |at: usize| {
        let text: Result<Option<String>, _> = change.try_get(at);
        text.map_err(|failed| format!("{READ}: {}", said(&failed)))
    };
    let (was, became) = (column(0)?, column(1)?);
    Ok(left_as(row, &became.unwrap_or_default())
        .then(|| was.as_deref().and_then(database_in))
        .flatten())
}

/// The database `from` names ([`source_of`]) among the `count` the `store`
/// (`book`, `lake`) reaches: none where no switch says it, and why not where
/// the record did not answer or names one past them.
pub fn reached(
    from: &Result<Option<u32>, String>,
    count: usize,
    store: &str,
) -> Result<Option<usize>, String> {
    let source = from.clone()?.map(|source| source as usize);
    match source.filter(|source| *source >= count) {
        Some(source) => Err(format!(
            "its last move left {store} database {source}, which this {store} does not reach"
        )),
        None => Ok(source),
    }
}

/// Why an item whose copy in its last move's target is lost is not copied
/// again, where that move's `source` no longer holds it whole at the close,
/// and `others` that the record does not name do.
pub fn source_not_whole(source: &str, others: usize) -> String {
    let none = match others {
        0 => "no database holds the close",
        _ => "it is copied from no other database",
    };
    format!("{none}: its last move came from {source}, which no longer holds it whole there")
}

/// What ends that hold: a restore of the `source`, or of the target, `here`.
pub fn next_restore(source: &str, here: &str, closed: u64) -> String {
    let either = match source == here {
        true => here.to_string(),
        false => format!("{source} or {here}"),
    };
    format!(" Next: restore {either} to where it holds it whole through sequence {closed}.")
}

/// Whether `became` is what the switch that left the item as `row` wrote.
fn left_as(row: &Assigned, became: &str) -> bool {
    let (Some(database), Some(epoch), Some(closed)) =
        (row.database, row.item_epoch, row.closed_sequence)
    else {
        return false;
    };
    let group = row.writer_group;
    row.moving_to.is_none() && became == format!("{group}/{database}@{epoch} closed at {closed}")
}

/// The database of a place written `group/database@epoch`.
fn database_in(place: &str) -> Option<u32> {
    let (_, after) = place.split_once('/')?;
    after.split_once('@')?.0.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::token::Token;

    #[test]
    fn a_change_that_left_another_row_names_no_source() {
        let row = Assigned {
            writer_group: 1,
            database: Some(2),
            moving_to: None,
            token: Token {
                generation: 1,
                epoch: 9,
            },
            closed_sequence: Some(7),
            item_epoch: Some(5),
        };
        assert!(left_as(&row, "1/2@5 closed at 7"));
        for other in [
            "1/2@6 closed at 7",
            "1/2@5 closed at 8",
            "0/2@5 closed at 7",
            "1/2@5",
        ] {
            assert!(!left_as(&row, other), "{other}");
        }
        assert_eq!(database_in("0/3@4 moving to 1/2"), Some(3));
        assert_eq!(database_in("0/none@4"), None);
    }

    #[test]
    fn a_source_past_the_databases_reached_is_not_none() {
        assert_eq!(reached(&Ok(None), 2, "book"), Ok(None));
        assert_eq!(reached(&Ok(Some(1)), 2, "book"), Ok(Some(1)));
        let past = reached(&Ok(Some(2)), 2, "book").expect_err("not reached");
        assert!(past.contains("book database 2"), "{past}");
        assert_eq!(
            reached(&Err("silent".into()), 2, "book"),
            Err("silent".into())
        );
    }

    #[test]
    fn a_source_that_is_the_target_is_named_once_to_be_restored() {
        let next = next_restore("book database 1", "book database 1", 7);
        assert_eq!(next.matches("book database 1").count(), 1, "{next}");
        assert!(next_restore("a", "b", 7).contains("a or b"));
    }
}
