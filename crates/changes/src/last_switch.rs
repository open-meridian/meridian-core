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
// INTERIM(v32): a member can be started before the conductor's migrate has made the function, and then no source is known and every database is asked before an open, so one that is silent and has nothing to do with the item holds it unopened; ended by the release after this one, whose record always has it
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
}
