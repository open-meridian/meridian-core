//! The heads of a take's items raised to their own tokens (M2 2.3, 4.1
//! step 2): those open, and those a move let go.

use super::{raise_to_token, stored};

/// Raise each of `above` -- an item the record answered above the seat's
/// token (M2 2.3, 4.1 step 2) -- to its own token, in `table` keyed by
/// `key`, a head a move let go (state `let-go`) left as it is; one whose head holds a token
/// above the item's is another writer's, and refused as a fenced raise is
/// (`raise_to_token`), nothing written.
pub fn raise_items_above(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    key: &str,
    above: &[(String, crate::token::Token)],
    took_over: &str,
    member: &str,
) -> std::result::Result<(), postgres::Error> {
    for (item, token) in above {
        let Some(row) = tx.query_opt(
            &format!("SELECT generation, epoch FROM {table} WHERE {key} = $1 AND state = 'open'"),
            &[item],
        )?
        else {
            continue;
        };
        let held = stored(row.get(0), row.get(1));
        if held > *token {
            // Refused by name, the transaction ended.
            raise_to_token(tx, *token, (held, held), took_over, member)?;
        }
        if held < *token {
            tx.execute(
                &format!("UPDATE {table} SET generation = $2, epoch = $3 WHERE {key} = $1"),
                &[
                    item,
                    &i32::try_from(token.generation).unwrap_or(i32::MAX),
                    &i64::try_from(token.epoch).unwrap_or(i64::MAX),
                ],
            )?;
        }
    }
    Ok(())
}

/// Each head a move let go (state `let-go`) that the take's answer gives
/// its group in database `here`, in `table` keyed by `key`: stamped to
/// its item's token -- never below the seat's -- its state unchanged, only
/// where below (M2 4.1 step 2: every head, let-go included; 3.3: a take
/// still raises its token, and it admits nothing; DL 2026-12-20, rows 5f's
/// stopped questions, A, and rows 5h's questions, 3). The items are the
/// take's own answer (4.1 step 1), never the head's `writer_group`, which
/// a copy names its target's before the record does. Under the heads'
/// locks its raise holds: an open or a reopen under a token before this
/// take's that comes after is refused at the head as fenced, and one that
/// came first is open, and raised with the open heads. Nothing where no
/// seat was taken through the record. The one rule of the book's raise and
/// the lake's.
pub fn stamp_let_go(
    tx: &mut postgres::Transaction<'_>,
    table: &str,
    key: &str,
    by: &crate::TookOver,
    here: u32,
) -> std::result::Result<(), postgres::Error> {
    let Some(seat) = by.token else {
        return Ok(());
    };
    let (mut let_go, mut generations, mut epochs) = (Vec::new(), Vec::new(), Vec::new());
    for held in &by.items {
        if by.lives_elsewhere(&held.item, here) {
            continue;
        }
        let to = held.assigned.token.max(seat);
        let_go.push(held.item.clone());
        generations.push(i32::try_from(to.generation).unwrap_or(i32::MAX));
        epochs.push(i64::try_from(to.epoch).unwrap_or(i64::MAX));
    }
    tx.execute(
        &format!(
            "UPDATE {table} AS head
                SET generation = given.generation, epoch = given.epoch
               FROM unnest($1::text[], $2::integer[], $3::bigint[])
                    AS given(item, generation, epoch)
              WHERE head.{key} = given.item AND head.state = 'let-go'
                AND (head.generation, head.epoch) < (given.generation, given.epoch)"
        ),
        &[&let_go, &generations, &epochs],
    )?;
    Ok(())
}
