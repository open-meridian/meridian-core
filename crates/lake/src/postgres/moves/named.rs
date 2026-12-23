//! A move to the group and database the ownership record names for the
//! range already -- a range moved home, a target its switch left let go --
//! guarded before its source lets go (CTO 2026-12-22, "a lake range the
//! record and the lake give to different groups"; M2 4.2: a move ends
//! served, by its target or, aborted, by its source). No switch is made
//! in the record and no token minted: the open is under the token the
//! record's row holds, and a row held above it is never opened under it
//! ([`super::opened::stands`]; 3.3, lower). Let go first, such a range was
//! written by nobody, and nothing aborted it.

use super::*;

/// `partition`'s row in lake database `database`, as `client` reads it,
/// against a move to writer group `target` under `named`, the token the
/// record names that group for it under already: held above the token,
/// the move is refused by name -- the range, both groups and both tokens
/// -- as a failed precondition, before anything is written. Never as
/// fenced: no newer writer of the mover's is found, and its member does
/// not step down for it.
pub(super) fn guard(
    client: &mut impl GenericClient,
    partition: &str,
    database: u32,
    target: u32,
    named: meridian_changes::token::Token,
) -> Result<()> {
    let row = client
        .query_opt(
            "SELECT generation, epoch, writer_group FROM lake_partition WHERE dataset = $1",
            &[&partition],
        )
        .map_err(unavailable)?;
    let Some(row) = row else {
        return Ok(());
    };
    let held = meridian_changes::captured::stored(row.get(0), row.get(1));
    if held <= named {
        return Ok(());
    }
    let group = row.get::<_, Option<i32>>(2).map_or_else(
        || "no writer group".to_string(),
        |g| format!("writer group {g}"),
    );
    Err(StoreError::FailedPrecondition {
        field: "partition",
        words: format!(
            "range {partition} is not moved to writer group {target}: the ownership record names \
             writer group {target} for it already, under {named}, and its row in lake database \
             {database} names {group} at {held}, above the record's: nothing is let go, and it \
             stays written where it is until the record and the lake name one group for it"
        ),
    })
}
