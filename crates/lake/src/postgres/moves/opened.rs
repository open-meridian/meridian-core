//! A range's open under the ownership record's token, as the book's open
//! is (M2 4.2 step 5; 3.3, lower: no head brought down; DL 2026-12-20,
//! ruling A): only a row let go at or below the token is opened; one opened
//! already under it is answered as it is, and nothing is written.

use super::*;

/// How a range's row here, read under its lock, stands to an open under
/// the record's token.
pub(super) enum Stands {
    /// None here, or let go at or below the token: opened by this open.
    Opens,
    /// Opened already under this token, naming the group, at or past the
    /// close: by the mover of its group, a mover deposed meanwhile, or the
    /// next one's sweep. Answered as done, nothing written.
    Opened,
}

/// `partition`'s row here, as `held` read it under its lock (generation,
/// epoch, state, writer group, head), against an open for writer group
/// `group` at `closing` under the record's token `mine`. Held above the
/// token: refused as fenced, nothing changed (3.3, lower). Open under
/// another token or group, or short of the close: refused, nothing
/// changed -- never taken back to the close over rows written under it.
pub(super) fn stands(
    held: Option<&postgres::Row>,
    partition: &str,
    closing: u64,
    group: u32,
    mine: meridian_changes::token::Token,
) -> Result<Stands> {
    let Some(row) = held else {
        return Ok(Stands::Opens);
    };
    let head = meridian_changes::captured::stored(row.get(0), row.get(1));
    if head > mine {
        return Err(meridian_changes::Fenced { mine, head }.into());
    }
    if row.get::<_, &str>(2) == meridian_changes::moves::LET_GO {
        return Ok(Stands::Opens);
    }
    if head == mine
        && row.get::<_, Option<i32>>(3) == Some(group as i32)
        && row.get::<_, i64>(4) >= closing as i64
    {
        return Ok(Stands::Opened);
    }
    Err(StoreError::Unavailable(format!(
        "range {partition} is open here at {head}, not let go by a move: not opened again under \
         {mine} for writer group {group}"
    )))
}

impl PostgresStore {
    /// `partition` opened here for writer group `group`: served by this
    /// writer (M2 4.2 step 5), which holds the range's token where it is
    /// its own group's (2.3: a token per item; DL 2026-12-20, ruling A),
    /// as the book's does.
    pub(super) fn opened_here(
        &self,
        partition: &str,
        group: u32,
        token: Option<meridian_changes::token::Token>,
    ) {
        if let Some(token) = token.filter(|_| group == self.groups.mine()) {
            self.fence.learn(partition, token, Some(self.database));
        }
        self.serve([partition]);
    }
}
