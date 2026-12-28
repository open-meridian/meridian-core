//! What a move brings to its switch from the ownership record, and what a
//! switch never does with it: let go of a source, or point over a row,
//! that says more was held (M2 4.2 step 5; I7).

use meridian_changes::assignment::Assigned;
use meridian_changes::back_open::{Held, Owed, State};

use super::*;

/// The ownership record's switch of a move (M2 4.2 step 4), as the mover
/// asks it: the item's new token, or why not. `named`, where the record
/// names the target's group and database already: the token its row holds,
/// which `switch` answers with nothing changed there.
pub struct Switching<'a> {
    pub switch:
        &'a (dyn Fn(u64) -> std::result::Result<meridian_changes::token::Token, String> + 'a),
    pub named: Option<meridian_changes::token::Token>,
    /// The range's row in the record, and the mover's seat, as it read them.
    pub read: &'a meridian_changes::as_read::AsRead,
    /// What the range is owed from its source in another database, where the
    /// record has switched its move already: none for a move under way.
    pub owed: Option<Owed>,
}

impl Switching<'_> {
    /// Whether a source held at `closing` is short of the sequence the
    /// range's last move closed at: not let go ([`Switched::Short`]).
    pub(super) fn short(&self, closing: u64) -> bool {
        self.read
            .row()
            .closed_sequence
            .is_some_and(|closed| closing < closed)
    }

    /// Asked under the source's row's lock before anything is copied or let
    /// go: where an open is owed from another database, `partition`'s row
    /// in `store` is still the source it is owed from
    /// ([`Owed::refused_from`]). A write that came since it was read keeps
    /// it as it is.
    pub(super) fn still_owed(
        &self,
        store: &PostgresStore,
        tx: &mut postgres::Transaction<'_>,
        partition: &str,
        tip: &RangeTip,
    ) -> Result<()> {
        let Some(owed) = self.owed else {
            return Ok(());
        };
        let token = reopen::token_of(tx, partition)?.unwrap_or_default();
        let source = tip.held_in(&store.named_here(), token);
        owed.refused_from(self.read.row(), &source)
            .map_err(|why| StoreError::Unavailable(meridian_changes::not_served(partition, &why)))
    }

    /// The source's let-go in `tx`, under its row's lock: made only where
    /// the record and the mover's seat are still as the move read them (M2
    /// 4.2 step 2), and, where an open is owed, the row is not open under
    /// the record's token or a later one, which a mover after this one
    /// opened it under. A range the record names its target for already is
    /// open at its source under that token between databases. `across`, to
    /// another database: the writer group it is let go to, and what that
    /// group is taken back to. The database's own refusal inside.
    pub(super) fn let_go(
        &self,
        store: &PostgresStore,
        tx: &mut postgres::Transaction<'_>,
        partition: &str,
        across: Option<(u32, &TakeBack<'_>)>,
    ) -> Result<std::result::Result<(), postgres::Error>> {
        let row = self.read.row();
        let owed = row.moving_to.is_none() && (across.is_none() || self.named.is_none());
        let opened = owed.then_some(row.token);
        store.let_go_row(tx, partition, across, Some(self.read), opened)
    }
}

impl PostgresStore {
    /// `partition`'s row here let go in `tx`, the one way it is, on the
    /// record's word as `read` has it: none for a move with no record.
    /// Refused where it is open under `opened` or a later token. `across`
    /// and the answer: [`Switching::let_go`]'s.
    ///
    /// Across, its rows stay, and its latest versions until the target has
    /// opened: an undo, and a finish whose target lost its copy, are made
    /// from them ([`Self::let_latest_go`]). Beside its pointer it keeps what the target is taken back to:
    /// the sweep's, where the target's open was owed ([`TakeBack::keep`]).
    pub(super) fn let_go_row(
        &self,
        tx: &mut postgres::Transaction<'_>,
        partition: &str,
        across: Option<(u32, &TakeBack<'_>)>,
        read: Option<&AsRead>,
        opened: Option<meridian_changes::token::Token>,
    ) -> Result<std::result::Result<(), postgres::Error>> {
        let locked = self.lock_as_read("lake.look.let-go", tx, partition, read, None)?;
        self.not_open_under(locked.held.as_ref(), partition, opened)?;
        if let Some(read) = read {
            self.at_its_token(locked.held.as_ref(), partition, read.row())?;
        }
        let Some((target, back)) = across else {
            let let_go = "UPDATE lake_partition SET state = 'let-go' WHERE dataset = $1";
            return Ok(tx.execute(let_go, &[&partition]).map(|_| ()));
        };
        let let_go = back.keep(tx).and_then(|()| {
            tx.execute(
                "UPDATE lake_partition SET writer_group = $2, state = 'let-go'
                  WHERE dataset = $1",
                &[&partition, &(target as i32)],
            )
        });
        Ok(let_go.map(|_| ()))
    }
}

impl RangeTip {
    /// The sequence its rows here reach: the last of its own, or its head
    /// where it has none and its row says that none is kept up to there --
    /// a split's child not written yet, or every row removed since. A range
    /// that lost its rows has a head past what its row says is not kept, and
    /// reaches 0.
    pub fn reach(&self) -> u64 {
        if self.held == 0 && self.kept_from == self.head + 1 {
            self.head
        } else {
            self.held
        }
    }

    /// Whether its rows here reach its head.
    pub fn reaches_head(&self) -> bool {
        self.reach() == self.head
    }

    /// Whether what is held here is the whole of the range at `at`, for the
    /// copy of it whose row is `copy`, none where it has none, to be made or
    /// opened from. Not where it has no row left and the copy has: each
    /// database's retention removes them at its own time, and the two would
    /// be compared and differ until the copy's were removed too.
    pub(crate) fn whole_for(&self, at: u64, copy: Option<&RangeTip>) -> bool {
        (self.head, self.reach()) == (at, at)
            && (self.held > 0 || copy.is_none_or(|copy| copy.held == 0))
    }

    /// This row of `place`'s, held at `token`, as the one rule reads it.
    pub(crate) fn held_in(&self, place: &str, token: meridian_changes::token::Token) -> Held {
        Held {
            place: place.to_string(),
            state: match (self.closed, self.let_go) {
                (true, _) => State::Ended,
                // Its rows alone say how much of it is there.
                (false, true) => State::LetGo { whole: true },
                (false, false) => State::Open,
            },
            head: self.head,
            rows: self.reach(),
            token,
        }
    }
}

impl PostgresStore {
    /// `partition`'s row here, as `held` read it under its lock, held at
    /// the whole token of the record's `row`, where that is `moving` (M2 4.2
    /// step 2): a take of its group's seat answered by the record and not
    /// yet raised here would find it moved past, and one raised and lost
    /// with a failover leaves an older writer's rows after it. Refused to be
    /// asked again. Asked where a source is let go and, the same act, where
    /// it is found let go before the record's switch; never of an undo.
    fn at_its_token(&self, held: Option<&Head>, partition: &str, row: &Assigned) -> Result<()> {
        let held = held.map(|held| held.token).unwrap_or_default();
        if row.moving_to.is_none() || held == row.token {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is held at {held}, and the ownership record moves it \
             at {}: the take of writer group {}'s seat is not raised here yet. Ask again in a \
             moment; where the range was named to that group after its writer started, once the \
             writer takes its seat again, at a restart or a failover",
            self.named_here(),
            row.token,
            row.writer_group
        )))
    }

    /// `partition`'s row here, as `held` read it under its lock, never
    /// pointed over at `closing` where it is past that: opened and written
    /// since the copy was asked for, by a mover after this one, or let go
    /// further on by an earlier move.
    pub(super) fn not_past(
        &self,
        held: Option<&Head>,
        partition: &str,
        closing: u64,
    ) -> Result<()> {
        if held.is_none_or(|row| row.sequence <= closing) {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is past sequence {closing}: not copied over",
            self.named_here()
        )))
    }

    /// `partition`'s row here, as `held` read it under its lock, not open under `token`, the record's as the mover
    /// read it, or a later one (3.3).
    pub(in crate::postgres) fn not_open_under(
        &self,
        held: Option<&Head>,
        partition: &str,
        token: Option<meridian_changes::token::Token>,
    ) -> Result<()> {
        let (Some(row), Some(token)) = (held, token) else {
            return Ok(());
        };
        let at = row.token;
        if row.let_go || at < token {
            return Ok(());
        }
        Err(StoreError::Unavailable(format!(
            "range {partition}'s row in {} is open under {at}, and this move read {token} in the \
             ownership record: left open",
            self.named_here()
        )))
    }
}
