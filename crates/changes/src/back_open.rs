//! The source of a move the record has switched, back open where a failover
//! of its database lost its let-go (M2 4.2 step 5, 4.6; DL 2026-12-23, "PR
//! 1a-moves, the hold on an `open` row"): when the move is finished from
//! it, and when the item stays held. One rule for the lake and the book.
//!
//! Finishing it wrongly loses acknowledged writes, and holding it wrongly
//! loses none: whatever is not shown here is held, and named.

use crate::assignment::Assigned;
use crate::token::Token;

/// How one of a store's databases holds an item, as it is read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// The database, as the store's messages name one.
    pub place: String,
    pub state: State,
    /// Its head's sequence, and the last its own rows reach.
    pub head: u64,
    pub rows: u64,
    pub token: Token,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Open,
    /// Let go; whether it says it holds the item whole.
    LetGo {
        whole: bool,
    },
    /// Neither: a range split there, whose children go on.
    Ended,
}

impl Held {
    /// Whether its head and its rows are both at exactly `closed`.
    fn at(&self, closed: u64) -> bool {
        (self.head, self.rows) == (closed, closed)
    }
}

/// Which of `held`, each of the store's databases that holds the item (none
/// where one holds no head of it, or one no one wrote), is the source that
/// the move into database `here`, which the record's `row` names, is
/// finished from; or why the item stays held. The caller has read every
/// database, under the lock of the head in `here`, after the record, and
/// compares the two copies' digests itself (condition 6).
pub fn source_of(row: &Assigned, here: usize, held: &[Option<Held>]) -> Result<usize, String> {
    // 1: switched, and what it closed at.
    let closed = match (row.moving_to, row.closed_sequence) {
        (None, Some(closed)) => closed,
        _ => return Err("the record holds no close of a move it switched".into()),
    };
    // 2: the copy the record names, let go and whole.
    let whole = held
        .get(here)
        .and_then(Option::as_ref)
        .is_some_and(|held| held.state == State::LetGo { whole: true } && held.at(closed));
    if !whole {
        return Err(format!(
            "the copy the record names is not let go and whole at its last move's close {closed}"
        ));
    }
    // 7: before the open heads are counted, so what is written on is named.
    none_past(closed, held)?;
    // 3: one other open head, exactly there.
    let others = held.iter().enumerate().filter(|(d, _)| *d != here);
    let mut source = None;
    for (d, held) in others.filter_map(|(d, held)| held.as_ref().map(|held| (d, held))) {
        match held.state {
            State::LetGo { .. } => {}
            State::Ended => return Err(format!("it was split in {}", held.place)),
            State::Open if source.is_some() => {
                return Err("more than one other database holds it open".into())
            }
            State::Open => source = Some((d, held)),
        }
    }
    let Some((d, source)) = source else {
        return Err("no other database holds it open".into());
    };
    still_the_source(row, source)?;
    Ok(d)
}

/// Why `source`, a head open beside the one the record's `row` names, is
/// not the last move's source as it stood when it let go (conditions 3, 4
/// and 8): asked as the finish is decided, and again under its own lock
/// before it is let go.
pub fn still_the_source(row: &Assigned, source: &Held) -> Result<(), String> {
    let place = &source.place;
    let closed = row.closed_sequence.unwrap_or(0);
    if !source.at(closed) {
        return Err(format!(
            "{place} holds it open through {}, not at its last move's close {closed}",
            source.head.max(source.rows)
        ));
    }
    of_this_generation(row, place, source.token)?;
    match row.item_epoch {
        None => Err(
            "the record does not answer the item's own epoch yet (configuration migration 0046): \
             upgrade the configuration store"
                .into(),
        ),
        Some(own) if source.token.epoch >= own => Err(format!(
            "{place} holds it open at epoch {}, and the record's last switch of it minted {own}: \
             opened by a change the record lost",
            source.token.epoch
        )),
        Some(_) => Ok(()),
    }
}

/// What a move the record has switched is owed where its target is not open
/// at the last close: asked of its source under the source's own lock,
/// before anything there is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Owed {
    /// Its finish: the source back open beside its copy, let go and whole.
    Finish,
    /// Its copy again: the target short of the close, or gone.
    CopyAgain,
}

impl Owed {
    /// Why it is not made from `source`, as it is under its lock now, of
    /// the item in the record's `row`.
    pub fn refused_from(self, row: &Assigned, source: &Held) -> Result<(), String> {
        let open = source.state == State::Open;
        match self {
            Self::Finish if open => still_the_source(row, source),
            Self::Finish => Err(format!("{} no longer holds it open", source.place)),
            Self::CopyAgain if !source.at(row.closed_sequence.unwrap_or(0)) => Err(format!(
                "{} holds it through {}, not at its last move's close",
                source.place,
                source.head.max(source.rows)
            )),
            Self::CopyAgain if open => of_this_generation(row, &source.place, source.token),
            Self::CopyAgain => Ok(()),
        }
    }
}

/// Why no copy goes by an open head held at `token` in `place` (condition
/// 8): of another generation than the record's, or stamped by a restore,
/// whose epoch 0 says nothing of when it was opened (M2 4.7 step 3a).
pub fn of_this_generation(row: &Assigned, place: &str, token: Token) -> Result<(), String> {
    if token.generation != row.token.generation || token.epoch_absent() {
        return Err(format!(
            "{place} holds it open under {token}, and the record is at generation {}: not settled \
             across a restore or a raise of the generation",
            row.token.generation
        ));
    }
    Ok(())
}

/// Why the item is not brought to `closed`, its last move's close
/// (condition 7): a database holds it past there, let go or not, so it was
/// written on after a move the record does not hold.
pub fn none_past(closed: u64, held: &[Option<Held>]) -> Result<(), String> {
    let past = held
        .iter()
        .flatten()
        .find(|held| held.head.max(held.rows) > closed);
    match past {
        None => Ok(()),
        Some(held) => Err(format!(
            "{} holds it through {}, past its last move's close {closed}: written after a move the \
             record does not hold",
            held.place,
            held.head.max(held.rows)
        )),
    }
}
