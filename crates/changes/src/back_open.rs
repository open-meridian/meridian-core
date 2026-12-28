//! The source of a move the record has switched, back open where a failover
//! of its database lost its let-go (M2 4.2 step 5, 4.6; DL 2026-12-23, "PR
//! 1a-moves, the hold on an `open` row"): when the move is finished from
//! it, and when the item stays held; and what becomes of one still open once
//! the target has opened ([`stray_of`]). One rule for the lake and the book.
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

/// Whether what database `d` holds, `held`, counts where the copy an item's
/// last move made in database `here`, whole at `closed`, is opened. All
/// counts where the record doesn't say which database that move left; where
/// it does, `source`, the open rests on those two, and any other's head at
/// or below the close is an earlier move's, judged once the copy is open
/// ([`stray_of`]). A third is asked at all because the sweep judges open
/// heads only: one let go past the close, by a move the record lost, would
/// be found by nobody, and acknowledged writes with it.
// INTERIM(v32): a third database silent as the copy is opened, holding the item let go past its last move's close, is found by nobody afterwards, the acknowledged writes it holds with it; it takes a record that lost a move, and is ended by the restore reconciling each item with every database before it is served
pub fn counts_for_the_open(
    d: usize,
    here: usize,
    source: Option<usize>,
    closed: u64,
    held: Option<&Held>,
) -> bool {
    source.is_none_or(|source| d == here || d == source)
        || held.is_some_and(|held| held.head.max(held.rows) > closed)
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
    opened_before_the_last_switch(row, place, source.token)
}

/// Why a head held open at `token` in `place` is not one its item's last
/// switch closed (conditions 4 and 8): of another generation, stamped by a
/// restore, or at or above the epoch the record's last switch minted.
fn opened_before_the_last_switch(row: &Assigned, place: &str, token: Token) -> Result<(), String> {
    of_this_generation(row, place, token)?;
    match row.item_epoch {
        None => Err(format!(
            "{place} holds it open, and the record does not answer the item's own epoch yet \
             (configuration migration 0046): upgrade the configuration store"
        )),
        Some(own) if token.epoch >= own => Err(format!(
            "{place} holds it open at epoch {}, and the record's last switch of it minted {own}: \
             opened by a change the record lost",
            token.epoch
        )),
        Some(_) => Ok(()),
    }
}

/// What becomes of an open head the record does not name, beside the open
/// one it does (M2 4.2, Crashes; I8). It is never opened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Stray {
    /// Let go there: an earlier source whose let-go a failover lost, with
    /// nothing the named head's chain does not hold.
    LetGo,
    /// To be held unserved in both databases, for this: it may hold what
    /// was acknowledged and the record does not place (4.7 step 5).
    Mismatch(String),
}

/// What becomes of `stray`, a head in another of the store's databases than
/// the one the record's `row` names, beside `named`, the head there. None
/// where nothing is to be done of it: the item is under a move, `named` is
/// not open under the row's token, so the item's last move is owed first,
/// or `stray` is not open. Let go where it is open under an older token of
/// the record's generation, no restore's stamp, below the item's own epoch,
/// at or before the last close, its rows reaching its head, and the two
/// chains agree there; a mismatch otherwise.
///
/// `digests` answers the stray's digest and the named chain's, both at the
/// sequence it is given, the stray's head: asked only where all else holds.
/// The caller asks this under the stray's own lock, after the record, and
/// writes the let-go under that lock.
pub fn stray_of<D: PartialEq, E>(
    row: &Assigned,
    named: &Held,
    stray: &Held,
    digests: impl FnOnce(u64) -> Result<(D, D), E>,
) -> Result<Option<Stray>, E> {
    let served = named.state == State::Open && named.token == row.token;
    if row.moving_to.is_some() || !served || stray.state != State::Open {
        return Ok(None);
    }
    if let Err(why) = left_by_an_earlier_move(row, stray) {
        return Ok(Some(Stray::Mismatch(why)));
    }
    let (its, the_named) = digests(stray.head)?;
    Ok(Some(if its == the_named {
        Stray::LetGo
    } else {
        Stray::Mismatch(format!(
            "{} holds it open through {}, and the two differ there",
            stray.place, stray.head
        ))
    }))
}

/// Why `stray`, an open head the record does not name, is not one an
/// earlier move of the item's left, as far as its own head says.
fn left_by_an_earlier_move(row: &Assigned, stray: &Held) -> Result<(), String> {
    let place = &stray.place;
    let Some(closed) = row.closed_sequence else {
        return Err(format!(
            "{place} holds it open, and the record holds no close of a move it switched"
        ));
    };
    none_past(closed, &[Some(stray.clone())])?;
    if stray.head != stray.rows {
        return Err(format!(
            "{place} holds it open at {}, and its rows end at {}",
            stray.head, stray.rows
        ));
    }
    opened_before_the_last_switch(row, place, stray.token)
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

/// Said beside the name of a database that holds an item past its last
/// move's close: what ends the hold.
// INTERIM(v32): an item one of its store's databases holds past its last move's close stays held, its writes refused, and no command settles which history stands; ended by lane B4's admin act
pub const NO_COMMAND_YET: &str = "no command settles this yet";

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
             record does not hold ({NO_COMMAND_YET})",
            held.place,
            held.head.max(held.rows)
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(generation: u32, epoch: u64) -> Token {
        Token { generation, epoch }
    }

    /// Switched at 7 under epoch 5, its group's seat taken at 9 since.
    fn row() -> Assigned {
        Assigned {
            writer_group: 1,
            database: Some(1),
            token: token(2, 9),
            moving_to: None,
            closed_sequence: Some(7),
            item_epoch: Some(5),
        }
    }

    fn open(place: &str, at: u64, token: Token) -> Held {
        Held {
            place: place.into(),
            state: State::Open,
            head: at,
            rows: at,
            token,
        }
    }

    #[test]
    fn a_third_database_counts_for_an_open_only_past_the_close() {
        let at = |head: u64| open("database 0", head, token(2, 1));
        let counts = |d, source, head| counts_for_the_open(d, 1, source, 7, Some(&at(head)));
        assert!(counts(0, Some(2), 8));
        assert!(!counts(0, Some(2), 7));
        assert!(!counts_for_the_open(0, 1, Some(2), 7, None));
        // The two it rests on, and every one where the source is not known.
        assert!(counts(1, Some(2), 7) && counts(2, Some(2), 7) && counts(0, None, 7));
    }

    fn named() -> Held {
        open("database 1", 12, token(2, 9))
    }

    fn alike(_: u64) -> Result<(u8, u8), ()> {
        Ok((1, 1))
    }

    /// Answered with no digest asked for.
    fn unasked(row: &Assigned, named: &Held, stray: &Held) -> Option<Stray> {
        stray_of(row, named, stray, |_| Err::<(u8, u8), _>("asked")).expect("no digest asked")
    }

    #[test]
    fn an_earlier_source_is_let_go_at_or_before_the_close() {
        for at in [0, 3, 7] {
            let stray = open("database 0", at, token(2, 4));
            let asked = |sequence| {
                assert_eq!(sequence, at);
                alike(sequence)
            };
            assert_eq!(
                stray_of(&row(), &named(), &stray, asked),
                Ok(Some(Stray::LetGo))
            );
        }
    }

    #[test]
    fn a_stray_whose_digest_differs_is_a_mismatch_and_one_not_read_is_no_answer() {
        let stray = open("database 0", 3, token(2, 4));
        let differs = stray_of(&row(), &named(), &stray, |_| Ok::<_, ()>((1, 2)));
        assert!(
            matches!(&differs, Ok(Some(Stray::Mismatch(why))) if why.contains("differ there")),
            "{differs:?}"
        );
        let silent = stray_of(&row(), &named(), &stray, |_| Err::<(u8, u8), _>("silent"));
        assert_eq!(silent, Err("silent"));
    }

    #[test]
    fn any_other_open_head_is_a_mismatch_so_named() {
        let of = |at, held| open("database 0", at, held);
        let mut torn = of(7, token(2, 4));
        torn.rows = 6;
        let mut no_close = row();
        no_close.closed_sequence = None;
        let mut no_epoch = row();
        no_epoch.item_epoch = None;
        for (row, stray, says) in [
            (row(), of(8, token(2, 4)), "past its last move's close 7"),
            (row(), torn, "its rows end at 6"),
            (row(), of(7, token(2, 5)), "a change the record lost"),
            (row(), of(7, token(2, 0)), "not settled across a restore"),
            (row(), of(7, token(1, 4)), "not settled across a restore"),
            (no_close, of(7, token(2, 4)), "holds no close"),
            (no_epoch, of(7, token(2, 4)), "migration 0046"),
        ] {
            match unasked(&row, &named(), &stray) {
                Some(Stray::Mismatch(why)) => {
                    assert!(why.contains(says) && why.contains("database 0"), "{why}")
                }
                other => panic!("{says}: {other:?}"),
            }
        }
    }

    #[test]
    fn nothing_is_done_before_the_named_head_is_open_under_the_row_nor_under_a_move() {
        let stray = open("database 0", 7, token(2, 4));
        let mut let_go = named();
        let_go.state = State::LetGo { whole: true };
        let older = open("database 1", 12, token(2, 5));
        let mut moving = row();
        moving.moving_to = Some((0, 0));
        assert_eq!(unasked(&row(), &let_go, &stray), None);
        assert_eq!(unasked(&row(), &older, &stray), None);
        assert_eq!(unasked(&moving, &named(), &stray), None);
        let mut gone = stray;
        gone.state = State::LetGo { whole: false };
        assert_eq!(unasked(&row(), &named(), &gone), None);
    }
}
