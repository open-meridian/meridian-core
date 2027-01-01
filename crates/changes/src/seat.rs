//! A seat taken through the ownership record (M2 2.3, 4.1 step 1, 4.6): the
//! calls of `ownership_take_seat`, `ownership_seat_now` and `ownership_seed_seat`
//! (migration 0039), and the read-back that settles a take whose outcome is
//! not known.
//!
//! A take is one compare-and-set against the seat as the taker read it
//! ([`now`]), by a taker at the record's writer-group count, with `epoch =
//! nextval` from the record's one sequence: the record's answer, `(generation,
//! epoch)`, is the only source of a token (M2 2.3, item 4). It comes back
//! one of three ways, as a raise of the generation does
//! ([`crate::generation`]): won, refused (SQLSTATE P0001 with [`REFUSED`]
//! before its words; nothing written), not made for a right the login
//! lacks (nothing written, and nothing said of the seat), or not known
//! (anything else). On not known the taker reads the seat back on a
//! new session, which first ends the session the take was sent on, and holds
//! nothing until it has ([`take`]).
//!
//! A member whose take was refused takes nothing: it writes nothing, and its
//! store raises nothing. Why a take took nothing is typed ([`NotTaken`]):
//! the record's refusal of the seat apart from everything else, so what a
//! member does next never reads the words (review-b1-pr2-r2-b L1).

#[cfg(feature = "scratch")]
use crate::scratch::read_only;
use std::sync::{Arc, Mutex, OnceLock};

use crate::generation::{end, said, session, Session, Unread};
use crate::token::Token;

/// Every refusal of a take begins with this.
pub const REFUSED: &str = "seat take refused:";

/// The SQLSTATE of a take's refusal that time settles
/// (`object_not_in_prerequisite_state`): its words begin with [`REFUSED`]
/// too ([`NotTaken::NotYet`]).
pub const NOT_YET: &str = "55000";

/// Every refusal of a seed begins with this.
pub const SEED_REFUSED: &str = "seat seed refused:";

/// A raise with no token, refused where the store's writer holds its seat
/// through the record (M2 3.2: "both self-minted raises go"; 2.3: the
/// record's answer is the only source of a token).
pub const MINTS_NONE: &str = "a writer holding its seat through the ownership record mints no \
     epoch: it raises only to the record's token";

/// A member's seat: its store, as its component is named (`bor`, `lake`,
/// `instrument`, `street`, `conductor`), its writer group (0 for a
/// single-writer component) and the writer-group count it runs at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Seat {
    pub store: String,
    pub writer_group: u32,
    pub writer_groups: u32,
}

/// The seat as the record holds it now, in one statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Now {
    /// None: the seat is free.
    pub holder: Option<String>,
    /// 0: never taken.
    pub epoch: u64,
    pub generation: u32,
    /// The store's count in the record; none before its migrate seeded it.
    pub writer_groups: Option<u32>,
}

/// How a take came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Take {
    /// The seat is the taker's, under this token.
    Won(Token),
    /// Refused, and nothing written: its words.
    Refused(String),
    /// Refused for what time settles ([`NOT_YET`]), nothing written: its
    /// words.
    NotYet(String),
    /// Not made: the login lacks a right the call needs. Nothing written,
    /// and nothing the record said of the seat.
    NoRight(String),
    /// Not sent: its transaction could not begin. Nothing written, and
    /// nothing the record said of the seat; a session lost, never a right
    /// lacked ([`Self::NoRight`]), from which a member tells it by this
    /// type and not by its words.
    NotBegun(String),
    /// Not known whether it landed: read back before anything else.
    NotKnown(String),
}

/// A seat taken: its token, and its group's items each with its token and
/// database, as the record answered them in the take's own transaction
/// (M2 4.1 step 1), so the taker's view of what it owns is as of its own
/// seat's epoch. A single-writer component's seat has no items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Taken {
    pub token: Token,
    pub items: Vec<crate::assignment::ItemToken>,
}

/// A take of a seat with no items: a single-writer component's.
impl From<Token> for Taken {
    fn from(token: Token) -> Self {
        Self {
            token,
            items: Vec::new(),
        }
    }
}

/// Why a take took nothing, with its words.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotTaken {
    /// The record answered, and the seat is not this member's to take
    /// ([`REFUSED`] before its words): its count is not the record's, or a
    /// re-take finds nobody holding it at an epoch not this member's.
    Refused(String),
    /// The record answered, and the seat is taken by nobody until time
    /// settles what it waits on ([`REFUSED`] before its words, SQLSTATE
    /// [`NOT_YET`]): the control database in recovery, no raise named for
    /// its identity, the store's shape not seeded or its seed not passed
    /// (M2 2.5, 6.4). A writer that took its lease gives it back and stands
    /// by again; it never ends its process for it (review rows PR 1 R4 F4).
    NotYet(String),
    /// The record answered, and another member holds the seat at an epoch
    /// past the one this take read: it took it ([`REFUSED`] before its
    /// words). Read from the seat, never from the words (L1): a writer
    /// with no lease that meets it does not take that seat again in the
    /// same process (M2 I5, as ruled 2026-12-20).
    AnotherTook(String),
    /// The take was not made: the login lacks a right its call needs
    /// (SQLSTATE 42501). Nothing the record said of the seat, and nothing
    /// another try settles: every member of the store has that login. A
    /// leased member ends for it, keeping its lease; every other failure
    /// it tries again (M2 4.1.1; DL 2026-12-24, "PR 254, a take-over while
    /// the database changes its primary").
    NoRight(String),
    /// The record answered a take again: nobody holds the seat, a raise of
    /// the generation having cleared it, and it was last taken at an epoch
    /// this member did not take it at ([`REFUSED`] before its words).
    /// Another's take, or its own whose answer was lost, and nothing here
    /// tells which: asked again, it is refused alike for good. The member
    /// steps down, and a start takes the seat from no holder (M2 4.6).
    LastTakenSince(String),
    /// Nothing the record said of the seat: the record not reached, a
    /// session not to be used, a read that failed, a transaction not
    /// begun, a read-back that failed, or a take whose answer was lost
    /// and which the read-back shows did not land, no other member
    /// holding the seat.
    Failed(String),
}

impl NotTaken {
    /// Whether the record refused the seat.
    pub fn refused(&self) -> bool {
        matches!(
            self,
            Self::Refused(_) | Self::NotYet(_) | Self::AnotherTook(_) | Self::LastTakenSince(_)
        )
    }

    /// Whether the refusal is one time settles ([`Self::NotYet`]).
    pub fn not_yet(&self) -> bool {
        matches!(self, Self::NotYet(_))
    }

    /// Whether the take was never made for a right its login lacks
    /// ([`Self::NoRight`]).
    pub fn no_right(&self) -> bool {
        matches!(self, Self::NoRight(_))
    }

    /// Whether another member took the seat since this take read it.
    pub fn another_took(&self) -> bool {
        matches!(self, Self::AnotherTook(_))
    }

    /// Whether a member refused so gives its seat up, and never asks for it
    /// again in this process: another took it, or nobody holds it and its
    /// last take is none this member knows.
    pub fn steps_down(&self) -> bool {
        self.another_took() || matches!(self, Self::LastTakenSince(_))
    }
}

impl std::fmt::Display for NotTaken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(words)
            | Self::NotYet(words)
            | Self::AnotherTook(words)
            | Self::NoRight(words)
            | Self::LastTakenSince(words)
            | Self::Failed(words) => f.write_str(words),
        }
    }
}

const READ: &str = "the read of the seat (SELECT ownership_seat_now)";

/// The seat now, read through its function: what a taker reads first.
pub fn now(client: &mut postgres::Client, seat: &Seat) -> Result<Now, String> {
    read_now(client, seat)
        .map_err(|failed| format!("{READ}: {}", crate::as_read::said_locking(&failed)))
}

/// [`now`] as a take first reads it: a login that may not call the read
/// (SQLSTATE 42501) is told by its type, as one that may not call the take
/// is ([`Take::NoRight`]) -- no other try settles it, and its member ends
/// naming the login not made, where a read that failed is tried again.
fn first_read(client: &mut postgres::Client, seat: &Seat) -> Result<Now, NotTaken> {
    read_now(client, seat).map_err(|failed| {
        match Unread::of(&failed, format!("{READ}: {}", said(&failed))) {
            Unread::NoRight(words) => NotTaken::NoRight(words),
            Unread::Failed(words) => NotTaken::Failed(words),
        }
    })
}

fn read_now(client: &mut postgres::Client, seat: &Seat) -> Result<Now, postgres::Error> {
    let group = i32::try_from(seat.writer_group).unwrap_or(i32::MAX);
    #[cfg(feature = "scratch")]
    read_only::left_out(client, read_only::LeftOut::SeatNow);
    // Its columns: holder, epoch, generation, writer_groups.
    let row = crate::as_read::read_locking(client, "ownership_seat_now", [&seat.store, &group])?;
    #[cfg(feature = "scratch")]
    read_only::opened(client);
    let epoch: i64 = row.try_get(1)?;
    let generation: i32 = row.try_get(2)?;
    let writer_groups: Option<i32> = row.try_get(3)?;
    Ok(Now {
        holder: row.try_get(0)?,
        // The columns' CHECKs hold them at 0 or more.
        epoch: u64::try_from(epoch).unwrap_or_default(),
        generation: u32::try_from(generation).unwrap_or_default(),
        writer_groups: writer_groups.and_then(|count| u32::try_from(count).ok()),
    })
}

/// Call the take for `holder`, from the seat as it was `read`, saying `why`.
pub fn call(
    client: &mut impl postgres::GenericClient,
    seat: &Seat,
    read: &Now,
    holder: &str,
    why: &str,
) -> Take {
    let group = i32::try_from(seat.writer_group).unwrap_or(i32::MAX);
    let count = i32::try_from(seat.writer_groups).unwrap_or(i32::MAX);
    let expected = i64::try_from(read.epoch).unwrap_or(i64::MAX);
    match client.query_one(
        "SELECT generation, epoch FROM ownership_take_seat($1, $2, $3, $4, $5, $6, $7)",
        &[
            &seat.store,
            &group,
            &count,
            &read.holder,
            &expected,
            &holder,
            &why,
        ],
    ) {
        Ok(row) => {
            let token = row
                .try_get::<_, i32>(0)
                .and_then(|generation| Ok((generation, row.try_get::<_, i64>(1)?)));
            match token {
                Ok((generation, epoch)) => match Token::from_stored(generation, epoch) {
                    Ok(token) => Take::Won(token),
                    Err(odd) => Take::NotKnown(format!("{CALLED} answered {odd}")),
                },
                Err(failed) => Take::NotKnown(format!("{CALLED}: {}", said(&failed))),
            }
        }
        Err(failed) => match failed.as_db_error() {
            Some(db)
                if db.code() == &postgres::error::SqlState::RAISE_EXCEPTION
                    && db.message().starts_with(REFUSED) =>
            {
                Take::Refused(db.message().to_string())
            }
            Some(db) if db.code().code() == NOT_YET && db.message().starts_with(REFUSED) => {
                Take::NotYet(db.message().to_string())
            }
            // Refused before the function ran: nothing written, known. Not
            // a refusal of the seat: the record said nothing of it.
            Some(db) if db.code() == &postgres::error::SqlState::INSUFFICIENT_PRIVILEGE => {
                Take::NoRight(format!(
                    "{CALLED}: {} ownership_take_seat: {}",
                    crate::serving::NO_EXECUTE,
                    db.message()
                ))
            }
            _ => Take::NotKnown(format!("{CALLED}: {}", said(&failed))),
        },
    }
}

/// The take's statement, as its errors name it.
const CALLED: &str = "the take (SELECT ownership_take_seat)";

/// Whether `holder`'s take from `read` landed, for a take whose outcome is
/// not known: the token where the seat is `holder`'s at an epoch past the
/// one read, none where it is not. `lost`, the session the take was sent
/// on, is ended first, so a take sent and not yet run never lands after
/// this answers; the seat is read FOR SHARE, so a take in flight on another
/// session settles first.
pub fn landed(
    client: &mut postgres::Client,
    seat: &Seat,
    read: &Now,
    holder: &str,
    lost: Option<&Session>,
) -> Result<Option<Token>, String> {
    read_back(client, seat, lost).map(|after| taken_at(&after, read, holder))
}

/// The seat read back, `lost` ended first ([`landed`]).
fn read_back(
    client: &mut postgres::Client,
    seat: &Seat,
    lost: Option<&Session>,
) -> Result<Now, String> {
    if let Some(lost) = lost {
        end(client, lost)?;
    }
    now(client, seat)
}

/// The token `holder` took the seat at, where `after` holds it so at an
/// epoch past the one `read`.
fn taken_at(after: &Now, read: &Now, holder: &str) -> Option<Token> {
    (after.holder.as_deref() == Some(holder) && after.epoch > read.epoch).then_some(Token {
        generation: after.generation,
        epoch: after.epoch,
    })
}

/// Whether another member than `holder` holds the seat `after`, at an
/// epoch past the one `read`: it took it since, the holder `read` included
/// (M2 I5 as ruled 2026-12-20). Only a take sets the epoch of a seat that
/// was ever taken: the seed never raises one (M2 2.5; DL 2026-12-23). A
/// seat a raise cleared keeps its epoch and names no holder, and is no
/// other's.
fn moved_to_another(after: &Now, read: &Now, holder: &str) -> bool {
    after.epoch > read.epoch && after.holder.as_deref().is_some_and(|held| held != holder)
}

/// Take `seat` for `holder`, saying `why` (4.1 step 1): read it, take it
/// from what was read, and on an answer not known read it back on a session
/// `open` makes, the take's own session ended first. The token where it
/// was taken; where it was refused, or not known and not found taken, why
/// ([`NotTaken`]), and nothing taken.
pub fn take(
    open: &dyn Fn() -> Result<postgres::Client, String>,
    seat: &Seat,
    holder: &str,
    why: &str,
) -> Result<Token, NotTaken> {
    take_items(open, seat, holder, why).map(|taken| taken.token)
}

/// [`take`], answering the group's items too, each with its token and
/// database, as the record answered them in the take's own transaction
/// (M2 4.1 step 1): what a writer taking over hands its stores.
pub fn take_items(
    open: &dyn Fn() -> Result<postgres::Client, String>,
    seat: &Seat,
    holder: &str,
    why: &str,
) -> Result<Taken, NotTaken> {
    taking(&plainly(open), seat, holder, why, None, &mut None)
}

/// `open`, an opener that types nothing: every session it does not open
/// is one not reached ([`Unread::Failed`]).
fn plainly(
    open: &dyn Fn() -> Result<postgres::Client, String>,
) -> impl Fn() -> Result<postgres::Client, Unread> + '_ {
    move || open().map_err(Unread::Failed)
}

/// [`take_items`], for a member whose earlier take through `first` was
/// refused or lost and not read after (review rows PR 1 R4 F6 b): `first`
/// holds the seat as that take read it, and while it does the seat is
/// taken from nobody another took it to since -- [`NotTaken::AnotherTook`]
/// instead, final for the member's process (M2 I5 as ruled 2026-12-20).
/// A take refused or lost whose read after failed sets `first` where it
/// is not set, and so do a lost take the read-back shows did not land, and
/// one refused for what time settles ([`NotTaken::NotYet`]): the member asks
/// again then, and what it waited on settles for a newer start of the seat's
/// writer too, which it must not depose (review rows PR 1, R5 F6). A take
/// won clears it. The member keeps it until its next start, or its next
/// grant of the seat's lease.
pub fn take_items_since(
    open: &dyn Fn() -> Result<postgres::Client, String>,
    seat: &Seat,
    holder: &str,
    why: &str,
    first: &mut Option<Now>,
) -> Result<Taken, NotTaken> {
    take_items_since_on(&plainly(open), seat, holder, why, first)
}

/// [`take_items_since`], on sessions whose opener tells a right its login
/// lacks by type ([`Unread::NoRight`]: not opened, or not passed by its
/// look, for SQLSTATE 42501): answered [`NotTaken::NoRight`], as a seat's
/// read or a take refused so is, never read out of the words. What a
/// member takes its seat through.
pub fn take_items_since_on(
    open: &dyn Fn() -> Result<postgres::Client, Unread>,
    seat: &Seat,
    holder: &str,
    why: &str,
    first: &mut Option<Now>,
) -> Result<Taken, NotTaken> {
    taking(open, seat, holder, why, None, first)
}

/// Take `seat` again for `holder`, under a fresh epoch, saying `why`: a
/// store of its writer's on a new database timeline (M2 4.6). As [`take`],
/// and refused, nothing taken, where the seat is another member's now: it
/// took it, and this writer steps down once its heads say so (3.4). A seat
/// nobody holds -- a raise of the generation cleared it (4.7 step 3, 6.4)
/// -- is taken afresh, as a takeover's compare-and-set takes it from no
/// holder: the deployment re-takes every seat under the new generation,
/// and its owner re-takes it (4.6; review-b1-pr2 A-F6, B-5). Its owner
/// alone: only where the seat's epoch is `held`, the epoch this member
/// last took the seat at -- as the member's record of its takes gives it,
/// never one store's fence epoch, which lags the record on a writer with
/// more than one database (verify-b1-pr2-r3 N1). A raise clears the holder
/// and keeps the epoch, so the epoch names
/// the seat's last holder; a member deposed before the raise holds an
/// earlier one, and is refused, nothing taken (review-b1-pr2-r2 R5; 3.2):
/// [`NotTaken::LastTakenSince`].
pub fn take_again(
    open: &dyn Fn() -> Result<postgres::Client, String>,
    seat: &Seat,
    holder: &str,
    why: &str,
    held: u64,
) -> Result<Taken, NotTaken> {
    take_again_on(&plainly(open), seat, holder, why, held)
}

/// [`take_again`], on sessions whose opener tells a right its login lacks
/// by type ([`take_items_since_on`]).
pub fn take_again_on(
    open: &dyn Fn() -> Result<postgres::Client, Unread>,
    seat: &Seat,
    holder: &str,
    why: &str,
    held: u64,
) -> Result<Taken, NotTaken> {
    taking(open, seat, holder, why, Some(held), &mut None)
}

fn taking(
    open: &dyn Fn() -> Result<postgres::Client, Unread>,
    seat: &Seat,
    holder: &str,
    why: &str,
    again: Option<u64>,
    first: &mut Option<Now>,
) -> Result<Taken, NotTaken> {
    taking_on(open, seat, holder, why, again, first).map_err(|failed| match failed {
        // A statement on an open session to the record that ran past its
        // timeout is the control database not answering too (T12; DL
        // 2026-12-14, "RULING (A) on v32-b1-rows-part3a's questions"):
        // named as a session not opened is. A refusal stays one: the
        // record answered it.
        NotTaken::Failed(words)
            if words.contains(crate::serving::CANCELLED) && !words.contains(CONTROL_SILENT) =>
        {
            NotTaken::Failed(silent(&words))
        }
        other => other,
    })
}

fn taking_on(
    open: &dyn Fn() -> Result<postgres::Client, Unread>,
    seat: &Seat,
    holder: &str,
    why: &str,
    again: Option<u64>,
    first: &mut Option<Now>,
) -> Result<Taken, NotTaken> {
    // A session not opened, or not passed by its look, for a right its
    // login lacks is told by its type here too, as the read's and the
    // take's are: no other try settles it.
    let mut client = open().map_err(|failed| match failed {
        Unread::NoRight(words) => NotTaken::NoRight(words),
        Unread::Failed(words) => NotTaken::Failed(words),
    })?;
    let read = first_read(&mut client, seat)?;
    if let Some(before) = first.as_ref() {
        if moved_to_another(&read, before, holder) {
            return Err(NotTaken::AnotherTook(format!(
                "{REFUSED} the seat {}/{} is {}@{} now; this member's take read it at epoch {} \
                 and took nothing: another took it since",
                seat.store,
                seat.writer_group,
                read.holder.as_deref().unwrap_or("none"),
                read.epoch,
                before.epoch
            )));
        }
    }
    match (again, read.holder.as_deref()) {
        (Some(_), Some(another)) if another != holder => {
            return Err(NotTaken::AnotherTook(format!(
                "{REFUSED} the seat {}/{} is {another}@{} now, not this member's; another took it",
                seat.store, seat.writer_group, read.epoch
            )));
        }
        (Some(held), None) if read.epoch != held => {
            return Err(NotTaken::LastTakenSince(format!(
                "{REFUSED} the seat {}/{} nobody holds was last taken at epoch {}, not this \
                 writer's {held}; its last holder re-takes it, or a takeover takes it",
                seat.store, seat.writer_group, read.epoch
            )));
        }
        _ => {}
    }
    let sent_on = session(&mut client).map_err(NotTaken::Failed)?;
    // The take and its group's items in one transaction (M2 4.1 step 1):
    // the seat's row is held by the take until the commit, so no other take
    // of it falls between, and each item's token is made with this seat's
    // epoch.
    let words = match crate::transaction::write_ending(
        &mut client,
        // Not begun: nothing sent, and nothing the record said of the seat.
        |failed| Take::NotBegun(said(&failed)),
        |tx| match call(&mut **tx, seat, &read, holder, why) {
            Take::Won(token) => {
                crate::assignment::list(&mut **tx, &seat.store, Some(seat.writer_group))
                    .map(|listed| Taken {
                        token,
                        items: listed.items,
                    })
                    .map_err(Take::NotKnown)
            }
            not => Err(not),
        },
        |taken, commit| {
            commit
                .commit()
                .map(|()| taken)
                .map_err(|failed| Take::NotKnown(format!("{CALLED}'s commit: {}", said(&failed))))
        },
    ) {
        Ok(taken) => {
            *first = None;
            return Ok(taken);
        }
        // Whether another took it since the read: the seat read again on
        // the take's session, its transaction over, never the words (L1).
        // Not read: the read kept, and no other holder taken from on it.
        Err(Take::Refused(words)) => {
            let moved = now(&mut client, seat).map(|after| moved_to_another(&after, &read, holder));
            return Err(match moved {
                Ok(true) => NotTaken::AnotherTook(words),
                Ok(false) => NotTaken::Refused(words),
                Err(failed) => {
                    first.get_or_insert(read);
                    NotTaken::Refused(format!("{words}; not read after: {failed}"))
                }
            });
        }
        Err(Take::NotYet(words)) => {
            first.get_or_insert(read);
            return Err(NotTaken::NotYet(words));
        }
        Err(Take::NoRight(words)) => return Err(NotTaken::NoRight(words)),
        Err(Take::NotBegun(words)) => return Err(NotTaken::Failed(words)),
        Err(Take::NotKnown(words)) => words,
        Err(Take::Won(token)) => {
            return Err(NotTaken::Failed(format!(
                "{CALLED} answered {token:?} and was not kept"
            )))
        }
    };
    drop(client);
    let mut again = open().map_err(|failed| {
        first.get_or_insert(read.clone());
        NotTaken::Failed(format!(
            "{words}; the read-back could not connect: {failed}"
        ))
    })?;
    match read_back(&mut again, seat, Some(&sent_on)).map(|after| {
        (
            taken_at(&after, &read, holder),
            moved_to_another(&after, &read, holder),
        )
    }) {
        Ok((Some(token), _)) => {
            // Its items read back in one snapshot with the seat's epoch:
            // where the seat has moved on since, its tokens are not that
            // take's (M2 2.3). Another took it where another holds it; taken
            // again by this same member, or not read, it is asked again (4.1
            // step 4).
            match crate::assignment::list(&mut again, &seat.store, Some(seat.writer_group)) {
                Ok(listed) if listed.seat_epoch == Some(token.epoch) => {
                    *first = None;
                    Ok(Taken {
                        token,
                        items: listed.items,
                    })
                }
                Ok(_) => {
                    let lost = format!(
                        "not taken: the take's answer was lost ({words}), and the seat read back \
                         at epoch {}",
                        token.epoch
                    );
                    match now(&mut again, seat) {
                        Ok(since) if moved_to_another(&since, &read, holder) => {
                            Err(NotTaken::AnotherTook(format!(
                                "{REFUSED} {lost} is at epoch {} now: another took it",
                                since.epoch
                            )))
                        }
                        since => {
                            first.get_or_insert(read);
                            Err(NotTaken::Failed(match since {
                                Ok(since) => format!(
                                    "{lost} is at epoch {} now, no other member's: ask again",
                                    since.epoch
                                ),
                                Err(failed) => {
                                    format!("{lost} has moved on, and is not read since: {failed}")
                                }
                            }))
                        }
                    }
                }
                Err(failed) => Err(NotTaken::Failed(format!(
                    "{words}; not known which items the seat holds: the read-back failed: {failed}"
                ))),
            }
        }
        Ok((None, true)) => Err(NotTaken::AnotherTook(format!(
            "{REFUSED} not taken: the take's answer was lost ({words}), and the read-back \
             finds the seat another's since: another took it"
        ))),
        // Not landed, and no other member holds the seat: the record
        // refused nothing, and the attempt got nothing through (M2 4.1.1
        // (e); the CTO, 2026-12-24). The read is kept, as where the
        // read-back failed: a take by another before the next try is told.
        Ok((None, false)) => {
            first.get_or_insert(read);
            Err(NotTaken::Failed(format!(
                "not taken: the take's answer was lost ({words}), and the read-back finds the \
                 seat not taken, by this member or another"
            )))
        }
        Err(failed) => {
            first.get_or_insert(read);
            Err(NotTaken::Failed(format!(
                "{words}; not known whether the seat was taken: the read-back failed: {failed}"
            )))
        }
    }
}

/// The words a write of `item` is refused with, to be asked again, where the
/// record holds `seat` as this same member's at `now`, another token than
/// the one it took it under: its own take since, not answered or not held
/// here yet.
pub fn held_since(item: &str, seat: &Seat, now: &Now) -> String {
    format!(
        "{item}'s token is not learnt: the seat {}/{} is this member's at generation {} epoch {}, \
         a take of its own it does not hold here yet: ask again",
        seat.store, seat.writer_group, now.generation, now.epoch
    )
}

/// The words every take of a seat is refused with while the control
/// database does not answer (M2 6.1, T12): named, so the operator's next
/// look is at that database. Commits and reads under the tokens members
/// hold go on: the record is off the commit path.
pub const CONTROL_SILENT: &str = "the control database (the ownership record) does not answer: \
     no seat, shard, item or shape can change until it does; writers keep what they hold";

/// `failed`, a session on the record that could not be opened, or a
/// statement on one that ran past its timeout, named as the control
/// database's silence (T12); one refused unasked since its caller's time was
/// spent ([`CALLERS_TIME_SPENT`]), or ended by it ([`CALLERS_TIME_ENDED`]),
/// says that alone, and nothing of the database.
pub fn silent(failed: &str) -> String {
    match failed.contains(CALLERS_TIME_SPENT) || failed.contains(CALLERS_TIME_ENDED) {
        true => failed.to_string(),
        false => format!("{CONTROL_SILENT}: {failed}"),
    }
}

/// What an ask of a database is refused with, unasked, where nothing is left
/// of its caller's time ([`crate::answering::until`]).
pub const CALLERS_TIME_SPENT: &str = "not asked: its caller's time was spent";

/// What an ask of a database is refused with that the request it is made for
/// ended, sooner than the database is taken for silent.
pub const CALLERS_TIME_ENDED: &str = "its caller's time ended before an answer came";

/// `failed`, an act's statement on the record, named as the control
/// database's silence where it ran past its timeout ([`silent`]), and as
/// it is otherwise: a first placement's, a read on a miss's (M2 6.1, 4.5;
/// T12).
pub fn silent_where_cancelled(failed: String) -> String {
    if failed.contains(crate::serving::CANCELLED) && !failed.contains(CONTROL_SILENT) {
        silent(&failed)
    } else {
        failed
    }
}

/// Seed `seat`'s epoch from `epoch`, the greatest head epoch its store
/// found for that writer group in any of its databases (M2 2.5): the count
/// recorded, the seat's epoch raised to it where below and no take has ever
/// set it, the record's sequence moved past it. A seat a take set keeps its
/// holder and its epoch, a raise of the generation having cleared it or not
/// (M2 3.2, 4.7 step 3; DL 2026-12-23): the epoch names its last holder,
/// which re-takes it by that, and a migrate runs beside the members on
/// every upgrade.
/// Answers the seat's epoch after.
/// `epoch` -1 -- a pointer head in that database and no open head there --
/// is not refused there and raises nothing: [`check_seed`] decides across
/// the store's databases. Below -1, one at the ceiling (M2 3.1) and a group
/// past the count are refused by name.
pub fn seed(client: &mut postgres::Client, seat: &Seat, epoch: i64) -> Result<u64, String> {
    let group = i32::try_from(seat.writer_group).unwrap_or(i32::MAX);
    let count = i32::try_from(seat.writer_groups).unwrap_or(i32::MAX);
    client
        .query_one(
            "SELECT ownership_seed_seat($1, $2, $3, $4)",
            &[&seat.store, &count, &group, &epoch],
        )
        .and_then(|row| row.try_get::<_, i64>(0))
        .map(|seeded| u64::try_from(seeded).unwrap_or_default())
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(SEED_REFUSED) => db.message().to_string(),
            _ => format!(
                "the seed of {}'s writer group {} (SELECT ownership_seed_seat): {}",
                seat.store,
                seat.writer_group,
                said(&failed)
            ),
        })
}

/// A shard fence as one of a store's databases keeps it, for the record's
/// seed ([`seed_shard`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardFence {
    pub instance: String,
    pub shard: u32,
    pub epoch: i64,
}

/// Every refusal of a shard fence's seed begins with this.
pub const SHARD_SEED_REFUSED: &str = "shard seed refused:";

/// Seed the record's `shard` row of (`instance`, `shard`) from `epoch`, the
/// fence one of a store's databases keeps for it (`book_shard_fence`,
/// `lake_shard_fence`; M2 2.4, 2.5 "shard fences included"; ruled
/// 2026-12-14): its epoch raised to the greater, its holder kept, the
/// record's sequence moved past it, one backfilled change row where it
/// raised, valid from `valid_from_ns` where the store keeps a time (none
/// is a gap). Re-runnable. Answers the row's epoch after. One at the
/// ceiling (M2 3.1) is refused by name, nothing written.
///
/// Its limit: the row is a floor, true as of the migrate that raised it. A
/// shard's takes are numbered in the store ([`crate::shard_fence::take`]),
/// so one after that migrate's read, by this release or the one before, is
/// not in the row until the next migrate, and the seed's stamp compares no
/// shard fence. Nothing reads the row in this release.
///
/// The follow-up, "the shard seed before a take the record numbers": the
/// release that numbers takes from the record must seed the fences after
/// the last writer that numbers from a store has stopped, and before its
/// own first take.
pub fn seed_shard(
    client: &mut postgres::Client,
    instance: &str,
    shard: u32,
    epoch: i64,
    valid_from_ns: Option<i64>,
) -> Result<u64, String> {
    let numbered = i32::try_from(shard).unwrap_or(i32::MAX);
    client
        .query_one(
            "SELECT ownership_seed_shard($1, $2, $3, $4)",
            &[&instance, &numbered, &epoch, &valid_from_ns],
        )
        .and_then(|row| row.try_get::<_, i64>(0))
        .map(|seeded| u64::try_from(seeded).unwrap_or_default())
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(SHARD_SEED_REFUSED) => db.message().to_string(),
            _ => format!(
                "the seed of shard {shard} of {instance} (SELECT ownership_seed_shard): {}",
                said(&failed)
            ),
        })
}

/// Check `store`'s seed, once every one of its databases has seeded (M2
/// 2.5; `ownership_check_seed`): refused by name where a seat is still at
/// 0, or an item has no database -- a pointer head reported in some
/// database ([`seed`] or [`crate::assignment::seed`] at -1) and no open
/// head seeded anywhere -- or, for the book, an account is placed in a
/// partition no database seeded. Checked, the store's seed has passed, in
/// the check's own transaction ([`pass_seed`]).
pub fn check_seed(client: &mut postgres::Client, store: &str) -> Result<(), String> {
    client
        .query_one("SELECT ownership_check_seed($1)", &[&store])
        .map(|_| ())
        .map_err(|failed| match failed.as_db_error() {
            Some(db)
                if db.message().starts_with(SEED_REFUSED)
                    || db.message().starts_with(crate::assignment::SEED_REFUSED)
                    || db.message().starts_with(crate::account::SEED_REFUSED) =>
            {
                db.message().to_string()
            }
            _ => format!(
                "the check of {store}'s seed (SELECT ownership_check_seed): {}",
                said(&failed)
            ),
        })
}

/// Record that `store`'s seed has passed (M2 2.5 rule 2: "The pass is one
/// state, read from the record"; `ownership_pass_seed`): once, a
/// `seed:<store>` change row and the shape's `seed_passed`, its sequence,
/// which it answers; on a store passed already, nothing written. Before
/// it, a take of the store's seats is refused ("seat take refused: the
/// store's seed has not passed"), and so is an account's first placement.
/// [`check_seed`] records it for a store with databases to check; a store
/// with one migrate container and nothing to check records it after its
/// seats' seed. Refused, by name, where the record has no shape for
/// `store`.
pub fn pass_seed(client: &mut postgres::Client, store: &str) -> Result<u64, String> {
    client
        .query_one("SELECT ownership_pass_seed($1)", &[&store])
        .and_then(|row| row.try_get::<_, i64>(0))
        .map(|passed| u64::try_from(passed).unwrap_or_default())
        .map_err(|failed| match failed.as_db_error() {
            Some(db) if db.message().starts_with(SEED_REFUSED) => db.message().to_string(),
            _ => format!(
                "the pass of {store}'s seed (SELECT ownership_pass_seed): {}",
                said(&failed)
            ),
        })
}

/// How a writer re-takes its seat through the record, for a store of its
/// process that finds its database on a new timeline (M2 4.6): the re-take's
/// token and the seat's items as it answered them, or why there is none.
pub type Retake = dyn Fn(&crate::TookOver, u64) -> Result<Taken, String> + Send + Sync;

/// Each component's re-take, by its name.
type Retakes = Mutex<Vec<(String, Arc<Retake>)>>;

/// Each component's re-take, set by its member once it holds its seat.
fn retakes() -> &'static Retakes {
    static RETAKES: OnceLock<Retakes> = OnceLock::new();
    RETAKES.get_or_init(Mutex::default)
}

/// `component`'s writer re-takes its seat through `retake`: what its
/// stores call on a new database timeline before they raise.
pub fn retake_through(component: &str, retake: Arc<Retake>) {
    let mut held = retakes().lock().unwrap_or_else(|held| held.into_inner());
    held.retain(|(named, _)| named != component);
    held.push((component.to_string(), retake));
}

/// `component`'s re-take, where its member holds a seat.
pub fn retake_of(component: &str) -> Option<Arc<Retake>> {
    retakes()
        .lock()
        .unwrap_or_else(|held| held.into_inner())
        .iter()
        .find(|(named, _)| named == component)
        .map(|(_, retake)| Arc::clone(retake))
}
