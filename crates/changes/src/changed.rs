//! A change of the ownership record asked in time (M2 2.3, 6.1): given up
//! on, as a listing is, where the record has not answered its first
//! statement within [`crate::as_read::ANSWERS_WITHIN`], or it all within
//! [`crate::as_read::LISTS_WITHIN`], and no later than its caller's own time
//! ([`crate::answering::until`]). What it was given up on is read back in a
//! second ask of the same form, the session it was sent on ended first: cut
//! short, it is not known. One given up on before it was sent is never sent:
//! nothing is read back, and its words say so.

use std::sync::{Arc, Mutex, PoisonError};

use crate::as_read::{Asks, OpenRecord, ROW_LOCKED};
use crate::assignment::NotSet;
use crate::generation::{end, session, Session};
use crate::seat::silent_where_cancelled;
use crate::serving::lacks_a_right;

/// What a change says whose answer is lost, and its read-back does not tell.
pub(crate) const NOT_KNOWN: &str = "not known whether it landed";

/// ... and where the read-back was not answered either.
const NOT_READ_BACK: &str = "the read-back failed";

/// Whether `words`, a change's or an act's that made one, are of a change
/// whose answer was lost and whose read-back the record answered, if only
/// that a row it reads is locked ([`ROW_LOCKED`]) or that its login lacks a
/// right ([`lacks_a_right`]): they name its silence, and it has answered
/// since.
pub fn read_back(words: &str) -> bool {
    let unread = words.split_once(NOT_READ_BACK).map(|(_, why)| why);
    words.contains(NOT_KNOWN)
        && unread.is_none_or(|why| why.contains(ROW_LOCKED) || lacks_a_right(why))
}

/// What a change came to that the record did not refuse, by its answer or
/// by what is read back.
pub(crate) enum Came<T> {
    To(T),
    /// Its words, where its answer is not known.
    NotKnown(String),
}

/// How far a change has come, settled under one lock by the thread that
/// sends it and the caller that waits.
#[derive(Default)]
enum Sending {
    #[default]
    NotSent,
    /// Sent, or about to be, on this session.
    On(Session),
    /// Its caller gave up before it was sent: it never is.
    GivenUp,
}

/// `call` made in a session `open` makes, then, its answer not known, what
/// `read` says of the record in another, given why: the change made, known
/// not made, or neither ([`NotSet::Failed`]). Given up on before it was sent,
/// it is [`NotSet::Failed`] too, and known not made.
pub(crate) fn changed<T: Send + 'static>(
    asks: &Asks,
    open: &Arc<OpenRecord>,
    call: impl FnOnce(&mut postgres::Client) -> Result<Came<T>, NotSet> + Send + 'static,
    read: impl FnOnce(&mut postgres::Client, &str) -> Result<Result<T, NotSet>, String> + Send + 'static,
) -> Result<T, NotSet> {
    let sending: Arc<Mutex<Sending>> = Arc::default();
    let sends = Arc::clone(&sending);
    let called = asks.list_in_time(open, move |client| {
        let on = session(client)?;
        {
            let mut sending = sends.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(*sending, Sending::GivenUp) {
                return Err("given up on before it was sent".into());
            }
            *sending = Sending::On(on);
        }
        #[cfg(feature = "scratch")]
        crate::scratch::read_only::writes(client);
        Ok(call(client))
    });
    let words = match called {
        Ok(Ok(Came::To(made))) => return Ok(made),
        Ok(Ok(Came::NotKnown(words))) => silent_where_cancelled(words),
        Ok(Err(not)) => return Err(not),
        Err(given_up) => given_up,
    };
    let before = std::mem::replace(
        &mut *sending.lock().unwrap_or_else(PoisonError::into_inner),
        Sending::GivenUp,
    );
    let Sending::On(lost) = before else {
        return Err(NotSet::Failed(format!(
            "{words}; not made: nothing was sent"
        )));
    };
    let why = words.clone();
    asks.list_in_time(open, move |client| {
        end(client, &lost)?;
        read(client, &why)
    })
    .unwrap_or_else(|unread| {
        Err(NotSet::Failed(format!(
            "{words}; {NOT_KNOWN}: {NOT_READ_BACK}: {unread}"
        )))
    })
}
