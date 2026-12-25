//! A change of the ownership record asked in time (M2 2.3, 6.1): given up
//! on, as a listing is, where the record has not answered its first
//! statement within [`crate::as_read::ANSWERS_WITHIN`], or it all within
//! [`crate::as_read::LISTS_WITHIN`], and no later than its caller's own time
//! ([`crate::answering::until`]). What it was given up on is read back in a
//! second ask of the same form, the session it was sent on ended first: cut
//! short, it is not known.

use std::sync::{Arc, Mutex, PoisonError};

use crate::as_read::{Asks, OpenRecord};
use crate::assignment::NotSet;
use crate::generation::{end, session, Session};
use crate::seat::silent_where_cancelled;

/// What a change came to that the record did not refuse, by its answer or
/// by what is read back.
pub(crate) enum Came<T> {
    To(T),
    /// Its words, where its answer is not known.
    NotKnown(String),
}

/// `call` made in a session `open` makes, then, its answer not known, what
/// `read` says of the record in another, given why: the change made, known
/// not made, or neither ([`NotSet::Failed`]).
pub(crate) fn changed<T: Send + 'static>(
    asks: &Asks,
    open: &Arc<OpenRecord>,
    call: impl FnOnce(&mut postgres::Client) -> Result<Came<T>, NotSet> + Send + 'static,
    read: impl FnOnce(&mut postgres::Client, &str) -> Result<Result<T, NotSet>, String> + Send + 'static,
) -> Result<T, NotSet> {
    let sent: Arc<Mutex<Option<Session>>> = Arc::default();
    let sends = Arc::clone(&sent);
    let called = asks.list_in_time(open, move |client| {
        let on = session(client)?;
        *sends.lock().unwrap_or_else(PoisonError::into_inner) = Some(on);
        Ok(call(client))
    });
    let words = match called {
        Ok(Ok(Came::To(made))) => return Ok(made),
        Ok(Ok(Came::NotKnown(words))) => silent_where_cancelled(words),
        Ok(Err(not)) => return Err(not),
        Err(given_up) => given_up,
    };
    let sent = sent.lock().unwrap_or_else(PoisonError::into_inner).take();
    let Some(lost) = sent else {
        // Given up on before anything was sent.
        return Err(NotSet::Failed(words));
    };
    let why = words.clone();
    asks.list_in_time(open, move |client| {
        end(client, &lost)?;
        read(client, &why)
    })
    .unwrap_or_else(|unread| {
        Err(NotSet::Failed(format!(
            "{words}; not known whether it landed: the read-back failed: {unread}"
        )))
    })
}
