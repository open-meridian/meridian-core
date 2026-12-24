//! What an act on a head goes by, asked of the ownership record again under
//! that head's lock (M2 4.2, 3.3): the item's row, and after it the seat of
//! whoever acts. The order says what neither alone does: a seat unchanged
//! after the row was read is one no later holder acted under before it.
//!
//! The record is another database, so its locks and a store's can wait for
//! each other where no database sees it. Every read of it here ends in
//! [`ANSWERS_WITHIN`], whatever its server does.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use crate::assignment::{self, Assigned, Item, Mover};
use crate::seat::{self, silent, silent_where_cancelled, Seat};
use crate::token::Token;

/// How a session on the record is opened.
pub type OpenRecord = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// How long a read of the record made under a store's lock is waited for:
/// below the second a store's own transaction may stand idle, so the act is
/// refused by name and its locks let go by itself.
pub const ANSWERS_WITHIN: Duration = Duration::from_millis(750);

/// The reads given up on and still waiting on their server, at most: past
/// it a read is refused unasked, so a record that takes connections and
/// never answers can't gather threads.
const UNANSWERED_AT_MOST: usize = 32;

static ASKING: AtomicUsize = AtomicUsize::new(0);

/// As [`ASKING`], of a store's other databases: counted apart, so one that
/// never answers refuses no read of the record.
static LOOKING: AtomicUsize = AtomicUsize::new(0);

/// `ask`'s answer, waited for no longer than [`ANSWERS_WITHIN`]: past it the
/// record is silent. The ask itself ends when its connection does.
pub fn in_time<T: Send + 'static>(
    ask: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    answered(&ASKING, silent, ask)
}

/// What `look` reads of a store's other databases under a lock in one of
/// them, waited for as [`in_time`] waits for the record.
pub fn elsewhere_in_time<T: Send + 'static>(
    look: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let words = |failed: &str| format!("the store's other databases were not read: {failed}");
    answered(&LOOKING, words, move || Ok(look()))
}

fn answered<T: Send + 'static>(
    asking: &'static AtomicUsize,
    silent: fn(&str) -> String,
    ask: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    struct Asking(&'static AtomicUsize);
    impl Drop for Asking {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let before = asking.fetch_add(1, Ordering::SeqCst);
    let asking = Asking(asking);
    if before >= UNANSWERED_AT_MOST {
        return Err(silent(&format!("{before} reads are not answered")));
    }
    let (answer, answered) = mpsc::channel();
    std::thread::Builder::new()
        .name("record-read".into())
        .spawn(move || {
            let _asking = asking;
            let _ = answer.send(ask());
        })
        .map_err(|failed| silent(&failed.to_string()))?;
    answered.recv_timeout(ANSWERS_WITHIN).unwrap_or_else(|_| {
        Err(silent(&format!(
            "not answered within {} ms",
            ANSWERS_WITHIN.as_millis()
        )))
    })
}

/// The item's row and the actor's seat as an act read them.
#[derive(Clone)]
pub struct AsRead {
    open: Arc<OpenRecord>,
    item: Item,
    row: Assigned,
    seat: Seat,
    actor: Mover,
    /// One session for the acts made on one reading.
    session: Arc<Mutex<Option<postgres::Client>>>,
}

impl AsRead {
    pub fn new(open: Arc<OpenRecord>, item: Item, row: Assigned, seat: Seat, actor: Mover) -> Self {
        Self {
            open,
            item,
            row,
            seat,
            actor,
            session: Arc::default(),
        }
    }

    /// The row this act goes by.
    pub fn row(&self) -> &Assigned {
        &self.row
    }

    /// The generation of the seat it acts by.
    pub fn generation(&self) -> u32 {
        self.actor.seat.generation
    }

    /// As after this move's switch, which answered `token` at `closing`: open
    /// in its target. A row that was open already, its open owed, stays it.
    pub fn switched(&self, token: Token, closing: u64) -> Self {
        let mut next = self.clone();
        if let Some((group, database)) = self.row.moving_to {
            next.row = Assigned {
                writer_group: group,
                database: Some(database),
                moving_to: None,
                token,
                closed_sequence: Some(closing),
                // The switch minted it, above every seat's.
                item_epoch: self.row.item_epoch.map(|_| token.epoch),
            };
        }
        next
    }

    /// As after this move's abort: open where it was, its token unchanged.
    pub fn aborted(&self) -> Self {
        let mut next = self.clone();
        next.row.moving_to = None;
        next
    }

    /// As [`Self::still`], for a move under way that asks between its parts,
    /// so as to end where its row or its seat changed and not at its let-go:
    /// a record that does not answer ends nothing, the let-go asks again.
    pub fn not_changed(&self) -> Result<(), String> {
        self.still().or_else(|why| match why {
            why if why.contains(seat::CONTROL_SILENT) => Ok(()),
            why => Err(why),
        })
    }

    /// The token writer group `writer_group`'s seat of this store is held at
    /// now: for an act on an item another group than its row's writes.
    pub fn seat_of(&self, writer_group: u32) -> Result<Token, String> {
        let seat = Seat {
            writer_group,
            ..self.seat.clone()
        };
        let held = self.asked(move |client, _| seat::now(client, &seat))?;
        Ok(Token {
            generation: held.generation,
            epoch: held.epoch,
        })
    }

    /// What `read` reads in the record, in time, on the session kept for the
    /// acts made on this reading, or on a new one.
    fn asked<T: Send + 'static>(
        &self,
        read: impl Fn(&mut postgres::Client, &Self) -> Result<T, String> + Send + 'static,
    ) -> Result<T, String> {
        let ask = self.clone();
        in_time(move || {
            let kept = ask.session.lock().ok().and_then(|mut kept| kept.take());
            if let Some(mut client) = kept {
                if let Ok(answer) = read(&mut client, &ask) {
                    if let Ok(mut kept) = ask.session.lock() {
                        *kept = Some(client);
                    }
                    return Ok(answer);
                }
            }
            let mut client = (ask.open)().map_err(|failed| silent(&failed))?;
            let answer = read(&mut client, &ask).map_err(silent_where_cancelled)?;
            if let Ok(mut kept) = ask.session.lock() {
                *kept = Some(client);
            }
            Ok(answer)
        })
    }

    /// Whether the record still says what this act goes by, or why the act
    /// is not made: its row or its actor's seat changed, or the record silent.
    pub fn still(&self) -> Result<(), String> {
        let (row, held) = self.asked(|client, ask| {
            let row = assignment::now(client, &ask.item)?;
            Ok((row, seat::now(client, &ask.seat)?))
        })?;
        let item = &self.item.item;
        if row.as_ref() != Some(&self.row) {
            return Err(format!(
                "the ownership record's row of {item} changed since it was read: nothing done on \
                 what it said"
            ));
        }
        if held.holder.as_deref() != Some(self.actor.holder.as_str())
            || (held.generation, held.epoch) != (self.actor.seat.generation, self.actor.seat.epoch)
        {
            return Err(format!(
                "{} no longer holds the seat it acts on {item} by: nothing done by it",
                self.actor.holder
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A server that takes a connection and never answers is silent in time.
    #[test]
    fn a_record_that_never_answers_is_silent_in_time() {
        let hangs = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "postgres://nobody@{}/record?sslmode=disable",
            hangs.local_addr().unwrap()
        );
        let began = std::time::Instant::now();
        let asked = in_time(move || {
            postgres::Client::connect(&url, postgres::NoTls)
                .map(|_| ())
                .map_err(|failed| failed.to_string())
        });
        assert!(asked.unwrap_err().contains(seat::CONTROL_SILENT));
        assert!(began.elapsed() < Duration::from_secs(1));
    }

    /// Another database that never answers is given up on in time, and named
    /// as what it is, not as the record.
    #[test]
    fn a_database_that_never_answers_is_given_up_on_in_time() {
        let (_held, silent) = std::sync::mpsc::channel::<()>();
        let began = std::time::Instant::now();
        let looked = elsewhere_in_time(move || silent.recv_timeout(Duration::from_secs(3)));
        assert!(began.elapsed() < Duration::from_secs(1));
        let words = looked.unwrap_err();
        assert!(words.contains("other databases"), "{words}");
        assert!(!words.contains(seat::CONTROL_SILENT), "{words}");
    }
}
