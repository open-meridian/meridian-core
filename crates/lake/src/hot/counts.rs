//! The catalogue's counts as the hot layer holds them: each count's one read
//! at a time ([`Count`]), and one read of any of them at a time ([`Turn`]).

use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use meridian_clock::Deadline;

use crate::postgres::Waits;
use crate::store::{Result, StoreError};

use super::noted;

/// How far behind a committed batch one of the listing's counts may be
/// answered from memory while one read, off the asker's path, brings it up
/// to date. A minute: the counts are figures for a page and for a plugin's
/// read of its licences, never a record, and each data plugin asks about
/// once a minute, so no asker is answered figures older than one of its own
/// askings; and it is several times what one read took on the development
/// deployment (seconds), so a read under way is nearly always answered
/// around, not waited for.
pub const COUNTS_BEHIND_AT_MOST: Duration = Duration::from_secs(60);

/// The first pause after a count's read failed before another is begun:
/// what [`pause_after`] doubles.
pub const COUNT_PAUSE_FIRST: Duration = Duration::from_secs(10);

/// After a count's `failed`th failed read in a row, how long before the
/// next ask begins another: `first` doubled each time, at most
/// [`COUNTS_BEHIND_AT_MOST`] -- the shape of the scrub's back-off
/// (`meridian_member::scrub::next_run_after`), at a count's scale. Without
/// it a count that could not be read within the serving session's bound was
/// read again by every ask, back to back, at the record (review finding
/// F10).
pub(crate) fn pause_after(first: Duration, failed: u32) -> Duration {
    first
        .saturating_mul(1u32 << failed.saturating_sub(1).min(16))
        .min(COUNTS_BEHIND_AT_MOST)
}

/// The one read there is at a time of any of the listing's counts: each
/// count's one read ([`Count`]) waits its turn here, so a lake process has
/// at most one counting statement at the record at any time (dev,
/// 2026-11-28: about 750 MB of the database's memory a copy against the
/// database's 3 GiB, and a commit left all three counts behind at once, so
/// three askers each read a different one).
#[derive(Default)]
pub(super) struct Turn {
    taken: Mutex<bool>,
    freed: Condvar,
}

/// The turn, taken: freed where it is dropped, a panic in the store too.
struct Taken<'a>(&'a Turn);

impl Turn {
    /// The turn, waited for: a count's read waits no request's while.
    fn take(&self) -> Taken<'_> {
        let mut taken = self.taken.lock().expect("the counts' turn is poisoned");
        while *taken {
            taken = self
                .freed
                .wait(taken)
                .expect("the counts' turn is poisoned");
        }
        *taken = true;
        Taken(self)
    }
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        *self.0.taken.lock().expect("the counts' turn is poisoned") = false;
        self.0.freed.notify_one();
    }
}

/// One of the listing's counts, as the record last answered it, and the one
/// read of it there is at a time (dev, 2026-11-28: a count's statement names
/// no month, so it opens every month table, about 750 MB of the database's
/// memory a copy; each asker read its own, 2 to 8 at once, since every
/// committed batch let the held answer go and a failed read kept nothing).
///
/// A commit leaves what is held, behind, and reads nothing: with commits
/// every few seconds, a read begun by each would keep a counting statement
/// at the record without end. The next to ask is answered what is held,
/// while that is no further behind than it may be, and its asking begins
/// one read of it on a thread of its own, off the asker's path (dev,
/// 2026-12-09: the asker that read it itself waited 5 s on average, 9 s at
/// most, and some were refused). That read waits its [`Turn`] behind a read
/// of another count, with no request's wait to end it, and runs under the
/// serving session's statement_timeout. Whoever finds nothing to be
/// answered -- nothing held, or what is held further behind than it may be
/// -- begins that read where none is under way, and waits for its answer to
/// the end of its request's wait, then is refused for load with a
/// retry-after, as it is where the read fails. Never a second read. A read
/// that fails keeps what is held, and how far behind it is.
///
/// INTERIM(v32): the read off the asker's path, with [`Count`] and [`Turn`], is deleted by M4 stage 2, whose catalogue keeps the counts bounded by keys and answers them.
pub(super) struct Count<T> {
    what: &'static str,
    pub(super) now: Mutex<Counted<T>>,
    landed: Condvar,
}

pub(super) struct Counted<T> {
    held: Option<T>,
    /// Since when a commit may have changed what is held; none while none
    /// has.
    behind_since: Option<Instant>,
    /// The commits that may have changed it, counted: a read whose count
    /// moved while it read brings an answer already behind.
    changes: u64,
    /// Whether one read of it is under way.
    reading: bool,
    /// The reads ended, and why the last failed, where it did.
    ended: u64,
    failed: Option<String>,
    /// The reads failed in a row, and until when none is begun again after
    /// the last of them ([`pause_after`]).
    failed_in_a_row: u32,
    paused_until: Option<Instant>,
    /// The first pause: [`COUNT_PAUSE_FIRST`], shorter for a test.
    pub(super) first_pause: Duration,
}

impl<T> Counted<T> {
    /// A read ended without an answer: why, and the pause before the next.
    fn failed(&mut self, why: String) {
        self.failed = Some(why);
        self.failed_in_a_row = self.failed_in_a_row.saturating_add(1);
        self.paused_until =
            Some(Instant::now() + pause_after(self.first_pause, self.failed_in_a_row));
    }

    /// Whether a read of it may be begun now: none under way, and no pause
    /// after a failed one.
    fn may_begin(&self) -> bool {
        !self.reading
            && self
                .paused_until
                .is_none_or(|until| Instant::now() >= until)
    }
}

/// The one read of a count under way: ended as failed where it is dropped
/// without an answer (a panic in the store), so no asker waits on for it.
struct Reading<T> {
    of: Arc<Count<T>>,
    changes: u64,
    began: Instant,
    /// Whether another writer group commits to what it counts, which no one
    /// tells this one.
    several: bool,
    ended: bool,
}

impl<T> Reading<T> {
    fn end(&mut self, read: std::result::Result<T, String>) {
        self.ended = true;
        let mut now = self.of.now.lock().expect("a count is poisoned");
        now.reading = false;
        now.ended += 1;
        match read {
            Ok(read) => {
                now.failed = None;
                now.failed_in_a_row = 0;
                now.paused_until = None;
                // Behind already where a batch committed while it was read,
                // or where one may have that this member is not told of.
                let behind = self.several || now.changes != self.changes;
                now.behind_since = behind.then_some(self.began);
                now.held = Some(read);
            }
            Err(why) => now.failed(why),
        }
        self.of.landed.notify_all();
    }
}

impl<T> Drop for Reading<T> {
    fn drop(&mut self) {
        if !self.ended {
            self.end(Err("its read ended without an answer".into()));
        }
    }
}

impl<T: Clone> Count<T> {
    pub(super) fn new(what: &'static str) -> Self {
        Count {
            what,
            now: Mutex::new(Counted {
                held: None,
                behind_since: None,
                changes: 0,
                reading: false,
                ended: 0,
                failed: None,
                failed_in_a_row: 0,
                paused_until: None,
                first_pause: COUNT_PAUSE_FIRST,
            }),
            landed: Condvar::new(),
        }
    }

    /// A commit may have changed it: what is held is behind from now.
    pub(super) fn changed(&self) {
        let mut now = self.now.lock().expect("a count is poisoned");
        now.changes += 1;
        if now.held.is_some() && now.behind_since.is_none() {
            now.behind_since = Some(Instant::now());
        }
    }

    /// Refused for load, to be asked again ([`StoreError::on_the_bus`]).
    fn again(&self, why: &str) -> StoreError {
        StoreError::Overloaded(format!(
            "overloaded: the datasets' listing's {} counts {why}",
            self.what
        ))
    }

    /// The count: what is held, while no further behind than
    /// `behind_at_most`, or the answer of the one read of it from the
    /// record, `read`, begun here where none is under way and run off this
    /// asker's path, in its `turn` among the counts. A wait for that answer
    /// is one of its request's `waits`: what the request did before it is not
    /// counted. `several` writer groups: what is held is behind from the
    /// moment its read began, since no commit of another group's says so
    /// here.
    pub(super) fn asked(
        self: &Arc<Self>,
        turn: &Arc<Turn>,
        several: bool,
        waits: &Waits,
        behind_at_most: Duration,
        read: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        T: Send + 'static,
    {
        let mut now = self.now.lock().expect("a count is poisoned");
        if let Some(held) = &now.held {
            let behind = now.behind_since;
            if behind.is_none_or(|since| since.elapsed() <= behind_at_most) {
                let held = held.clone();
                if behind.is_some() && now.may_begin() {
                    self.read_off_the_askers_path(&mut now, turn, several, read);
                }
                noted::memory("catalogue");
                return Ok(held);
            }
        }
        // Nothing to be answered: the one read's answer, never a second read.
        // Which read's end it waits for is marked before one is begun, so a
        // read that could not begin -- no thread for it -- has ended it
        // already, and it is refused at once, saying why.
        let ended = now.ended;
        if !now.reading {
            if !now.may_begin() {
                // Its last read failed a moment ago: none is begun again
                // until its pause is over (review finding F10).
                return Err(self.again(&format!(
                    "could not be read, and are read again after a pause: {}",
                    now.failed.as_deref().unwrap_or("its last read failed")
                )));
            }
            self.read_off_the_askers_path(&mut now, turn, several, read);
        }
        if now.ended == ended {
            now = waits.for_room(|until| self.once_ended(now, ended, until))?;
        }
        if let Some(why) = &now.failed {
            return Err(self.again(&format!(
                "could not be read by the read this request waited for: {why}"
            )));
        }
        match &now.held {
            Some(held) => {
                noted::record();
                Ok(held.clone())
            }
            None => Err(self.again("could not be read by the read this request waited for")),
        }
    }

    /// The count once a read of it ended after the `ended`th, waited for
    /// until `until`, where the asker's request has an end to its wait.
    fn once_ended<'a>(
        &self,
        mut now: MutexGuard<'a, Counted<T>>,
        ended: u64,
        until: Option<Deadline>,
    ) -> Result<MutexGuard<'a, Counted<T>>> {
        while now.ended == ended {
            now = match until.map(|until| until.left()) {
                None => self.landed.wait(now).expect("a count is poisoned"),
                Some(left) if left.is_zero() => {
                    return Err(
                        self.again("are being read, and this request waited its while for them")
                    )
                }
                Some(left) => {
                    self.landed
                        .wait_timeout(now, left)
                        .expect("a count is poisoned")
                        .0
                }
            };
        }
        Ok(now)
    }

    /// Begin the one read of it, on a thread of its own: it waits its `turn`
    /// with no request's wait to end it, and lands what it read, or why it
    /// failed, for whoever waits.
    fn read_off_the_askers_path(
        self: &Arc<Self>,
        now: &mut Counted<T>,
        turn: &Arc<Turn>,
        several: bool,
        read: impl FnOnce() -> Result<T> + Send + 'static,
    ) where
        T: Send + 'static,
    {
        now.reading = true;
        let (count, turn) = (self.clone(), turn.clone());
        let begun = begin_thread(
            std::thread::Builder::new().name(format!("lake-count-{}", self.what)),
            move || {
                let mut reading = Reading {
                    of: count.clone(),
                    changes: 0,
                    began: Instant::now(),
                    several,
                    ended: false,
                };
                let _turn = turn.take();
                // What it reads holds every batch committed before its turn
                // came.
                reading.changes = count.now.lock().expect("a count is poisoned").changes;
                reading.began = Instant::now();
                reading.end(read().map_err(|failed| failed.to_string()));
            },
        );
        if let Err(failed) = begun {
            now.reading = false;
            now.ended += 1;
            now.failed(format!("no thread to read it on: {failed}"));
            self.landed.notify_all();
        }
    }
}

/// A count's read begun on a thread of its own, or why none could be made.
fn begin_thread(
    builder: std::thread::Builder,
    read: impl FnOnce() + Send + 'static,
) -> std::io::Result<()> {
    #[cfg(test)]
    if NO_THREAD_FOR_A_COUNT.get() {
        return Err(std::io::Error::other("none made, for a test"));
    }
    builder.spawn(read).map(drop)
}

#[cfg(test)]
thread_local! {
    /// For a test: no thread can be made for a count's read begun by this
    /// thread's asking, as in a process at its limit of threads.
    pub(crate) static NO_THREAD_FOR_A_COUNT: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}
