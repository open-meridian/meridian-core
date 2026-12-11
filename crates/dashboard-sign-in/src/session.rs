//! Who is signed in: kept in the dashboard's own table, so a restart or an
//! upgrade leaves every browser signed in (ruling 811), and held in this
//! process's memory between reads of it.
//!
//! A session is a server-side record keyed by an opaque token in an HTTP-only
//! cookie. It holds who the person is and the directory groups they presented
//! when they signed in, and nothing about what they may do: access is
//! evaluated from the records on every request, so a change to a permission
//! reaches a live session within the records' refresh, and a session cannot
//! carry a stale grant.
//!
//! Kept as the terminal sessions before delegations were (dashboard migration
//! 2): by the SHA-256 of its token, never the token, so a dump of the table
//! signs nobody in; the form token is derived from the session's token, so
//! it is kept nowhere either. Without a database (tests, a dashboard given
//! none) it is memory alone, and a restart signs every browser out.
//!
//! What is held in memory is read again from the table at most
//! [`RECHECK_NS`] after it was last read, so a session ended on another
//! replica -- a sign-out, a password reset -- ends here within that; and
//! its last use is written at most once a [`RECHECK_NS`], so a page is not
//! a write. Two bounds, stated in the contract (decisions/015) and not in
//! configuration: 30 minutes idle and 12 hours absolute. A person removed
//! from a directory group keeps access until one of them ends the session.
//!
//! **Idle is the person's, not the dashboard's** (ruling 854). The time the
//! dashboard was away -- a restart, an upgrade, the machine under it
//! stopped -- is nobody's idleness: a starting dashboard reads the latest
//! use the table holds, and every kept session's idle clock moves on by the
//! gap between that and when it started serving, until the session is next
//! used. The 12-hour bound counts from the sign-in, whatever happened.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use rand::RngCore;

use axum::http::header::COOKIE;
use axum::http::{HeaderMap, HeaderValue};

use crate::clock::{HOUR_NS, MINUTE_NS};
use crate::sign_in::SignIn;
use crate::terminal::Unavailable;

mod answers;
mod bounds;
mod record;

pub use answers::*;
pub use bounds::{Counted, SessionBounds, UNTIL_SIGN_OUT_NS, UNTIL_SIGN_OUT_VAR};
pub use record::{Ended, Ending, Record};

/// Decisions/015. Changing either amends that decision. The dashboard reads
/// them through its [`SessionBounds`], which holds them by default.
pub const IDLE_NS: i64 = 30 * MINUTE_NS;
pub const ABSOLUTE_NS: i64 = 12 * HOUR_NS;

/// How long after the last fresh sign-in a session may still be extended
/// (decisions/015, amended 2026-12-09): decisions/029's bound on how old a
/// fresh sign-in's groups may be, not a new number.
pub const EXTENSION_CAP_NS: i64 = 7 * 24 * HOUR_NS;

/// When the warning starts before each end (decisions/015, amended
/// 2026-12-09); v33's session-length setting may change both.
pub const ABSOLUTE_WARNING_NS: i64 = 10 * MINUTE_NS;
pub const IDLE_WARNING_NS: i64 = 2 * MINUTE_NS;

/// How often a visible page says so, as the touch route's answer tells it
/// (at most 5 minutes, decisions/015 as amended 2026-12-09).
pub const TOUCH_AGAIN_NS: i64 = 5 * MINUTE_NS;

/// How long a session's records are kept: the call record's 90 days.
pub const RECORDS_KEPT_NS: i64 = 90 * 24 * HOUR_NS;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    /// Deployment-local: the directory's issuer and subject.
    pub subject: String,
    pub display_name: String,
    /// As presented at this sign-in, or as the directory answered at the
    /// last extension. A new sign-in or an extension replaces them.
    pub directory_groups: Vec<String>,
    /// The last fresh sign-in: an extension never moves it.
    pub started_at_ns: i64,
    pub last_seen_at_ns: i64,
    /// When "Stay signed in" last extended it; 0 if never. Its 12 hours
    /// count from here once it is set, never past [`EXTENSION_CAP_NS`]
    /// from the fresh sign-in.
    pub extended_at_ns: i64,
    /// Every form this session posts carries it, so a page on another site
    /// cannot post as this person.
    pub form_token: String,
    /// The bounds its row is counted by, and since when.
    pub counted: Counted,
    /// When its fresh sign-in began, at a provider; 0 where it was not
    /// through one. See [`Session::sign_in_began_ns`].
    pub sign_in_began_at_ns: i64,
}

impl Session {
    /// The moment its fresh sign-in began: a provider's answer to "Stay
    /// signed in" is accepted from no earlier than this, less the skew, as
    /// the sign-in's own was. The session's start where none is kept.
    pub fn sign_in_began_ns(&self) -> i64 {
        match self.sign_in_began_at_ns {
            0 => self.started_at_ns,
            began => began,
        }
    }
}

/// How long a session held in memory is served before the table is read
/// again; and how often its last use is written.
pub const RECHECK_NS: i64 = 30 * crate::clock::SECOND_NS;

/// Where sessions are kept. Blocking: [`Sessions`] calls it off the async
/// runtime's workers.
pub trait SessionStore: Send + Sync {
    /// Keep a new session by its token's hash.
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String>;
    /// The session kept by this hash, its form token left empty.
    fn kept(&self, hash: &str) -> Result<Option<Session>, String>;
    /// Its last use, never moved back.
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String>;
    /// Remove it, and record how it ended where the row went.
    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String>;
    /// End every session of a person, each recorded; how many.
    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String>;
    /// Remove it only if its row is past a bound as it stands in the table,
    /// so a row another replica has just used or extended stays; recorded
    /// as the bound that passed. Whether it went.
    fn end_lapsed(&self, hash: &str, now_ns: i64, resumed: Resumed) -> Result<bool, String> {
        match self.kept(hash)? {
            Some(session) if !resumed.within_bounds(&session, now_ns) => {
                self.end(hash, &Ending::lapsed(&session, resumed, now_ns))?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }
    /// Extend it at `at_ns`, with the groups the directory answered: its
    /// 12 hours start again from there, and it is used then; and keep
    /// `record` of it, in the same write, so neither is kept without the
    /// other. Whether it was there to extend: nothing is written when not.
    fn extend(
        &self,
        _hash: &str,
        _at_ns: i64,
        _groups: &[String],
        _record: &Record,
    ) -> Result<bool, String> {
        Err("this store keeps no extensions".into())
    }
    /// Keep a record that is not an end's and changes nothing: an
    /// extension refused.
    fn record(&self, _record: &Record) -> Result<(), String> {
        Err("this store keeps no records".into())
    }
    /// Remove every session past either bound, its idle counted as
    /// `resumed` says, each recorded as the bound that passed; and the
    /// records older than [`RECORDS_KEPT_NS`].
    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String>;
    /// The latest use any kept session's row holds, if any is kept.
    fn latest_use(&self) -> Result<Option<i64>, String>;
}

/// When this process started serving, and how long the dashboard was away
/// before it: the gap between the latest use the table held and the start
/// (ruling 854). A kept session last used before the start has its idle
/// clock moved on by the gap; one used since, not at all. And the bounds
/// this process counts every session by, built once at its start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Resumed {
    pub started_at_ns: i64,
    pub gap_ns: i64,
    pub bounds: SessionBounds,
}

impl Resumed {
    /// A kept last use, as idle is counted from it.
    pub fn last_use(self, kept_ns: i64) -> i64 {
        if kept_ns < self.started_at_ns {
            kept_ns + self.gap_ns
        } else {
            kept_ns
        }
    }

    fn within_bounds(self, session: &Session, now_ns: i64) -> bool {
        now_ns - self.last_use(session.last_seen_at_ns) <= self.bounds.idle_ns
            && now_ns <= self.bounds.absolute_end(session)
    }
}

/// A session held in memory: when the table was last read for it, and the
/// last use written there.
struct Held {
    session: Session,
    checked_at_ns: i64,
    written_seen_ns: i64,
}

/// Held in memory by the token's hash, as the table keeps them: a plugin
/// page's session names the browser session it came from by that alone
/// (ruling 855), so no token is kept anywhere.
#[derive(Default)]
pub struct Sessions {
    live: Mutex<HashMap<String, Held>>,
    store: Option<Arc<dyn SessionStore>>,
    resumed: Resumed,
}

/// Unguessable, and says nothing about whose it is.
pub fn token() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

/// A session's form token: derived from its token, so it is kept nowhere,
/// and says nothing about the token it is derived from. Derived the same
/// whether or not the session is still there: a sign-out checks it before
/// clearing a cookie whose session has ended.
pub fn form_token(key: &str) -> String {
    crate::terminal::hashed(&format!("form\u{1f}{key}"))
}

/// Run a store's blocking call: off the async runtime's workers where this
/// is one of them, so a page waiting on the table stalls no other task.
pub fn blocking<T>(call: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(call)
        }
        _ => call(),
    }
}

impl Sessions {
    /// Sessions kept in `store`, held in memory between reads of it, by a
    /// process starting to serve at `now_ns`: the dashboard's time away
    /// before it is read from the table's latest use (ruling 854).
    pub fn keeping(store: Arc<dyn SessionStore>, now_ns: i64) -> Result<Self, Unavailable> {
        Self::keeping_by(store, now_ns, SessionBounds::DEFAULT)
    }

    /// [`Sessions::keeping`], every session counted by `bounds`.
    ///
    /// A latest use that cannot be read is Unavailable, never a time away of
    /// none: counted as none, every session not used since the dashboard
    /// stopped would be ended at once as idle. The caller waits and asks
    /// again before it serves (decisions-log 2026-12-11, "Time away held in
    /// the table").
    pub fn keeping_by(
        store: Arc<dyn SessionStore>,
        now_ns: i64,
        bounds: SessionBounds,
    ) -> Result<Self, Unavailable> {
        let latest = blocking(|| store.latest_use()).map_err(Unavailable)?;
        let gap_ns = latest.map_or(0, |latest| (now_ns - latest).max(0));
        if gap_ns > bounds.idle_ns {
            tracing::info!(
                away_s = gap_ns / crate::clock::SECOND_NS,
                "the dashboard was away longer than a session may idle; kept sessions resume"
            );
        }
        Ok(Self {
            live: Mutex::default(),
            store: Some(store),
            resumed: Resumed {
                started_at_ns: now_ns,
                gap_ns,
                bounds,
            },
        })
    }

    /// The same sessions, counted by `bounds`: for sessions held in memory
    /// alone, which [`Sessions::keeping_by`] does not make.
    pub fn bounded_by(mut self, bounds: SessionBounds) -> Self {
        self.resumed.bounds = bounds;
        self
    }

    /// The bounds every session here is counted by, built at start.
    pub fn bounds(&self) -> SessionBounds {
        self.resumed.bounds
    }

    fn within_bounds(&self, session: &Session, now_ns: i64) -> bool {
        self.resumed.bounds.within(session, now_ns)
    }

    fn past_cap(&self, session: &Session, now_ns: i64) -> bool {
        self.resumed.bounds.past_cap(session, now_ns)
    }

    /// Start a session for somebody the directory has just vouched for, and
    /// return its token. Kept before it is returned: a session the table
    /// does not hold would end at the next restart without a word.
    pub fn start(
        &self,
        subject: &str,
        display_name: &str,
        directory_groups: Vec<String>,
        now_ns: i64,
    ) -> String {
        self.start_begun_at(subject, display_name, directory_groups, now_ns, 0)
    }

    /// [`Sessions::start`] for a sign-in through a provider, begun at
    /// `began_at_ns` ([`Session::sign_in_began_ns`]).
    pub fn start_begun_at(
        &self,
        subject: &str,
        display_name: &str,
        directory_groups: Vec<String>,
        now_ns: i64,
        began_at_ns: i64,
    ) -> String {
        let key = token();
        let hash = crate::terminal::hashed(&key);
        let session = Session {
            subject: subject.to_string(),
            display_name: display_name.to_string(),
            directory_groups,
            started_at_ns: now_ns,
            last_seen_at_ns: now_ns,
            extended_at_ns: 0,
            form_token: String::new(),
            counted: Counted::by(&self.resumed.bounds, now_ns),
            sign_in_began_at_ns: began_at_ns,
        };
        if let Some(store) = &self.store {
            if let Err(failed) = blocking(|| store.keep(&hash, &session)) {
                tracing::warn!("a session was not kept, so a restart will sign it out: {failed}");
            }
        }
        self.live.lock().expect("session lock poisoned").insert(
            hash,
            Held {
                session,
                checked_at_ns: now_ns,
                written_seen_ns: now_ns,
            },
        );
        key
    }

    /// The session behind a token, touched, or nothing when there is none or
    /// it has passed either bound -- in which case it is gone.
    pub fn find(&self, key: &str, now_ns: i64) -> Option<Session> {
        self.find_hashed(&crate::terminal::hashed(key), now_ns)
            .ok()
            .flatten()
            .map(|mut session| {
                session.form_token = form_token(key);
                session
            })
    }

    /// [`Sessions::find`] by the token's hash, as a plugin page's session
    /// names the one it came from: its form token left empty, since only
    /// the token derives it. Found, absent -- none, or past either bound --
    /// or, where the table cannot be read and nothing of it is held here,
    /// unavailable: which ends nobody's session (batch n).
    pub fn find_hashed(
        &self,
        hash: &str,
        now_ns: i64,
    ) -> Result<Option<Session>, crate::terminal::Unavailable> {
        let resumed = self.resumed;
        let Some(store) = &self.store else {
            let mut live = self.live.lock().expect("session lock poisoned");
            let Some(held) = live.get_mut(hash) else {
                return Ok(None);
            };
            if !self.within_bounds(&held.session, now_ns) {
                live.remove(hash);
                return Ok(None);
            }
            held.session.last_seen_at_ns = now_ns;
            return Ok(Some(held.session.clone()));
        };
        // Held and read recently, and within both bounds as held: answered
        // from memory. Held past a bound, it is read again before anything
        // ends it: another replica may have used or extended it since this
        // one read it, and ending it from the copy would lose that (the two
        // replicas' race, decisions/015 as amended 2026-12-09).
        let due = {
            let mut live = self.live.lock().expect("session lock poisoned");
            match live.get_mut(hash) {
                Some(held)
                    if now_ns - held.checked_at_ns < RECHECK_NS
                        && self.within_bounds(&held.session, now_ns) =>
                {
                    held.session.last_seen_at_ns = now_ns;
                    return Ok(Some(held.session.clone()));
                }
                Some(held) => Some(held.session.last_seen_at_ns),
                None => None,
            }
        };
        // Read again: ended elsewhere, or held here since before a restart.
        let kept = match blocking(|| store.kept(hash)) {
            Ok(kept) => kept,
            Err(failed) => {
                // The table briefly away signs nobody out: what is held
                // within both bounds is served until it answers again. A
                // copy past a bound may have been used or extended on
                // another replica since: unavailable, not ended, unless it
                // is past the cap, which nothing moves.
                tracing::warn!("the sessions' table could not be read: {failed}");
                let mut live = self.live.lock().expect("session lock poisoned");
                let Some(held) = live.get_mut(hash) else {
                    return Err(crate::terminal::Unavailable(failed));
                };
                if self.within_bounds(&held.session, now_ns) {
                    held.session.last_seen_at_ns = now_ns;
                    return Ok(Some(held.session.clone()));
                }
                if self.past_cap(&held.session, now_ns) {
                    live.remove(hash);
                    return Ok(None);
                }
                return Err(crate::terminal::Unavailable(failed));
            }
        };
        let Some(mut session) = kept else {
            self.live
                .lock()
                .expect("session lock poisoned")
                .remove(hash);
            return Ok(None);
        };
        // Its last use as idle counts it: moved on by the dashboard's time
        // away when it was last used before this process (ruling 854).
        session.last_seen_at_ns = resumed
            .last_use(session.last_seen_at_ns)
            .max(due.unwrap_or(0));
        if !self.within_bounds(&session, now_ns) {
            self.live
                .lock()
                .expect("session lock poisoned")
                .remove(hash);
            // Removed only if the row is still past a bound as the table
            // holds it, in the one statement that records how it ended.
            if let Err(failed) = blocking(|| store.end_lapsed(hash, now_ns, resumed)) {
                tracing::warn!("a lapsed session was not removed from the table: {failed}");
            }
            return Ok(None);
        }
        session.last_seen_at_ns = now_ns;
        if let Err(failed) = blocking(|| store.touch(hash, now_ns)) {
            tracing::warn!("a session's last use was not written: {failed}");
        }
        self.live.lock().expect("session lock poisoned").insert(
            hash.to_string(),
            Held {
                session: session.clone(),
                checked_at_ns: now_ns,
                written_seen_ns: now_ns,
            },
        );
        Ok(Some(session))
    }

    /// The session behind a token as it stands, without touching it and
    /// without ending it: for a read that must not count as the person's
    /// use (the session's own marker and when it ends). Its last use is
    /// the latest this process holds or the table keeps, counted as idle
    /// counts it (ruling 854); its form token left empty. Nothing when there
    /// is none or it has passed either bound -- left for the next touch or
    /// sweep to remove.
    ///
    /// The table is read every time, never answered from a held copy alone:
    /// another replica may have used the session since this one read it, which
    /// moves its idle end, or extended or ended it. With the table away, a held
    /// copy within both bounds stands, as for a find, and one past the 7-day
    /// cap has ended, as no extension moves it; otherwise it is Unavailable,
    /// never "no session" -- that is the signal to sign in again, and a table
    /// briefly away is no reason to (terminal's rule). A held copy past either
    /// bound short of the cap is Unavailable too: another replica may have used
    /// or extended it since.
    pub fn peek(&self, key: &str, now_ns: i64) -> Result<Option<Session>, Unavailable> {
        Ok(self
            .peek_hashed(&crate::terminal::hashed(key), now_ns)?
            .map(|mut session| {
                session.form_token = form_token(key);
                session
            }))
    }

    /// [`Sessions::peek`] by the token's hash, as a plugin page's session
    /// names the one it came from.
    pub fn peek_hashed(&self, hash: &str, now_ns: i64) -> Result<Option<Session>, Unavailable> {
        let held = self
            .live
            .lock()
            .expect("session lock poisoned")
            .get(hash)
            .map(|held| held.session.clone());
        let Some(store) = &self.store else {
            return Ok(held.filter(|session| self.within_bounds(session, now_ns)));
        };
        let session = match blocking(|| store.kept(hash)) {
            Ok(Some(mut kept)) => {
                kept.last_seen_at_ns = self
                    .resumed
                    .last_use(kept.last_seen_at_ns)
                    .max(held.map_or(0, |session| session.last_seen_at_ns));
                kept
            }
            Ok(None) => return Ok(None),
            Err(failed) => {
                return match held {
                    Some(session) if self.within_bounds(&session, now_ns) => Ok(Some(session)),
                    Some(session) if self.past_cap(&session, now_ns) => Ok(None),
                    _ => Err(Unavailable(failed)),
                };
            }
        };
        Ok(self.within_bounds(&session, now_ns).then_some(session))
    }

    /// Whether a session is live, without touching it: for a sweep, which
    /// would otherwise keep alive everything it looked at. A copy held
    /// within both bounds is answered from memory, as the sweep it serves
    /// runs often; one past a bound, or none held, is read in the table
    /// first, since another replica may have used or extended it (the two
    /// replicas' race). With the table away, unavailable, as for a peek.
    pub fn is_live(&self, key: &str, now_ns: i64) -> Result<bool, Unavailable> {
        self.is_live_hashed(&crate::terminal::hashed(key), now_ns)
    }

    /// [`Sessions::is_live`] by the token's hash.
    pub fn is_live_hashed(&self, hash: &str, now_ns: i64) -> Result<bool, Unavailable> {
        let held = self
            .live
            .lock()
            .expect("session lock poisoned")
            .get(hash)
            .map(|held| held.session.clone());
        if held
            .as_ref()
            .is_some_and(|session| self.within_bounds(session, now_ns))
        {
            return Ok(true);
        }
        let Some(store) = &self.store else {
            return Ok(false);
        };
        match blocking(|| store.kept(hash)) {
            Ok(Some(mut kept)) => {
                kept.last_seen_at_ns = self
                    .resumed
                    .last_use(kept.last_seen_at_ns)
                    .max(held.map_or(0, |session| session.last_seen_at_ns));
                Ok(self.within_bounds(&kept, now_ns))
            }
            Ok(None) => Ok(false),
            Err(failed) => match held {
                Some(session) if self.past_cap(&session, now_ns) => Ok(false),
                _ => Err(Unavailable(failed)),
            },
        }
    }

    /// End the session behind a token, as `ending` says: removed here and
    /// from the table, with its record.
    ///
    /// A table that cannot remove it is Unavailable, and the end is not
    /// made, here or anywhere: its row and its record are left as they
    /// were, and so is the copy this replica holds, which stands while the
    /// table is away as any held copy does (access spec, "a table briefly
    /// away is no reason to sign in again"; decisions-log 2026-12-11, S25).
    pub fn end(&self, key: &str, ending: Ending) -> Result<(), Unavailable> {
        let hash = crate::terminal::hashed(key);
        if let Some(store) = &self.store {
            blocking(|| store.end(&hash, &ending)).map_err(Unavailable)?;
        }
        self.live
            .lock()
            .expect("session lock poisoned")
            .remove(&hash);
        Ok(())
    }

    /// The session behind a token, touched and its use written to the table
    /// at once: the visible page's request and the idle warning's press,
    /// which another replica must see when it next reads (decisions/015,
    /// amended 2026-12-09).
    pub fn touch_through(&self, key: &str, now_ns: i64) -> Result<Option<Session>, Unavailable> {
        Ok(self
            .touch_through_hashed(&crate::terminal::hashed(key), now_ns)?
            .map(|mut session| {
                session.form_token = form_token(key);
                session
            }))
    }

    /// [`Sessions::touch_through`] by the token's hash, as a plugin's host
    /// holds it: no form token, which only the token makes.
    pub fn touch_through_hashed(
        &self,
        hash: &str,
        now_ns: i64,
    ) -> Result<Option<Session>, Unavailable> {
        let hash = hash.to_string();
        let found = self.find_hashed(&hash, now_ns)?;
        if let (Some(_), Some(store)) = (&found, &self.store) {
            if let Err(failed) = blocking(|| store.touch(&hash, now_ns)) {
                tracing::warn!("a session's last use was not written: {failed}");
            } else if let Some(held) = self
                .live
                .lock()
                .expect("session lock poisoned")
                .get_mut(&hash)
            {
                held.written_seen_ns = held.written_seen_ns.max(now_ns);
            }
        }
        Ok(found)
    }

    /// Extend the session behind a token at `now_ns`, with the groups the
    /// directory answered, and keep `record` of it in the same write:
    /// written through at once, so no other replica's copy ends it. Whether
    /// it was there to extend. Without a table, nothing is recorded.
    pub fn extend(
        &self,
        key: &str,
        groups: Vec<String>,
        now_ns: i64,
        record: &Record,
    ) -> Result<bool, Unavailable> {
        let hash = crate::terminal::hashed(key);
        if let Some(store) = &self.store {
            match blocking(|| store.extend(&hash, now_ns, &groups, record)) {
                Ok(true) => {}
                Ok(false) => {
                    self.live
                        .lock()
                        .expect("session lock poisoned")
                        .remove(&hash);
                    return Ok(false);
                }
                Err(failed) => return Err(Unavailable(failed)),
            }
        }
        let mut live = self.live.lock().expect("session lock poisoned");
        match live.get_mut(&hash) {
            Some(held) => {
                held.session.extended_at_ns = now_ns;
                held.session.last_seen_at_ns = now_ns;
                held.session.directory_groups = groups;
                held.checked_at_ns = now_ns;
                held.written_seen_ns = now_ns;
                Ok(true)
            }
            // Kept and not held here: read again at its next use.
            None => Ok(self.store.is_some()),
        }
    }

    /// Keep a record of a session that is not an end's and changes nothing:
    /// an extension refused. Without a table, nothing is recorded.
    pub fn record(&self, record: &Record) {
        if let Some(store) = &self.store {
            if let Err(failed) = blocking(|| store.record(record)) {
                tracing::warn!("a session's record was not kept: {failed}");
            }
        }
    }

    /// End every browser session a person holds, and say how many: a
    /// password reset (W6.16) ends what the old password opened. A table
    /// that cannot be written is said, not warned of: the sessions it keeps
    /// are still served by every replica, so the caller must not report them
    /// ended.
    pub fn end_person(&self, subject: &str, ending: Ending) -> Result<usize, Unavailable> {
        let mut live = self.live.lock().expect("session lock poisoned");
        let before = live.len();
        live.retain(|_, held| held.session.subject != subject);
        let here = before - live.len();
        drop(live);
        match &self.store {
            Some(store) => match blocking(|| store.end_person(subject, &ending)) {
                Ok(kept) => Ok(kept.max(here)),
                Err(failed) => {
                    tracing::warn!("a person's sessions were not removed from the table: {failed}");
                    Err(Unavailable(failed))
                }
            },
            None => Ok(here),
        }
    }

    /// Forget every expired session, so memory tracks the people signed in
    /// rather than everyone who ever was; and write each held session's last
    /// use that has not been written, so a restart finds it as recent.
    pub fn sweep(&self, now_ns: i64) {
        let mut touched = Vec::new();
        {
            let mut live = self.live.lock().expect("session lock poisoned");
            live.retain(|_, held| self.within_bounds(&held.session, now_ns));
            for (hash, held) in live.iter_mut() {
                if held.session.last_seen_at_ns > held.written_seen_ns {
                    held.written_seen_ns = held.session.last_seen_at_ns;
                    touched.push((hash.clone(), held.session.last_seen_at_ns));
                }
            }
        }
        if let Some(store) = &self.store {
            let resumed = self.resumed;
            blocking(|| {
                for (hash, at) in &touched {
                    if let Err(failed) = store.touch(hash, *at) {
                        tracing::warn!("a session's last use was not written: {failed}");
                    }
                }
                if let Err(failed) = store.sweep(now_ns, resumed) {
                    tracing::warn!("the sessions' table was not swept: {failed}");
                }
            });
        }
    }
}

/// The sessions in memory alone, as a store: for tests of what reads the
/// table, and a second dashboard over the same memory.
#[derive(Default)]
pub struct InMemory {
    kept: Mutex<HashMap<String, Session>>,
    records: Mutex<Vec<Record>>,
}

impl InMemory {
    /// Every record kept, in the order written.
    pub fn records(&self) -> Vec<Record> {
        self.records.lock().expect("lock").clone()
    }

    fn ended(&self, hash: &str, session: &Session, ending: &Ending, now_ns: i64) {
        self.records
            .lock()
            .expect("lock")
            .push(Record::ended(hash, session, ending, now_ns));
    }
}

impl SessionStore for InMemory {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        let mut session = session.clone();
        session.form_token = String::new();
        self.kept
            .lock()
            .expect("lock")
            .insert(hash.to_string(), session);
        Ok(())
    }
    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        Ok(self.kept.lock().expect("lock").get(hash).cloned())
    }
    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        if let Some(session) = self.kept.lock().expect("lock").get_mut(hash) {
            session.last_seen_at_ns = session.last_seen_at_ns.max(last_seen_at_ns);
        }
        Ok(())
    }
    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String> {
        let gone = self.kept.lock().expect("lock").remove(hash);
        if let Some(session) = gone {
            self.ended(hash, &session, ending, ending.at_ns);
        }
        Ok(())
    }
    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String> {
        let mut kept = self.kept.lock().expect("lock");
        let gone: Vec<(String, Session)> = kept
            .iter()
            .filter(|(_, s)| s.subject == subject)
            .map(|(hash, s)| (hash.clone(), s.clone()))
            .collect();
        kept.retain(|_, s| s.subject != subject);
        drop(kept);
        for (hash, session) in &gone {
            self.ended(hash, session, ending, ending.at_ns);
        }
        Ok(gone.len())
    }
    fn end_lapsed(&self, hash: &str, now_ns: i64, resumed: Resumed) -> Result<bool, String> {
        let mut kept = self.kept.lock().expect("lock");
        let lapsed = kept
            .get(hash)
            .is_some_and(|session| !resumed.within_bounds(session, now_ns));
        let gone = if lapsed { kept.remove(hash) } else { None };
        drop(kept);
        Ok(match gone {
            Some(session) => {
                self.ended(
                    hash,
                    &session,
                    &Ending::lapsed(&session, resumed, now_ns),
                    now_ns,
                );
                true
            }
            None => false,
        })
    }
    fn extend(
        &self,
        hash: &str,
        at_ns: i64,
        groups: &[String],
        record: &Record,
    ) -> Result<bool, String> {
        let mut kept = self.kept.lock().expect("lock");
        let Some(session) = kept.get_mut(hash) else {
            return Ok(false);
        };
        session.extended_at_ns = at_ns;
        session.last_seen_at_ns = session.last_seen_at_ns.max(at_ns);
        session.directory_groups = groups.to_vec();
        self.records.lock().expect("lock").push(record.clone());
        Ok(true)
    }
    fn record(&self, record: &Record) -> Result<(), String> {
        self.records.lock().expect("lock").push(record.clone());
        Ok(())
    }
    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String> {
        let mut kept = self.kept.lock().expect("lock");
        let gone: Vec<(String, Session)> = kept
            .iter()
            .filter(|(_, s)| !resumed.within_bounds(s, now_ns))
            .map(|(hash, s)| (hash.clone(), s.clone()))
            .collect();
        kept.retain(|_, s| resumed.within_bounds(s, now_ns));
        // What is left is counted by this process's bounds from now on.
        for session in kept.values_mut() {
            if !session.counted.is(&resumed.bounds) {
                session.counted = Counted::by(&resumed.bounds, now_ns);
            }
        }
        drop(kept);
        for (hash, session) in &gone {
            self.ended(
                hash,
                session,
                &Ending::lapsed(session, resumed, now_ns),
                now_ns,
            );
        }
        self.records
            .lock()
            .expect("lock")
            .retain(|record| record.recorded_at_ns + RECORDS_KEPT_NS >= now_ns);
        Ok(())
    }
    fn latest_use(&self) -> Result<Option<i64>, String> {
        Ok(self
            .kept
            .lock()
            .expect("lock")
            .values()
            .map(|s| s.last_seen_at_ns)
            .max())
    }
}

/// The sessions in the dashboard's own table (migration 12).
pub struct InPostgres {
    database: crate::database::Database,
}

impl InPostgres {
    /// On a database already verified at start.
    pub fn on(database: crate::database::Database) -> Self {
        Self { database }
    }
}

/// A row's absolute end and its idle clock's last use, in SQL, as
/// [`SessionBounds::absolute_end`] and [`Resumed::last_use`] count them:
/// `$2` the absolute bound, `$3` the cap, `$4` the process's start and `$5`
/// its time away.
const ABSOLUTE_END_SQL: &str = "(CASE WHEN extended_at_ns > 0 \
     THEN least(extended_at_ns + $2::bigint, signed_in_at_ns + $3::bigint) \
     ELSE signed_in_at_ns + $2::bigint END)";
const LAST_USE_SQL: &str = "(CASE WHEN last_seen_at_ns < $4::bigint \
     THEN last_seen_at_ns + $5::bigint ELSE last_seen_at_ns END)";

/// The columns a record is written with, in this order.
const RECORD_COLUMNS: &str = "session_hash, subject, started_at_ns, last_seen_at_ns, at_ns, \
     recorded_at_ns, kind, reason, outcome, by_subject";

impl InPostgres {
    /// Remove the rows `which` picks (`$1` now, `$6` the idle bound, and the
    /// parameters [`ABSOLUTE_END_SQL`] names) past a bound, each recorded as
    /// the bound that passed first, in one statement: a row is recorded
    /// exactly when it went, whichever replica removed it. Dated at its
    /// bound where the row was counted by these bounds by then
    /// ([`Counted::in_force`]); otherwise, as when sessions until sign-out
    /// are turned off, when found, never back-dated.
    fn end_lapsed_where(
        &self,
        which: &str,
        extra: Option<&str>,
        now_ns: i64,
        resumed: Resumed,
    ) -> Result<u64, String> {
        let sql = format!(
            "WITH gone AS (
                 DELETE FROM dashboard_browser_session
                  WHERE {which}
                    AND ($1::bigint - {LAST_USE_SQL} > $6::bigint OR $1::bigint > {ABSOLUTE_END_SQL})
              RETURNING session_hash, subject, signed_in_at_ns, last_seen_at_ns,
                        {LAST_USE_SQL} + $6::bigint AS idle_end, {ABSOLUTE_END_SQL} AS absolute_end,
                        counted_idle_ns = $6::bigint AND counted_absolute_ns = $2::bigint
                            AND counted_cap_ns = $3::bigint AS counted_by_these,
                        counted_since_ns)
             INSERT INTO dashboard_session_record ({RECORD_COLUMNS})
             SELECT session_hash, subject, signed_in_at_ns, last_seen_at_ns,
                    CASE WHEN counted_by_these AND least(idle_end, absolute_end) >= counted_since_ns
                         THEN least(idle_end, absolute_end, $1::bigint) ELSE $1::bigint END,
                    $1::bigint, 'ended',
                    CASE WHEN absolute_end <= idle_end THEN 'absolute' ELSE 'idle' END, '', ''
               FROM gone"
        );
        let mut conn = self.database.conn()?;
        let params: [&(dyn postgres::types::ToSql + Sync); 6] = [
            &now_ns,
            &resumed.bounds.absolute_ns,
            &resumed.bounds.cap_ns,
            &resumed.started_at_ns,
            &resumed.gap_ns,
            &resumed.bounds.idle_ns,
        ];
        let ended = match extra {
            Some(hash) => {
                let mut with: Vec<&(dyn postgres::types::ToSql + Sync)> = params.to_vec();
                with.push(&hash);
                conn.execute(sql.as_str(), &with)
            }
            None => conn.execute(sql.as_str(), &params),
        };
        ended.map_err(crate::database::said)
    }
}

impl SessionStore for InPostgres {
    fn keep(&self, hash: &str, session: &Session) -> Result<(), String> {
        self.database
            .conn()?
            .execute(
                "INSERT INTO dashboard_browser_session
                     (session_hash, subject, display_name, directory_groups,
                      signed_in_at_ns, last_seen_at_ns, extended_at_ns,
                      counted_idle_ns, counted_absolute_ns, counted_cap_ns, counted_since_ns,
                      sign_in_began_at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                 ON CONFLICT (session_hash) DO NOTHING",
                &[
                    &hash,
                    &session.subject,
                    &session.display_name,
                    &session.directory_groups,
                    &session.started_at_ns,
                    &session.last_seen_at_ns,
                    &session.extended_at_ns,
                    &session.counted.idle_ns,
                    &session.counted.absolute_ns,
                    &session.counted.cap_ns,
                    &session.counted.since_ns,
                    &session.sign_in_began_at_ns,
                ],
            )
            .map_err(crate::database::said)?;
        Ok(())
    }

    fn kept(&self, hash: &str) -> Result<Option<Session>, String> {
        let row = self
            .database
            .conn()?
            .query_opt(
                "SELECT subject, display_name, directory_groups, signed_in_at_ns, last_seen_at_ns,
                        extended_at_ns, counted_idle_ns, counted_absolute_ns, counted_cap_ns,
                        counted_since_ns, sign_in_began_at_ns
                   FROM dashboard_browser_session WHERE session_hash = $1",
                &[&hash],
            )
            .map_err(crate::database::said)?;
        Ok(row.map(|row| Session {
            subject: row.get(0),
            display_name: row.get(1),
            directory_groups: row.get(2),
            started_at_ns: row.get(3),
            last_seen_at_ns: row.get(4),
            extended_at_ns: row.get(5),
            form_token: String::new(),
            counted: Counted {
                idle_ns: row.get(6),
                absolute_ns: row.get(7),
                cap_ns: row.get(8),
                since_ns: row.get(9),
            },
            sign_in_began_at_ns: row.get(10),
        }))
    }

    fn touch(&self, hash: &str, last_seen_at_ns: i64) -> Result<(), String> {
        self.database
            .conn()?
            .execute(
                "UPDATE dashboard_browser_session
                    SET last_seen_at_ns = greatest(last_seen_at_ns, $2)
                  WHERE session_hash = $1",
                &[&hash, &last_seen_at_ns],
            )
            .map_err(crate::database::said)?;
        Ok(())
    }

    fn end(&self, hash: &str, ending: &Ending) -> Result<(), String> {
        self.database
            .conn()?
            .execute(
                &format!(
                    "WITH gone AS (DELETE FROM dashboard_browser_session WHERE session_hash = $1
                                   RETURNING session_hash, subject, signed_in_at_ns, last_seen_at_ns)
                     INSERT INTO dashboard_session_record ({RECORD_COLUMNS})
                     SELECT session_hash, subject, signed_in_at_ns, last_seen_at_ns, $2, $2,
                            'ended', $3, '', $4
                       FROM gone"
                ),
                &[&hash, &ending.at_ns, &ending.how.as_str(), &ending.by],
            )
            .map_err(crate::database::said)?;
        Ok(())
    }

    fn end_person(&self, subject: &str, ending: &Ending) -> Result<usize, String> {
        let ended = self
            .database
            .conn()?
            .execute(
                &format!(
                    "WITH gone AS (DELETE FROM dashboard_browser_session WHERE subject = $1
                                   RETURNING session_hash, subject, signed_in_at_ns, last_seen_at_ns)
                     INSERT INTO dashboard_session_record ({RECORD_COLUMNS})
                     SELECT session_hash, subject, signed_in_at_ns, last_seen_at_ns, $2, $2,
                            'ended', $3, '', $4
                       FROM gone"
                ),
                &[&subject, &ending.at_ns, &ending.how.as_str(), &ending.by],
            )
            .map_err(crate::database::said)?;
        Ok(ended as usize)
    }

    fn end_lapsed(&self, hash: &str, now_ns: i64, resumed: Resumed) -> Result<bool, String> {
        Ok(self.end_lapsed_where("session_hash = $7", Some(hash), now_ns, resumed)? > 0)
    }

    fn extend(
        &self,
        hash: &str,
        at_ns: i64,
        groups: &[String],
        record: &Record,
    ) -> Result<bool, String> {
        // One statement: the record is written only for a row extended.
        let extended = self
            .database
            .conn()?
            .execute(
                &format!(
                    "WITH extended AS (
                         UPDATE dashboard_browser_session
                            SET extended_at_ns = $2, last_seen_at_ns = greatest(last_seen_at_ns, $2),
                                directory_groups = $3
                          WHERE session_hash = $1
                      RETURNING session_hash)
                     INSERT INTO dashboard_session_record ({RECORD_COLUMNS})
                     SELECT $4::text, $5::text, $6::bigint, $7::bigint, $8::bigint, $9::bigint,
                            $10::text, $11::text, $12::text, $13::text FROM extended"
                ),
                &[
                    &hash,
                    &at_ns,
                    &groups,
                    &record.session_hash,
                    &record.subject,
                    &record.started_at_ns,
                    &record.last_seen_at_ns,
                    &record.at_ns,
                    &record.recorded_at_ns,
                    &record.kind,
                    &record.reason,
                    &record.outcome,
                    &record.by,
                ],
            )
            .map_err(crate::database::said)?;
        Ok(extended > 0)
    }

    fn record(&self, record: &Record) -> Result<(), String> {
        self.database
            .conn()?
            .execute(
                &format!(
                    "INSERT INTO dashboard_session_record ({RECORD_COLUMNS})
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
                ),
                &[
                    &record.session_hash,
                    &record.subject,
                    &record.started_at_ns,
                    &record.last_seen_at_ns,
                    &record.at_ns,
                    &record.recorded_at_ns,
                    &record.kind,
                    &record.reason,
                    &record.outcome,
                    &record.by,
                ],
            )
            .map_err(crate::database::said)?;
        Ok(())
    }

    fn sweep(&self, now_ns: i64, resumed: Resumed) -> Result<(), String> {
        // Idle counted as [`Resumed::last_use`] counts it (ruling 854).
        self.end_lapsed_where("true", None, now_ns, resumed)?;
        // What is left is counted by this process's bounds from now on: no
        // row in the steady state.
        let bounds = resumed.bounds;
        self.database
            .conn()?
            .execute(
                "UPDATE dashboard_browser_session
                    SET counted_idle_ns = $1, counted_absolute_ns = $2, counted_cap_ns = $3,
                        counted_since_ns = $4
                  WHERE (counted_idle_ns, counted_absolute_ns, counted_cap_ns)
                        IS DISTINCT FROM ($1, $2, $3)",
                &[
                    &bounds.idle_ns,
                    &bounds.absolute_ns,
                    &bounds.cap_ns,
                    &now_ns,
                ],
            )
            .map_err(crate::database::said)?;
        self.database
            .conn()?
            .execute(
                "DELETE FROM dashboard_session_record WHERE recorded_at_ns + $2::bigint < $1::bigint",
                &[&now_ns, &RECORDS_KEPT_NS],
            )
            .map_err(crate::database::said)?;
        Ok(())
    }

    fn latest_use(&self) -> Result<Option<i64>, String> {
        let row = self
            .database
            .conn()?
            .query_one(
                "SELECT max(last_seen_at_ns) FROM dashboard_browser_session",
                &[],
            )
            .map_err(crate::database::said)?;
        Ok(row.get::<_, Option<i64>>(0))
    }
}

/// Where a live session reads its own facts -- the person's marker, when
/// the session ends, the server's clock: a read that is not the person's
/// use, so nothing on its way touches the session.
pub const SESSION_PATH: &str = "/session";

/// The marked 401: the response header that says there is no live session
/// behind a request -- ended by its clock, by Sign out or by an admin, or
/// never there at all -- so a page goes to sign-in and the desktop closes
/// its windows. One value, `true`, answered with `Cache-Control: no-store`.
/// A plugin's host answers a script's request with the same header, and
/// strips it from every plugin's own answer, so no plugin can say it.
pub const SESSION_ENDED_HEADER: &str = "meridian-session-ended";

/// How long a session's own marker is: 22 base64url characters, 132 bits
/// of SHA-256.
pub const MARKER_CHARS: usize = 22;

/// A session's own marker: who is signed in, as a value only that person
/// has in this deployment. SHA-256 over
/// the deployment's ID, the issuer and the subject, cut short.
///
/// Computed, never stored, and never taken as input. Unkeyed, because its
/// only reader already holds that person's session; the deployment's ID
/// keeps it from matching across deployments. Never joined with the
/// sign-in hint, which is the browser's own text and identifies nobody.
pub fn marker(deployment_id: &str, subject: &str) -> String {
    // A session's subject is the issuer and the directory's subject, joined.
    let (issuer, subject) = subject.split_once('|').unwrap_or(("", subject));
    let mut marker =
        crate::terminal::hashed(&format!("{deployment_id}\u{1f}{issuer}\u{1f}{subject}"));
    marker.truncate(MARKER_CHARS);
    marker
}

/// A cookie's name as the browser holds it. Over HTTPS every cookie of ours
/// is `__Host-`: the browser then refuses one set with a `Domain`, or from
/// anywhere but this host. That matters since plugin pages are served from
/// subdomains of this host (decisions/021): without it, a plugin's script
/// could set `meridian_session` for the parent domain and have the dashboard
/// read it -- somebody else's session, or one it chose. Over plain HTTP, on a
/// developer's machine, no prefix is possible and none is used.
pub fn cookie_name(secure: bool, name: &str) -> String {
    if secure {
        format!("__Host-{name}")
    } else {
        name.to_string()
    }
}

/// The value of one of our cookies, by its unprefixed name.
pub fn cookie(app: &SignIn, headers: &HeaderMap, name: &str) -> Option<String> {
    named(headers, &cookie_name(app.secure_cookies, name))
}

pub fn named(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get_all(COOKIE)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find(|(key, _)| *key == name)
        .map(|(_, value)| value.to_string())
}

/// `__Host-` requires the whole host, so a prefixed cookie's path is `/`
/// whatever the caller asked for; the narrower path was only ever tidiness.
pub fn set_cookie(
    app: &SignIn,
    name: &str,
    value: &str,
    path: &str,
    max_age_s: i64,
) -> HeaderValue {
    let (secure, path) = if app.secure_cookies {
        ("; Secure", "/")
    } else {
        ("", path)
    };
    let name = cookie_name(app.secure_cookies, name);
    HeaderValue::from_str(&format!(
        "{name}={value}; Path={path}; Max-Age={max_age_s}; HttpOnly; SameSite=Lax{secure}"
    ))
    .expect("cookie values are url-safe")
}

#[cfg(test)]
mod tests;
