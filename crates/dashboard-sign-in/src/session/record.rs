//! A browser session's own record (decisions/031): how it ended, by whom
//! and when, and each "Stay signed in" asked for.

use super::{Resumed, Session};

/// How a browser session ended, as its record says (decisions/031; the
/// session-end record of 2026-12-10).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// The person's own Sign out.
    SignOut,
    /// "Sign in as someone else".
    SomeoneElse,
    /// A sign-in completed in the browser that carried it.
    Replaced,
    /// A password reset ended every session the old password opened.
    PasswordReset,
    /// "Stay signed in" found the person gone from the directory.
    PersonNotFound,
    /// Its 30 minutes idle passed.
    Idle,
    /// Its 12 hours passed.
    Absolute,
}

impl Ended {
    pub fn as_str(self) -> &'static str {
        match self {
            Ended::SignOut => "sign_out",
            Ended::SomeoneElse => "someone_else",
            Ended::Replaced => "replaced",
            Ended::PasswordReset => "password_reset",
            Ended::PersonNotFound => "person_not_found",
            Ended::Idle => "idle",
            Ended::Absolute => "absolute",
        }
    }
}

/// An end made by somebody or something, as it is recorded: how, by whom
/// (a subject, or empty for the dashboard itself), and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ending {
    pub how: Ended,
    pub by: String,
    pub at_ns: i64,
}

impl Ending {
    pub fn new(how: Ended, by: &str, at_ns: i64) -> Self {
        Self {
            how,
            by: by.to_string(),
            at_ns,
        }
    }

    /// The person's own Sign out.
    pub fn sign_out(by: &str, at_ns: i64) -> Self {
        Self::new(Ended::SignOut, by, at_ns)
    }

    /// A clock's end of `session`, found at `now_ns`: which bound passed
    /// first, dated at that bound (its valid time) where its row was counted
    /// by these bounds by then, otherwise when found; by nobody.
    pub fn lapsed(session: &Session, resumed: Resumed, now_ns: i64) -> Self {
        let idle = resumed.last_use(session.last_seen_at_ns) + resumed.bounds.idle_ns;
        let absolute = resumed.bounds.absolute_end(session);
        let (how, at_ns) = if absolute <= idle {
            (Ended::Absolute, absolute)
        } else {
            (Ended::Idle, idle)
        };
        // A bound that fell under other bounds (sessions until sign-out
        // turned off or on): dated when found, never back-dated.
        let at_ns = if session.counted.in_force(&resumed.bounds, at_ns) {
            at_ns.min(now_ns)
        } else {
            now_ns
        };
        Self {
            how,
            by: String::new(),
            at_ns,
        }
    }
}

/// One record of a browser session (decisions/031): its end, or an
/// extension asked for -- made, or refused and why. Fixed in size: no
/// name, no groups, no address, no browser string, and never the token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub session_hash: String,
    pub subject: String,
    pub started_at_ns: i64,
    pub last_seen_at_ns: i64,
    /// When it happened: for a clock's end, the bound's time.
    pub at_ns: i64,
    /// When it was written.
    pub recorded_at_ns: i64,
    /// `ended` or `extended`.
    pub kind: String,
    /// How it ended ([`Ended::as_str`]), or the extension's branch.
    pub reason: String,
    /// An extension's outcome; empty for an end.
    pub outcome: String,
    /// Who made it; empty for the dashboard's own clocks.
    pub by: String,
}

impl Record {
    pub(super) fn ended(
        hash: &str,
        session: &Session,
        ending: &Ending,
        recorded_at_ns: i64,
    ) -> Self {
        Self {
            session_hash: hash.to_string(),
            subject: session.subject.clone(),
            started_at_ns: session.started_at_ns,
            last_seen_at_ns: session.last_seen_at_ns,
            at_ns: ending.at_ns,
            recorded_at_ns,
            kind: "ended".into(),
            reason: ending.how.as_str().into(),
            outcome: String::new(),
            by: ending.by.clone(),
        }
    }
}
