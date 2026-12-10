//! A session's bounds as one value, built once at start and held by
//! [`super::Sessions`]: what the session's ends, the removal of lapsed rows,
//! the check of a response still open, the warning, the session's facts and
//! both session cookies read, so no part of the dashboard counts a session
//! by numbers of its own (decisions/015). By default the ruled numbers.

use super::{
    Session, ABSOLUTE_NS, ABSOLUTE_WARNING_NS, EXTENSION_CAP_NS, IDLE_NS, IDLE_WARNING_NS,
};
use crate::clock::SECOND_NS;

/// The bounds a session is counted by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionBounds {
    /// How long a session may go unused.
    pub idle_ns: i64,
    /// How long it lasts from the sign-in, or from an extension.
    pub absolute_ns: i64,
    /// How long after the last fresh sign-in it may still be extended:
    /// no extension moves its end past this.
    pub cap_ns: i64,
    /// When the warning starts before the absolute end.
    pub absolute_warning_ns: i64,
    /// When the warning starts before the idle end.
    pub idle_warning_ns: i64,
}

impl SessionBounds {
    /// Decisions/015's numbers: 30 minutes idle, 12 hours absolute, the
    /// 7-day cap, the warnings 10 and 2 minutes ahead.
    pub const RULED: Self = Self {
        idle_ns: IDLE_NS,
        absolute_ns: ABSOLUTE_NS,
        cap_ns: EXTENSION_CAP_NS,
        absolute_warning_ns: ABSOLUTE_WARNING_NS,
        idle_warning_ns: IDLE_WARNING_NS,
    };

    /// When `session`'s absolute end is: from the sign-in, or from the last
    /// extension but never past the cap.
    pub fn absolute_end(&self, session: &Session) -> i64 {
        if session.extended_at_ns > 0 {
            (session.extended_at_ns + self.absolute_ns).min(session.started_at_ns + self.cap_ns)
        } else {
            session.started_at_ns + self.absolute_ns
        }
    }

    /// When `session`'s idle end is, from the last use it holds.
    pub fn idle_end(&self, session: &Session) -> i64 {
        session.last_seen_at_ns + self.idle_ns
    }

    /// Whether `session` is within both ends at `now_ns`, its last use as it
    /// holds it.
    pub fn within(&self, session: &Session, now_ns: i64) -> bool {
        now_ns <= self.idle_end(session) && now_ns <= self.absolute_end(session)
    }

    /// Past the cap from its fresh sign-in: ended whatever any replica did
    /// since, as no extension moves the cap, so no table is needed to know it.
    pub fn past_cap(&self, session: &Session, now_ns: i64) -> bool {
        now_ns > session.started_at_ns + self.cap_ns
    }

    /// Whether its absolute end is the cap, which no press moves.
    pub fn at_cap(&self, session: &Session) -> bool {
        self.absolute_end(session) >= session.started_at_ns + self.cap_ns
    }

    /// A session cookie's `Max-Age`, in seconds: as long as a session may
    /// last once extended. The server bounds it; a cookie that lapsed first
    /// would end an extended session.
    pub fn cookie_max_age_s(&self) -> i64 {
        self.cap_ns / SECOND_NS
    }
}

impl Default for SessionBounds {
    fn default() -> Self {
        Self::RULED
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{HOUR_NS, MINUTE_NS};

    #[test]
    fn the_default_bounds_are_the_ruled_numbers() {
        let ruled = SessionBounds::default();
        assert_eq!(ruled, SessionBounds::RULED);
        assert_eq!(ruled.idle_ns, 30 * MINUTE_NS);
        assert_eq!(ruled.absolute_ns, 12 * HOUR_NS);
        assert_eq!(ruled.cap_ns, 7 * 24 * HOUR_NS);
        assert_eq!(ruled.absolute_warning_ns, 10 * MINUTE_NS);
        assert_eq!(ruled.idle_warning_ns, 2 * MINUTE_NS);
        assert_eq!(ruled.cookie_max_age_s(), 7 * 24 * 60 * 60);
    }
}
