//! A session's bounds as one value, built once at start and held by
//! [`super::Sessions`]: what the session's ends, the removal of lapsed rows,
//! the check of a response still open, the warning, the session's facts and
//! both session cookies read, so no part of the dashboard counts a session
//! by numbers of its own (decisions/015). By default its numbers; in a
//! development deployment that keeps sessions until sign-out, 400 days
//! (decisions/015, amended 2026-12-10).

use super::{
    Session, ABSOLUTE_NS, ABSOLUTE_WARNING_NS, EXTENSION_CAP_NS, IDLE_NS, IDLE_WARNING_NS,
};
use crate::clock::{HOUR_NS, SECOND_NS};

/// The longest a browser keeps a cookie, 400 days (the cookie RFC's current
/// revision, and Chromium's cap): sessions until sign-out end then at the
/// latest, whatever the server does.
pub const UNTIL_SIGN_OUT_NS: i64 = 400 * 24 * HOUR_NS;

/// The chart's value as the dashboard is told it (decisions/015, amended
/// 2026-12-10): `dashboard.sessionsUntilSignOut`, rendered only when on.
pub const UNTIL_SIGN_OUT_VAR: &str = "MERIDIAN_SESSIONS_UNTIL_SIGN_OUT";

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
    pub const DEFAULT: Self = Self {
        idle_ns: IDLE_NS,
        absolute_ns: ABSOLUTE_NS,
        cap_ns: EXTENSION_CAP_NS,
        absolute_warning_ns: ABSOLUTE_WARNING_NS,
        idle_warning_ns: IDLE_WARNING_NS,
    };

    /// Sessions until sign-out, in a development deployment (decisions/015,
    /// amended 2026-12-10): idle, absolute and the cap each 400 days, so a
    /// session ends at sign-out or 400 days after sign-in; the warnings
    /// unchanged. Long bounds, not absent ones: nothing learns a session
    /// without an end, and the table stays bounded.
    pub const UNTIL_SIGN_OUT: Self = Self {
        idle_ns: UNTIL_SIGN_OUT_NS,
        absolute_ns: UNTIL_SIGN_OUT_NS,
        cap_ns: UNTIL_SIGN_OUT_NS,
        absolute_warning_ns: ABSOLUTE_WARNING_NS,
        idle_warning_ns: IDLE_WARNING_NS,
    };

    /// The bounds a dashboard starts with, from whether it was installed for
    /// development and the value of [`UNTIL_SIGN_OUT_VAR`], if any. The value
    /// on outside development refuses the start: the chart refuses to render
    /// it, and this is the backstop. Anything but `true` or `false` refuses
    /// too, rather than being read as either.
    pub fn at_start(development: bool, until_sign_out: Option<&str>) -> Result<Self, String> {
        match until_sign_out.unwrap_or("") {
            "" | "false" => Ok(Self::DEFAULT),
            "true" if development => Ok(Self::UNTIL_SIGN_OUT),
            "true" => Err(format!(
                "{UNTIL_SIGN_OUT_VAR} is on and this deployment is not for development: \
                 sessions that last until sign-out are for a development deployment alone \
                 (turn dashboard.sessionsUntilSignOut off, or install for development)"
            )),
            other => Err(format!(
                "{UNTIL_SIGN_OUT_VAR} is {other:?}: it is \"true\" or \"false\""
            )),
        }
    }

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
        Self::DEFAULT
    }
}

/// The bounds a kept session's row is counted by, and since when
/// (decisions/015, amended 2026-12-10): written when it is kept, and marked
/// again by the sweep of a process counting by other bounds. A clock's end
/// is dated at its bound only where that bound fell under the bounds in
/// force; otherwise when it was found, never back-dated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counted {
    pub idle_ns: i64,
    pub absolute_ns: i64,
    pub cap_ns: i64,
    /// When they began to count it; 0 for since it was kept.
    pub since_ns: i64,
}

impl Counted {
    /// Counted by `bounds` from `since_ns`.
    pub fn by(bounds: &SessionBounds, since_ns: i64) -> Self {
        Self {
            idle_ns: bounds.idle_ns,
            absolute_ns: bounds.absolute_ns,
            cap_ns: bounds.cap_ns,
            since_ns,
        }
    }

    /// Whether these are the numbers `bounds` ends a session by.
    pub fn is(&self, bounds: &SessionBounds) -> bool {
        (self.idle_ns, self.absolute_ns, self.cap_ns)
            == (bounds.idle_ns, bounds.absolute_ns, bounds.cap_ns)
    }

    /// Whether a bound of `bounds` falling at `at_ns` was in force then:
    /// these are its numbers, and they counted the row by then.
    pub fn in_force(&self, bounds: &SessionBounds, at_ns: i64) -> bool {
        self.is(bounds) && at_ns >= self.since_ns
    }
}

/// What every row kept before the bounds were stored was counted by: no
/// release before it counted by anything else.
impl Default for Counted {
    fn default() -> Self {
        Self::by(&SessionBounds::DEFAULT, 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{HOUR_NS, MINUTE_NS};

    #[test]
    fn the_default_bounds_are_decisions_015s_numbers() {
        let default_bounds = SessionBounds::default();
        assert_eq!(default_bounds, SessionBounds::DEFAULT);
        assert_eq!(default_bounds.idle_ns, 30 * MINUTE_NS);
        assert_eq!(default_bounds.absolute_ns, 12 * HOUR_NS);
        assert_eq!(default_bounds.cap_ns, 7 * 24 * HOUR_NS);
        assert_eq!(default_bounds.absolute_warning_ns, 10 * MINUTE_NS);
        assert_eq!(default_bounds.idle_warning_ns, 2 * MINUTE_NS);
        assert_eq!(default_bounds.cookie_max_age_s(), 7 * 24 * 60 * 60);
    }

    #[test]
    fn until_sign_out_idle_absolute_and_the_cap_are_each_400_days_and_the_warnings_unchanged() {
        let long = SessionBounds::UNTIL_SIGN_OUT;
        let days_400 = 400 * 24 * HOUR_NS;
        assert_eq!(
            (long.idle_ns, long.absolute_ns, long.cap_ns),
            (days_400, days_400, days_400)
        );
        assert_eq!(long.absolute_warning_ns, 10 * MINUTE_NS);
        assert_eq!(long.idle_warning_ns, 2 * MINUTE_NS);
        assert_eq!(long.cookie_max_age_s(), 400 * 24 * 60 * 60);
    }

    #[test]
    fn a_dashboard_starts_on_the_default_bounds_unless_the_value_is_on_in_development() {
        let default_bounds = Ok(SessionBounds::DEFAULT);
        assert_eq!(SessionBounds::at_start(false, None), default_bounds);
        assert_eq!(
            SessionBounds::at_start(true, None),
            default_bounds,
            "development alone changes no bound"
        );
        assert_eq!(SessionBounds::at_start(true, Some("false")), default_bounds);
        assert_eq!(
            SessionBounds::at_start(true, Some("true")),
            Ok(SessionBounds::UNTIL_SIGN_OUT)
        );
    }

    #[test]
    fn the_value_on_outside_development_refuses_the_start() {
        let refused = SessionBounds::at_start(false, Some("true")).unwrap_err();
        assert!(refused.contains(UNTIL_SIGN_OUT_VAR), "{refused}");
        assert!(refused.contains("development"), "{refused}");
        // Neither on nor off: refused, not read as either.
        let unclear = SessionBounds::at_start(true, Some("yes")).unwrap_err();
        assert!(unclear.contains("\"yes\""), "{unclear}");
    }
}
