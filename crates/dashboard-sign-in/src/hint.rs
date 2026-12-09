//! The sign-in hint: the login name a person last signed in with, kept in
//! their own browser so that signing in again after a session ends asks
//! only for what the directory asks (the consensus of 2026-12-09 on the PO's
//! Q45 line).
//!
//! A suggestion, and nothing more. It is held in that browser's cookie and
//! nowhere in this deployment: not on the session's row, not in the sign-in
//! record, not in a log line. It decides nothing: who signed in is what the
//! directory answers (the issuer and subject of a fresh authentication), and
//! a hint for one person answered as another signs the other in.
//!
//! Set at each sign-in a browser session comes from, and replaced at the
//! next; it outlives the session, because a session that ends by its clock
//! ends with no request to set anything on. The person's own Sign out
//! clears it, and so does "Sign in as someone else".
//!
//! What comes back is untrusted: bounded, free of control and format
//! characters, and carried base64url so a header never holds it raw. Pages
//! escape it; the directory's address carries it URL-encoded.

use axum::http::{HeaderMap, HeaderValue};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;

use crate::session::{cookie, set_cookie};
use crate::sign_in::SignIn;

/// The cookie's name, unprefixed: `__Host-` over HTTPS, as every cookie of
/// ours is.
pub const HINT_COOKIE: &str = "meridian_signin_hint";

/// How long a browser keeps it: seven days, replaced at each sign-in. Not
/// an access bound (decisions/015 has those); the time a name is offered.
pub const HINT_MAX_AGE_S: i64 = 7 * 24 * 60 * 60;

/// The longest login name kept or read back, in bytes. An email address is
/// at most 254.
pub const HINT_MOST_BYTES: usize = 256;

/// The claims an OpenID Connect provider's login name is read from, in
/// order: the name the directory recognises in `login_hint`. Not the name
/// shown, which prefers `name`.
pub const LOGIN_NAME_CLAIMS: [&str; 2] = ["preferred_username", "email"];

/// A login name fit to keep or show: trimmed, not empty, within the bound,
/// and without control or format characters. Anything else is dropped, never
/// cut. A format character (bidi controls, zero-width marks) is invisible or
/// reorders what is drawn, so "Sign in again as <name>" would not show the
/// name the browser offers.
pub fn bounded(name: &str) -> Option<String> {
    let name = name.trim();
    (!name.is_empty()
        && name.len() <= HINT_MOST_BYTES
        && !name.chars().any(|c| c.is_control() || is_format(c)))
    .then(|| name.to_string())
}

/// Unicode's general category Cf (format), as of Unicode 16. Listed rather
/// than read from a crate: the workspace enters a crate by a ruling
/// (deny.toml), and these ranges are the whole of the category.
fn is_format(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{0600}'..='\u{0605}'
            | '\u{061C}'
            | '\u{06DD}'
            | '\u{070F}'
            | '\u{0890}'..='\u{0891}'
            | '\u{08E2}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{2064}'
            | '\u{2066}'..='\u{206F}'
            | '\u{FEFF}'
            | '\u{FFF9}'..='\u{FFFB}'
            | '\u{110BD}'
            | '\u{110CD}'
            | '\u{13430}'..='\u{1343F}'
            | '\u{1BCA0}'..='\u{1BCA3}'
            | '\u{1D173}'..='\u{1D17A}'
            | '\u{E0001}'
            | '\u{E0020}'..='\u{E007F}'
    )
}

/// As the cookie carries it.
pub fn encoded(name: &str) -> Option<String> {
    bounded(name).map(|name| URL_SAFE_NO_PAD.encode(name))
}

/// What a cookie's value says, if it says a fit login name.
pub fn decoded(value: &str) -> Option<String> {
    if value.len() > HINT_MOST_BYTES.div_ceil(3) * 4 {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD.decode(value).ok()?;
    bounded(&String::from_utf8(bytes).ok()?)
}

/// The hint a request carries, if it carries a fit one.
pub fn of(app: &SignIn, headers: &HeaderMap) -> Option<String> {
    decoded(&cookie(app, headers, HINT_COOKIE)?)
}

/// Whether a request carries a hint cookie at all, fit or not: one that is
/// not fit is cleared where it is read.
pub fn carried(app: &SignIn, headers: &HeaderMap) -> bool {
    cookie(app, headers, HINT_COOKIE).is_some_and(|value| !value.is_empty())
}

/// The cookie a sign-in sets: the login name used, or, where there is none
/// fit to keep, the previous one cleared -- so a hint never outlives a
/// sign-in by somebody else.
pub fn set(app: &SignIn, login_name: Option<&str>) -> HeaderValue {
    match login_name.and_then(encoded) {
        Some(value) => set_cookie(app, HINT_COOKIE, &value, "/", HINT_MAX_AGE_S),
        None => cleared(app),
    }
}

/// The cookie that clears it: Sign out, and "Sign in as someone else".
pub fn cleared(app: &SignIn) -> HeaderValue {
    set_cookie(app, HINT_COOKIE, "", "/", 0)
}

/// An OpenID Connect provider's login name, from the verified token's
/// payload.
pub fn login_name(payload: &serde_json::Value) -> Option<String> {
    LOGIN_NAME_CLAIMS.iter().find_map(|claim| {
        payload
            .get(claim)
            .and_then(|value| value.as_str())
            .and_then(bounded)
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn a_login_name_goes_and_comes_back() {
        let value = encoded("ada.park@example.org").expect("fit");
        assert!(value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'));
        assert_eq!(decoded(&value).as_deref(), Some("ada.park@example.org"));
    }

    #[test]
    fn a_hostile_or_oversized_hint_is_dropped() {
        assert_eq!(bounded("ada\r\nSet-Cookie: x=1"), None, "a line break");
        assert_eq!(bounded("ada\u{0}"), None, "a control character");
        assert_eq!(
            bounded(&"a".repeat(HINT_MOST_BYTES + 1)),
            None,
            "past the bound"
        );
        assert_eq!(bounded("  "), None, "nothing");
        assert!(
            bounded(&"a".repeat(HINT_MOST_BYTES)).is_some(),
            "the bound itself"
        );
        // Markup is a name like any other here; the page escapes it.
        assert_eq!(bounded("<b>ada</b>").as_deref(), Some("<b>ada</b>"));
        // Back from a browser: not base64url, not UTF-8, too long, unfit.
        assert_eq!(decoded("not base64!"), None);
        assert_eq!(decoded(&URL_SAFE_NO_PAD.encode([0xff, 0xfe])), None);
        assert_eq!(decoded(&URL_SAFE_NO_PAD.encode("a".repeat(400))), None);
        assert_eq!(decoded(&URL_SAFE_NO_PAD.encode("ada\nbo")), None);
    }

    #[test]
    fn a_hint_with_a_format_character_is_dropped() {
        for c in [
            '\u{202E}',  // right-to-left override
            '\u{202A}',  // left-to-right embedding
            '\u{2066}',  // left-to-right isolate
            '\u{2067}',  // right-to-left isolate
            '\u{2068}',  // first strong isolate
            '\u{2069}',  // pop directional isolate
            '\u{200B}',  // zero-width space
            '\u{200C}',  // zero-width non-joiner
            '\u{200D}',  // zero-width joiner
            '\u{200E}',  // left-to-right mark
            '\u{200F}',  // right-to-left mark
            '\u{2060}',  // word joiner
            '\u{FEFF}',  // zero-width no-break space
            '\u{00AD}',  // soft hyphen
            '\u{061C}',  // Arabic letter mark
            '\u{E0041}', // a tag character
        ] {
            let name = format!("ada{c}nimda");
            assert_eq!(bounded(&name), None, "U+{:04X}", u32::from(c));
            assert_eq!(decoded(&URL_SAFE_NO_PAD.encode(&name)), None);
        }
        // Letters of any script stay names.
        assert!(bounded("Zoë Ångström").is_some());
        assert!(bounded("مريم").is_some());
        assert!(bounded("山田").is_some());
    }

    #[test]
    fn the_login_name_is_the_preferred_username_else_the_email() {
        assert_eq!(
            login_name(&json!({"name": "Ada Park", "preferred_username": "apark",
                               "email": "ada@example.org"}))
            .as_deref(),
            Some("apark")
        );
        assert_eq!(
            login_name(&json!({"name": "Ada Park", "email": "ada@example.org"})).as_deref(),
            Some("ada@example.org")
        );
        assert_eq!(
            login_name(&json!({"name": "Ada Park"})),
            None,
            "never the name shown"
        );
        assert_eq!(
            login_name(&json!({"preferred_username": "", "email": "ada@example.org"})).as_deref(),
            Some("ada@example.org")
        );
    }
}
