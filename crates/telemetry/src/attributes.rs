//! What telemetry may hold (spec/a-deployment-is-observable-by-open-standards,
//! section 3): never a record, attributes from closed sets, and anything
//! shaped like a secret masked.
//!
//! The closed set is the spec's seven keys. A metric's attributes are held to
//! the keys its instrument names, a subset of the seven: any other key is
//! refused and nothing is recorded. A log line keeps only the seven and drops
//! every other field. A value of one of the seven that is not the shape its
//! key allows -- a subject with an instance in it where a topic belongs, a
//! value shaped like a secret -- is replaced by [`MASK`], so the line or the
//! measurement still counts and carries nothing it should not.

use std::borrow::Cow;

use opentelemetry::KeyValue;

/// The component a line or a measurement comes from.
pub const COMPONENT: &str = "meridian.component";
/// The plugin instance it concerns.
pub const PLUGIN_INSTANCE: &str = "meridian.plugin.instance";
/// The contract's topic name: never a subject with an instance, a shard or
/// an account in it.
pub const TOPIC: &str = "meridian.topic";
/// How a request ended.
pub const OUTCOME: &str = "meridian.outcome";
/// Why it was refused: the contract's refusal reason.
pub const REASON: &str = "meridian.reason";
/// The dataset it concerns.
pub const DATASET: &str = "meridian.dataset";
/// An incident's severity, `SEV1` to `SEV4`.
pub const SEVERITY: &str = "meridian.severity";

/// Section 3's closed set, in the spec's order.
pub const CLOSED_SET: [&str; 7] = [
    COMPONENT,
    PLUGIN_INSTANCE,
    TOPIC,
    OUTCOME,
    REASON,
    DATASET,
    SEVERITY,
];

/// How a request ended: `meridian.outcome`'s closed set, read from the
/// answer as it was sent, in this order (the first that holds).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Outcome {
    /// The answer carries the refusal that says the outcome is not known
    /// (`REFUSAL_REASON_OUTCOME_NOT_KNOWN`): the caller sends it again.
    NotKnown,
    /// The answer carries a refusal for any other reason, or none.
    Refused,
    /// The answer is the reply, and it states the act was recorded before.
    AlreadyRecorded,
    /// The answer is the reply: an act recorded, or a read answered.
    Ok,
    /// The handler failed and answered none of the above.
    Error,
}

impl Outcome {
    /// Every value, in the order the answer is read.
    pub const ALL: [Outcome; 5] = [
        Outcome::NotKnown,
        Outcome::Refused,
        Outcome::AlreadyRecorded,
        Outcome::Ok,
        Outcome::Error,
    ];

    /// Its value, as `meridian.outcome` carries it.
    pub fn as_str(self) -> &'static str {
        match self {
            Outcome::NotKnown => "not_known",
            Outcome::Refused => "refused",
            Outcome::AlreadyRecorded => "already_recorded",
            Outcome::Ok => "ok",
            Outcome::Error => "error",
        }
    }
}

/// What replaces a value that is not its key's shape, or text shaped like a
/// secret.
pub const MASK: &str = "[masked]";

/// An attribute the closed set does not admit where it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refused {
    /// The key is not one of section 3's seven.
    OutsideClosedSet { key: String },
    /// The key is one of the seven, but not one this instrument carries.
    NotOnInstrument {
        instrument: &'static str,
        key: String,
    },
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Refused::OutsideClosedSet { key } => {
                write!(
                    f,
                    "the attribute {key:?} is outside telemetry's closed set; nothing was recorded"
                )
            }
            Refused::NotOnInstrument { instrument, key } => {
                write!(
                    f,
                    "{instrument} does not carry the attribute {key:?}; nothing was recorded"
                )
            }
        }
    }
}

impl std::error::Error for Refused {}

/// The closed set's key for `key`, if it is one of the seven.
pub(crate) fn closed_key(key: &str) -> Option<&'static str> {
    CLOSED_SET.iter().copied().find(|known| *known == key)
}

/// `value` as `key` may carry it: itself where it is the key's shape and
/// not shaped like a secret, else [`MASK`]. `key` is one of the seven.
pub(crate) fn admitted_value<'a>(key: &str, value: &'a str) -> Cow<'a, str> {
    let shaped = match key {
        TOPIC => is_topic(value),
        SEVERITY => is_severity(value),
        OUTCOME => is_outcome(value),
        REASON => is_token(value, 64, true, false),
        DATASET => is_token(value, 128, false, true),
        _ => is_token(value, 64, false, false),
    };
    if shaped && !is_opaque(value) {
        Cow::Borrowed(value)
    } else {
        Cow::Borrowed(MASK)
    }
}

/// A metric's attributes, held to the keys its instrument carries: a key
/// outside the seven, or one of them the instrument does not carry, refuses
/// the whole measurement; each value is admitted as [`admitted_value`] says.
pub(crate) fn guard(
    instrument: &'static str,
    carries: &[&'static str],
    attributes: &[(&str, &str)],
) -> Result<Vec<KeyValue>, Refused> {
    let mut held = Vec::with_capacity(attributes.len());
    for (key, value) in attributes {
        let Some(known) = closed_key(key) else {
            return Err(Refused::OutsideClosedSet {
                key: (*key).to_string(),
            });
        };
        if !carries.contains(&known) {
            return Err(Refused::NotOnInstrument {
                instrument,
                key: known.to_string(),
            });
        }
        held.push(KeyValue::new(
            known,
            admitted_value(known, value).into_owned(),
        ));
    }
    Ok(held)
}

/// The contract's topic grammar: `platform.<domain>.<kind>.<action>`, four
/// lowercase segments, the third the topic's kind. A subject, which names
/// an instance, a shard or an account in a further segment, is not one.
fn is_topic(value: &str) -> bool {
    let segments: Vec<&str> = value.split('.').collect();
    value.len() <= 128
        && segments.len() == 4
        && segments[0] == "platform"
        && matches!(segments[2], "command" | "query" | "event" | "internal")
        && segments.iter().all(|segment| is_word(segment))
}

fn is_word(segment: &str) -> bool {
    let mut chars = segment.chars();
    chars.next().is_some_and(|c| c.is_ascii_lowercase())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

fn is_severity(value: &str) -> bool {
    matches!(value, "SEV1" | "SEV2" | "SEV3" | "SEV4")
}

/// One of [`Outcome`]'s five values, and nothing else.
fn is_outcome(value: &str) -> bool {
    Outcome::ALL.iter().any(|outcome| outcome.as_str() == value)
}

/// A short identifier: a letter, then letters, digits, `-` and `_` (and `.`
/// where `dots`), lowercase unless `upper`.
fn is_token(value: &str, max: usize, upper: bool, dots: bool) -> bool {
    let mut chars = value.chars();
    let letter = |c: char| c.is_ascii_lowercase() || (upper && c.is_ascii_uppercase());
    value.len() <= max
        && chars.next().is_some_and(letter)
        && chars
            .all(|c| letter(c) || c.is_ascii_digit() || c == '-' || c == '_' || (dots && c == '.'))
}

/// A long run of letters and digits mixed, as a key, a token or a password
/// hash is written: 32 characters or more of base64's or hex's alphabet with
/// at least one letter and one digit.
fn is_opaque(run: &str) -> bool {
    run.len() >= 32
        && run
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '_' | '-'))
        && run.chars().any(|c| c.is_ascii_digit())
        && run.chars().any(|c| c.is_ascii_alphabetic())
}

/// Words that name a secret when a value follows them (`password=...`,
/// `token: ...`), matched at the end of the key, in any case.
const SECRET_KEYS: [&str; 12] = [
    "password",
    "passwd",
    "pwd",
    "secret",
    "token",
    "apikey",
    "api_key",
    "api-key",
    "authorization",
    "credential",
    "credentials",
    "private_key",
];

fn is_secret_key(key: &str) -> bool {
    let key = key
        .trim_matches(|c: char| c == '"' || c == '\'' || c == '{' || c == ',')
        .to_ascii_lowercase();
    !key.is_empty() && SECRET_KEYS.iter().any(|word| key.ends_with(word))
}

/// `text` with everything shaped like a secret replaced by [`MASK`]: the
/// value after a secret's name (`password=`, `token:`, `Authorization:`,
/// `Bearer`), a URL's user and password, a JSON web token, a PEM private key
/// and a long opaque run of letters and digits. Ordinary words, numbers and
/// short identifiers are left as they are.
pub fn mask_secrets(text: &str) -> Cow<'_, str> {
    let pem = mask_pem(text);
    let mut out = String::with_capacity(pem.len());
    let mut mask_next = false;
    for piece in pem.split_inclusive(char::is_whitespace) {
        let word = piece.trim_end_matches(char::is_whitespace);
        let space = &piece[word.len()..];
        if word.is_empty() {
            out.push_str(space);
            continue;
        }
        let scheme = word.eq_ignore_ascii_case("bearer") || word.eq_ignore_ascii_case("basic");
        if mask_next && !scheme {
            out.push_str(MASK);
            out.push_str(space);
            mask_next = false;
            continue;
        }
        let bare = word.trim_end_matches([':', '=']);
        if (bare.len() < word.len() && is_secret_key(bare))
            || word.eq_ignore_ascii_case("bearer")
            || (mask_next && scheme)
        {
            out.push_str(word);
            out.push_str(space);
            mask_next = true;
            continue;
        }
        out.push_str(&mask_word(word));
        out.push_str(space);
    }
    if out == text {
        Cow::Borrowed(text)
    } else {
        Cow::Owned(out)
    }
}

/// One word: `key=value` or `key:value` with a secret's key, a URL's user
/// and password, and long opaque runs within it.
fn mask_word(word: &str) -> String {
    if let Some(at) = word.find(['=', ':']) {
        let (key, rest) = word.split_at(at);
        let value = &rest[1..];
        let value_starts = !value.is_empty() && !value.starts_with("//");
        if value_starts && is_secret_key(key) {
            return format!("{key}{}{MASK}", &rest[..1]);
        }
    }
    let word = mask_userinfo(word);
    mask_runs(&word)
}

/// `scheme://user:password@host` as `scheme://[masked]@host`.
fn mask_userinfo(word: &str) -> String {
    let Some(scheme_end) = word.find("://") else {
        return word.to_string();
    };
    let authority_start = scheme_end + 3;
    let authority_end = word[authority_start..]
        .find(['/', '?', '#'])
        .map_or(word.len(), |end| authority_start + end);
    match word[authority_start..authority_end].rfind('@') {
        Some(at) => format!(
            "{}{MASK}{}",
            &word[..authority_start],
            &word[authority_start + at..]
        ),
        None => word.to_string(),
    }
}

/// Each maximal run of a token's alphabet in `word`, masked where it is a
/// JSON web token or opaque.
fn mask_runs(word: &str) -> String {
    let in_run =
        |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '/' | '=' | '_' | '-' | '.');
    let mut out = String::with_capacity(word.len());
    let mut start = None;
    let flush = |out: &mut String, run: &str| {
        if is_jwt(run) || run.split('.').any(is_opaque) {
            out.push_str(MASK);
        } else {
            out.push_str(run);
        }
    };
    for (at, c) in word.char_indices() {
        match (in_run(c), start) {
            (true, None) => start = Some(at),
            (false, Some(from)) => {
                flush(&mut out, &word[from..at]);
                start = None;
                out.push(c);
            }
            (false, None) => out.push(c),
            (true, Some(_)) => {}
        }
    }
    if let Some(from) = start {
        flush(&mut out, &word[from..]);
    }
    out
}

/// A JSON web token: three dot-separated base64url parts, the header's
/// starting `eyJ` (`{"` encoded).
fn is_jwt(run: &str) -> bool {
    let parts: Vec<&str> = run.split('.').collect();
    parts.len() == 3 && parts[0].starts_with("eyJ") && parts[1].len() >= 4
}

/// A PEM private key, from its BEGIN line to its END line (or the end of the
/// text), as one [`MASK`].
fn mask_pem(text: &str) -> Cow<'_, str> {
    let Some(begin) = text.find("-----BEGIN") else {
        return Cow::Borrowed(text);
    };
    let header_end = text[begin + 10..]
        .find("-----")
        .map(|at| begin + 10 + at + 5);
    let Some(header_end) = header_end else {
        return Cow::Borrowed(text);
    };
    if !text[begin..header_end].contains("PRIVATE KEY") {
        return Cow::Borrowed(text);
    }
    let end = text[header_end..]
        .find("-----END")
        .and_then(|at| {
            let from = header_end + at + 8;
            text[from..].find("-----").map(|close| from + close + 5)
        })
        .unwrap_or(text.len());
    let rest = mask_pem(&text[end..]).into_owned();
    Cow::Owned(format!("{}{MASK}{rest}", &text[..begin]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_closed_set_is_the_specs_seven() {
        assert_eq!(
            CLOSED_SET,
            [
                "meridian.component",
                "meridian.plugin.instance",
                "meridian.topic",
                "meridian.outcome",
                "meridian.reason",
                "meridian.dataset",
                "meridian.severity",
            ]
        );
    }

    #[test]
    fn a_key_outside_the_closed_set_is_refused() {
        for planted in [
            "account",
            "price",
            "quantity",
            "order",
            "person.name",
            "token",
            "rpc.method",
        ] {
            let refused = guard(
                "meridian.request.duration",
                &[TOPIC, OUTCOME],
                &[
                    (TOPIC, "platform.book.query.read-positions"),
                    (planted, "ACC-1"),
                ],
            );
            assert_eq!(
                refused,
                Err(Refused::OutsideClosedSet {
                    key: planted.to_string()
                }),
                "{planted}"
            );
        }
    }

    #[test]
    fn a_closed_key_the_instrument_does_not_carry_is_refused() {
        let refused = guard(
            "meridian.request.duration",
            &[TOPIC, OUTCOME],
            &[(DATASET, "fx-spot")],
        );
        assert_eq!(
            refused,
            Err(Refused::NotOnInstrument {
                instrument: "meridian.request.duration",
                key: DATASET.to_string()
            })
        );
    }

    #[test]
    fn a_topic_is_kept_and_a_subject_is_masked() {
        assert_eq!(
            admitted_value(TOPIC, "platform.book.query.read-positions"),
            "platform.book.query.read-positions"
        );
        assert_eq!(
            admitted_value(TOPIC, "platform.lake.internal.write-ahead"),
            "platform.lake.internal.write-ahead"
        );
        for subject in [
            "platform.custody.snaptrade-1.event.sync-status-reported",
            "platform.book.query.ACC-1",
            "platform.book.positions.read",
            "positions",
            "",
        ] {
            assert_eq!(admitted_value(TOPIC, subject), MASK, "{subject}");
        }
    }

    #[test]
    fn values_out_of_shape_or_shaped_like_a_secret_are_masked() {
        assert_eq!(admitted_value(OUTCOME, "refused"), "refused");
        assert_eq!(
            admitted_value(REASON, "REFUSAL_REASON_OVERLOADED"),
            "REFUSAL_REASON_OVERLOADED"
        );
        assert_eq!(admitted_value(SEVERITY, "SEV2"), "SEV2");
        assert_eq!(admitted_value(DATASET, "truefx.live"), "truefx.live");
        assert_eq!(
            admitted_value(PLUGIN_INSTANCE, "snaptrade-1"),
            "snaptrade-1"
        );
        for (key, value) in [
            (OUTCOME, "price=101.25"),
            (OUTCOME, "Jane Doe"),
            (COMPONENT, "jane@example.com"),
            (SEVERITY, "critical"),
            (REASON, "a8f3e9c1b7d24f6a9e0c3b5d7f1a2c4e6b8d0f2a"),
            (DATASET, "x".repeat(129).as_str()),
        ] {
            assert_eq!(admitted_value(key, value), MASK, "{key}={value}");
        }
    }

    #[test]
    fn an_outcome_is_one_of_the_five_and_any_other_is_masked() {
        let values: Vec<&str> = Outcome::ALL.iter().map(|o| o.as_str()).collect();
        assert_eq!(
            values,
            ["not_known", "refused", "already_recorded", "ok", "error"]
        );
        for value in values {
            assert_eq!(admitted_value(OUTCOME, value), value);
        }
        // Shaped as a token, as any value once was admitted, but not one of
        // the five: a sixth value never reaches a series.
        for planted in ["acc_7", "answered", "unknown", "timeout", "OK", ""] {
            assert_eq!(admitted_value(OUTCOME, planted), MASK, "{planted}");
        }
    }

    #[test]
    fn secrets_in_text_are_masked() {
        let cases = [
            (
                "connecting with password=hunter2 now",
                "connecting with password=[masked] now",
            ),
            ("db_password: hunter2", "db_password: [masked]"),
            (
                "Authorization: Bearer abc.def",
                "Authorization: Bearer [masked]",
            ),
            ("sent bearer abc", "sent bearer [masked]"),
            ("{\"api_key\":\"k-1\"}", "{\"api_key\":[masked]"),
            (
                "dial nats://meridian:s3cret@nats:4222/x",
                "dial nats://[masked]@nats:4222/x",
            ),
            (
                "token eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.c2lnbmF0dXJl here",
                "token [masked] here",
            ),
            (
                "key AKIAIOSFODNN7EXAMPLEwJalrXUtnFEMIK7MDENG end",
                "key [masked] end",
            ),
            (
                "a -----BEGIN PRIVATE KEY-----\nMIIBVAIBADANBg\n-----END PRIVATE KEY----- b",
                "a [masked] b",
            ),
        ];
        for (text, masked) in cases {
            assert_eq!(mask_secrets(text), masked, "{text}");
        }
    }

    #[test]
    fn ordinary_text_is_left_as_it_is() {
        for text in [
            "the book answered platform.book.query.read-positions in 12 ms",
            "shard 3 of 8 moved to bor-1",
            "listening on 0.0.0.0:9464",
            "see https://open-meridian.dev/docs for more",
            "commit 3eeb88b5 is the base",
            "-----BEGIN CERTIFICATE----- is a public certificate",
            "",
        ] {
            assert!(matches!(mask_secrets(text), Cow::Borrowed(_)), "{text}");
        }
    }
}
