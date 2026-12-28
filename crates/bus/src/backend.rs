//! What a bus backend has to provide.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use meridian_domain::v1::Envelope;
use tokio::sync::{mpsc, Notify};

#[derive(Debug, thiserror::Error)]
pub enum BusError {
    #[error("topic `{0}` is not publishable: it is empty, malformed, or a pattern")]
    NotPublishable(String),

    #[error("no handler is serving `{0}`")]
    NoHandler(String),

    #[error("call to `{topic}` timed out after {timeout_ms}ms")]
    Timeout { topic: String, timeout_ms: u64 },

    #[error("handler for `{topic}` failed: {detail}")]
    HandlerFailed { topic: String, detail: String },

    #[error("the bus is shutting down")]
    ShuttingDown,

    /// Whether the broker holds a subscription cannot be told now -- it is
    /// still being made, or the connection was made again while it was
    /// asked -- and asked again soon, it may be: not a refusal
    /// ([`Backend::subscribed`]).
    #[error("whether the broker holds its subscriptions is not known yet: {detail}")]
    Unsettled { detail: String },

    /// Held back by the sender's own gate ([`crate::Bus::gate_sends`]): a
    /// plugin shard's sidecar whose Lease has gone its renew deadline
    /// unrenewed sends nothing but its lake record writes (review c5a M1).
    #[error("`{topic}` was not sent: {why}")]
    NotSent { topic: String, why: String },

    /// A question past what the broker carries, refused before it was sent
    /// rather than lost on the way.
    #[error("a question to `{topic}` is {size} bytes, past the broker's limit of {most} bytes, and was not sent")]
    TooLarge {
        topic: String,
        size: usize,
        most: usize,
    },
}

/// How a component's refusal carries its reason code across the bus.
///
/// A handler answers with words, and where a plugin must tell its refusal
/// apart from every other, a code from the typed-operations refusal catalogue
/// beside them (meridian.v1.RefusalReason; spec/typed-sidecar-operations,
/// section 7). The code rides at the front of the handler's words, in both
/// the in-process path and the broker's refusal header, so neither path needs
/// a second channel; the sidecar takes it off and sends it beside the
/// status, and the words alone to the plugin (contract v8, open point 13 of
/// sdk-contract/the-book-holds-positions). A refusal with no code is words
/// alone, as every refusal was before.
///
/// Where the refusal names what the command left out (contract v9's
/// REFUSAL_REASON_INCOMPLETE), the fields ride with the code, each by its
/// path in the command, separated by `;`: `[refusal-reason 11
/// fields=positions[0].lots;sources] words`. A path holds no space and no
/// `;`, so neither the code's end nor a field's is ever mistaken.
const REFUSAL_REASON_PREFIX: &str = "[refusal-reason ";
const REFUSAL_FIELDS: &str = "fields=";
/// A refusal for load says when to ask again (contract v30; W4.4):
/// `[refusal-reason 32 retry=3] words`.
const REFUSAL_RETRY: &str = "retry=";
/// A refusal whose reason carries facts (contract 31's `Refusal.facts`;
/// REFUSAL_REASON_DELEGATION_REQUIRED's `connect_url`) carries them as the
/// serialised meridian.v1.RefusalFacts in hex: `[refusal-reason 47
/// facts=0a12...] words`. Hex holds no space, `;` or `]`.
const REFUSAL_FACTS: &str = "facts=";

/// A handler's refusal, carrying `reason` -- a meridian.v1.RefusalReason's
/// number, never 0 -- beside its words.
pub fn refusal(reason: i32, words: impl std::fmt::Display) -> String {
    format!("{REFUSAL_REASON_PREFIX}{reason}] {words}")
}

/// A handler's refusal naming each field the command left out, beside its
/// code and its words.
pub fn refusal_naming(reason: i32, fields: &[String], words: impl std::fmt::Display) -> String {
    if fields.is_empty() {
        return refusal(reason, words);
    }
    let named = fields.join(";");
    format!("{REFUSAL_REASON_PREFIX}{reason} {REFUSAL_FIELDS}{named}] {words}")
}

/// A handler's refusal carrying `reason` and the facts its reason carries
/// (meridian.v1.RefusalFacts), beside its words.
pub fn refusal_with_facts(
    reason: i32,
    facts: &meridian_pb::v1::RefusalFacts,
    words: impl std::fmt::Display,
) -> String {
    format!(
        "{REFUSAL_REASON_PREFIX}{reason} {REFUSAL_FACTS}{}] {words}",
        facts_hex(facts)
    )
}

fn facts_hex(facts: &meridian_pb::v1::RefusalFacts) -> String {
    use prost::Message as _;
    facts
        .encode_to_vec()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `refused` with `fields` named beside what it carries already, its facts
/// with them: for a store's refusal, whose request its service knows. As it
/// was where it carries no reason, names fields of its own or `fields` is
/// empty. They come last, as a path may end in `]`, which before a space
/// ends the code.
pub fn refusal_also_naming(refused: &str, fields: &[String]) -> String {
    let coded = refusal_parts(refused).filter(|(_, own, ..)| own.is_empty() && !fields.is_empty());
    match coded.and_then(|_| refused.split_once("] ")) {
        Some((head, words)) => format!("{head} {REFUSAL_FIELDS}{}] {words}", fields.join(";")),
        None => refused.to_string(),
    }
}

/// The facts a refusal carries, where it carries any that read.
pub fn refusal_facts(detail: &str) -> Option<meridian_pb::v1::RefusalFacts> {
    use prost::Message as _;
    let rest = detail
        .strip_prefix(REFUSAL_REASON_PREFIX)
        .or_else(|| detail.strip_prefix(REFUSAL_STATUS_PREFIX))?;
    let (head, _) = rest.split_once("] ")?;
    let hex = head
        .split(' ')
        .find_map(|part| part.strip_prefix(REFUSAL_FACTS))?;
    if hex.len() % 2 != 0 {
        return None;
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(hex.get(at..at + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    meridian_pb::v1::RefusalFacts::decode(bytes.as_slice()).ok()
}

/// A refusal for load (contract v30; the resilience spec's section 10a),
/// carrying `reason` -- REFUSAL_REASON_OVERLOADED or
/// REFUSAL_REASON_RATE_LIMITED -- and how long to wait before asking again,
/// at least a second.
pub fn refusal_retrying(
    reason: i32,
    retry_after_seconds: u32,
    words: impl std::fmt::Display,
) -> String {
    format!(
        "{REFUSAL_REASON_PREFIX}{reason} {REFUSAL_RETRY}{}] {words}",
        retry_after_seconds.max(1)
    )
}

/// A refusal with a status and how long to wait before asking again, at
/// least a second (step 3d): UNAVAILABLE where what the answer needs is not
/// there yet and will be.
pub fn refusal_status_retrying(
    status: RefusalStatus,
    retry_after_seconds: u32,
    words: impl std::fmt::Display,
) -> String {
    format!(
        "{REFUSAL_STATUS_PREFIX}{} {REFUSAL_RETRY}{}] {words}",
        status.word(),
        retry_after_seconds.max(1)
    )
}

/// [`refusal_status_retrying`] carrying `facts` beside its words: a fenced
/// writer's, until its reason is pinned (M5 5.3, the same facts on
/// "fenced").
pub fn refusal_status_with_facts(
    status: RefusalStatus,
    retry_after_seconds: u32,
    facts: &meridian_pb::v1::RefusalFacts,
    words: impl std::fmt::Display,
) -> String {
    format!(
        "{REFUSAL_STATUS_PREFIX}{} {REFUSAL_RETRY}{} {REFUSAL_FACTS}{}] {words}",
        status.word(),
        retry_after_seconds.max(1),
        facts_hex(facts)
    )
}

/// A component's refusal of a request its budget had no room for
/// (REFUSAL_REASON_OVERLOADED), with its retry-after.
pub fn overloaded(over: &meridian_budget::Overloaded) -> String {
    refusal_retrying(
        meridian_pb::v1::RefusalReason::Overloaded as i32,
        over.retry_after_seconds,
        &over.words,
    )
}

/// How long a refusal for load says to wait, in seconds; none on any other.
pub fn refusal_retry_after(detail: &str) -> Option<u32> {
    refusal_parts(detail)
        .and_then(|(_, _, retry, _)| retry)
        .or_else(|| {
            let rest = detail.strip_prefix(REFUSAL_STATUS_PREFIX)?;
            let (head, _) = rest.split_once("] ")?;
            head.split(' ')
                .find_map(|part| part.strip_prefix(REFUSAL_RETRY))
                .and_then(|seconds| seconds.parse().ok())
        })
}

/// The code, the fields, the retry-after and the words, where the detail
/// carries a code.
fn refusal_parts(detail: &str) -> Option<(i32, Vec<&str>, Option<u32>, &str)> {
    let rest = detail.strip_prefix(REFUSAL_REASON_PREFIX)?;
    let (head, words) = rest.split_once("] ")?;
    let mut said = head.split(' ');
    let number = said.next()?;
    let mut fields = Vec::new();
    let mut retry = None;
    for part in said {
        if let Some(named) = part.strip_prefix(REFUSAL_FIELDS) {
            fields.extend(named.split(';').filter(|field| !field.is_empty()));
        } else if let Some(seconds) = part.strip_prefix(REFUSAL_RETRY) {
            retry = Some(seconds.parse().ok()?);
        } else if part.strip_prefix(REFUSAL_FACTS).is_none() {
            return None;
        }
    }
    let reason: i32 = number.parse().ok()?;
    (reason > 0).then_some((reason, fields, retry, words))
}

/// A refusal's reason code and its words, where it carries one.
pub fn read_refusal(detail: &str) -> Option<(i32, &str)> {
    refusal_parts(detail).map(|(reason, _, _, words)| (reason, words))
}

/// The fields a refusal names as left out; none where it names none.
pub fn refusal_fields(detail: &str) -> Vec<String> {
    refusal_parts(detail)
        .map(|(_, fields, _, _)| fields.into_iter().map(str::to_string).collect())
        .unwrap_or_default()
}

/// How a request ended, read from its answer as it is sent, in the order
/// the observability spec's `meridian.outcome` is ruled to be read: the
/// refusal that says the outcome is not known; any other refusal, with or
/// without a reason code; a reply that states the act was recorded before;
/// any other reply; and, last, a failure that is none of these. With a
/// refusal, the reason `meridian.request.refusals` counts it by: the
/// contract's name for its code, or the unspecified reason where it carries
/// a status and no code.
pub fn outcome_of(
    refusal: Option<&str>,
    payload_type: &str,
    payload: &[u8],
) -> (meridian_telemetry::Outcome, Option<&'static str>) {
    use meridian_pb::v1::RefusalReason;
    use meridian_telemetry::Outcome;
    let Some(detail) = refusal else {
        return if states_already_recorded(payload_type, payload) {
            (Outcome::AlreadyRecorded, None)
        } else {
            (Outcome::Ok, None)
        };
    };
    if let Some((code, _)) = read_refusal(detail) {
        let reason = RefusalReason::try_from(code).unwrap_or(RefusalReason::Unspecified);
        return match reason {
            RefusalReason::OutcomeNotKnown => (Outcome::NotKnown, None),
            reason => (Outcome::Refused, Some(reason.as_str_name())),
        };
    }
    if read_refusal_status(detail).is_some() {
        return (
            Outcome::Refused,
            Some(RefusalReason::Unspecified.as_str_name()),
        );
    }
    (Outcome::Error, None)
}

/// The replies of the contract that state whether the act they answer was
/// recorded before, by their payload type: each carries `already_recorded`,
/// and [`states_already_recorded`] reads each. The tests hold the contract to
/// this list.
#[cfg(test)]
const ALREADY_RECORDED_REPLIES: [&str; 6] = [
    "meridian.v1.RecordActivityReply",
    "meridian.v1.ReResolveActivityReply",
    "meridian.v1.RecordHoldingsStatementReply",
    "meridian.v1.RecordLivenessReply",
    "meridian.v1.RecordObservationsReply",
    "meridian.v1.RecordQualityAssessmentsReply",
];

/// Whether a reply states, as it is sent, that the act it answers was
/// recorded before. Any other reply states nothing of it.
fn states_already_recorded(payload_type: &str, payload: &[u8]) -> bool {
    use meridian_domain::v1;
    fn said<M: prost::Message + Default>(payload: &[u8], already: fn(&M) -> bool) -> bool {
        M::decode(payload).is_ok_and(|reply| already(&reply))
    }
    match payload_type {
        "meridian.v1.RecordActivityReply" => {
            said::<v1::RecordActivityReply>(payload, |r| r.already_recorded)
        }
        "meridian.v1.ReResolveActivityReply" => {
            said::<v1::ReResolveActivityReply>(payload, |r| r.already_recorded)
        }
        "meridian.v1.RecordHoldingsStatementReply" => {
            said::<v1::RecordHoldingsStatementReply>(payload, |r| r.already_recorded)
        }
        "meridian.v1.RecordLivenessReply" => {
            said::<v1::RecordLivenessReply>(payload, |r| r.already_recorded)
        }
        "meridian.v1.RecordObservationsReply" => {
            said::<v1::RecordObservationsReply>(payload, |r| r.already_recorded)
        }
        "meridian.v1.RecordQualityAssessmentsReply" => {
            said::<v1::RecordQualityAssessmentsReply>(payload, |r| r.already_recorded)
        }
        _ => false,
    }
}

/// A request this process answered, recorded where its binary installed
/// telemetry: its duration by topic and [`outcome_of`] its answer as sent,
/// and a refusal by its reason. One the shed line cancelled while it ran is
/// counted as shed, and carries no outcome and no duration.
pub(crate) fn record_answer(
    topic: &str,
    asked_at: std::time::Instant,
    shed: bool,
    refusal: Option<&str>,
    payload_type: &str,
    payload: &[u8],
) {
    let Some(telemetry) = meridian_telemetry::installed() else {
        return;
    };
    if shed {
        telemetry.request_shed();
        return;
    }
    let (outcome, reason) = outcome_of(refusal, payload_type, payload);
    telemetry.request_answered(topic, outcome, asked_at.elapsed().as_secs_f64());
    if let Some(reason) = reason {
        telemetry.request_refused(reason);
    }
}

#[cfg(test)]
mod outcome_tests {
    use super::*;
    use meridian_pb::v1::RefusalReason;
    use meridian_telemetry::Outcome;

    /// What an answered request leaves in the process's telemetry: its
    /// duration by topic and outcome, a refusal by its reason; and a request
    /// the shed line cancelled, the shed count alone, with no outcome and no
    /// duration.
    #[test]
    fn a_shed_request_records_no_outcome_and_no_duration() {
        let telemetry =
            meridian_telemetry::Telemetry::start(Default::default(), "meridian-bus", "0.0.0")
                .unwrap();
        let installed = meridian_telemetry::install(telemetry)
            .unwrap_or_else(|_| panic!("telemetry is installed once"));
        let asked_at = std::time::Instant::now();
        record_answer("platform.book.query.read", asked_at, true, None, "", &[]);
        let text = installed.render().unwrap();
        assert!(text.contains("meridian_request_sheds_total{"), "{text}");
        assert!(
            !text.contains("meridian_request_duration_seconds_count"),
            "{text}"
        );
        assert!(!text.contains("meridian_outcome"), "{text}");
        let over = refusal_retrying(RefusalReason::Overloaded as i32, 3, "full");
        record_answer(
            "platform.book.query.read",
            asked_at,
            false,
            Some(&over),
            "",
            &[],
        );
        let text = installed.render().unwrap();
        assert!(
            text.contains("meridian_reason=\"REFUSAL_REASON_OVERLOADED\""),
            "{text}"
        );
        assert!(text.contains("meridian_outcome=\"refused\""), "{text}");
        assert!(
            text.contains("meridian_topic=\"platform.book.query.read\""),
            "{text}"
        );
    }

    #[test]
    fn each_answer_reads_as_its_outcome_in_the_ruled_order() {
        let not_known = refusal(RefusalReason::OutcomeNotKnown as i32, "not known");
        assert_eq!(
            outcome_of(Some(&not_known), "", &[]),
            (Outcome::NotKnown, None)
        );
        let over = refusal_retrying(RefusalReason::Overloaded as i32, 3, "full");
        assert_eq!(
            outcome_of(Some(&over), "", &[]),
            (Outcome::Refused, Some("REFUSAL_REASON_OVERLOADED"))
        );
        let left_out = refusal_naming(
            RefusalReason::Incomplete as i32,
            &["positions[0].lots".to_string()],
            "left out",
        );
        assert_eq!(
            outcome_of(Some(&left_out), "", &[]),
            (Outcome::Refused, Some("REFUSAL_REASON_INCOMPLETE"))
        );
        for status in [
            refusal_with_status(RefusalStatus::InvalidArgument, &["quantity".into()], "bad"),
            refusal_status_retrying(RefusalStatus::Unavailable, 5, "not yet"),
            not_served("ReadX"),
        ] {
            assert_eq!(
                outcome_of(Some(&status), "", &[]),
                (Outcome::Refused, Some("REFUSAL_REASON_UNSPECIFIED")),
                "{status}"
            );
        }
        // A handler that failed with no refusal: its words alone, or a panic.
        for failed in [
            "the store could not be reached",
            "handler panicked: boom",
            "",
        ] {
            assert_eq!(outcome_of(Some(failed), "", &[]), (Outcome::Error, None));
        }
        assert_eq!(
            outcome_of(None, "meridian.v1.ListX", &[]),
            (Outcome::Ok, None)
        );
    }

    #[test]
    fn a_reply_that_states_it_was_recorded_before_is_already_recorded() {
        use meridian_domain::v1;
        fn reply<M: prost::Message>(m: M) -> Vec<u8> {
            m.encode_to_vec()
        }
        let again: [(&str, Vec<u8>); 6] = [
            (
                ALREADY_RECORDED_REPLIES[0],
                reply(v1::RecordActivityReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
            (
                ALREADY_RECORDED_REPLIES[1],
                reply(v1::ReResolveActivityReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
            (
                ALREADY_RECORDED_REPLIES[2],
                reply(v1::RecordHoldingsStatementReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
            (
                ALREADY_RECORDED_REPLIES[3],
                reply(v1::RecordLivenessReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
            (
                ALREADY_RECORDED_REPLIES[4],
                reply(v1::RecordObservationsReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
            (
                ALREADY_RECORDED_REPLIES[5],
                reply(v1::RecordQualityAssessmentsReply {
                    already_recorded: true,
                    ..Default::default()
                }),
            ),
        ];
        for (payload_type, payload) in &again {
            assert_eq!(
                outcome_of(None, payload_type, payload),
                (Outcome::AlreadyRecorded, None),
                "{payload_type}"
            );
            // The same bytes under another type, or a first recording, are ok.
            assert_eq!(
                outcome_of(None, "meridian.v1.ListX", payload).0,
                Outcome::Ok
            );
            assert_eq!(outcome_of(None, payload_type, &[]).0, Outcome::Ok);
        }
    }

    /// Every reply of the contract that carries `already_recorded` is read
    /// for it: a reply that gains the field is listed, or this fails.
    #[test]
    fn every_reply_carrying_already_recorded_is_read() {
        // The contract's own descriptors, vendored with the chart: each
        // message, the name of each of its fields and the field's type.
        #[derive(Clone, PartialEq, prost::Message)]
        struct Files {
            #[prost(message, repeated, tag = "1")]
            file: Vec<File>,
        }
        #[derive(Clone, PartialEq, prost::Message)]
        struct File {
            #[prost(string, tag = "2")]
            package: String,
            #[prost(message, repeated, tag = "4")]
            message_type: Vec<Message>,
        }
        #[derive(Clone, PartialEq, prost::Message)]
        struct Message {
            #[prost(string, tag = "1")]
            name: String,
            #[prost(message, repeated, tag = "2")]
            field: Vec<Field>,
        }
        #[derive(Clone, PartialEq, prost::Message)]
        struct Field {
            #[prost(string, tag = "1")]
            name: String,
            #[prost(int32, tag = "5")]
            kind: i32,
        }
        const BOOL: i32 = 8;
        let descriptors = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../deploy/contract/descriptors.binpb");
        let files =
            <Files as prost::Message>::decode(&*std::fs::read(descriptors).unwrap()).unwrap();
        let mut carrying: Vec<String> = files
            .file
            .iter()
            // The components' contract; a plugin's own results are its
            // sidecar's answers, never a reply this bus sends.
            .filter(|file| file.package == "meridian.v1")
            .flat_map(|file| {
                file.message_type
                    .iter()
                    .filter(|message| {
                        message
                            .field
                            .iter()
                            .any(|field| field.name == "already_recorded" && field.kind == BOOL)
                    })
                    .map(move |message| format!("{}.{}", file.package, message.name))
            })
            .collect();
        assert!(
            !carrying.is_empty(),
            "the descriptors name no reply that states it"
        );
        carrying.sort();
        let mut listed: Vec<String> = ALREADY_RECORDED_REPLIES
            .iter()
            .map(|s| s.to_string())
            .collect();
        listed.sort();
        assert_eq!(carrying, listed);
    }
}

/// A component's refusal that carries no reason code but a status of its own
/// (contract v22): a command a component reads as malformed, naming each
/// field (`INVALID_ARGUMENT`), or one whose record's account is outside the
/// write scope the sidecar stamped (`PERMISSION_DENIED`, W4.9; the
/// order-path plan's protos, point 8), or a record the component does not
/// hold for its caller (`NOT_FOUND`: an analytics job's answer no longer
/// held, or another instance's). The sidecar sends the status beside
/// a refusal with no code and the fields named, as it sends its own.
/// Carried at the front of the words, as a reason code is:
/// `[refusal-status invalid-argument fields=quantity;cash_quantity] words`.
const REFUSAL_STATUS_PREFIX: &str = "[refusal-status ";

/// The status a [`refusal_with_status`] asks the sidecar to send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalStatus {
    InvalidArgument,
    PermissionDenied,
    NotFound,
    /// Contract v29 (616): a well-formed act that cannot proceed as the
    /// deployment stands -- an install of a withdrawn pack, an update whose
    /// member's source registry is not taken -- naming what is missing.
    FailedPrecondition,
    /// Contract v30 (W4.4; the resilience spec's section 5, ruled
    /// 2026-11-10): a read whose `read_after` the store cannot reach -- its
    /// writer still behind it at its bound, after a database failover that
    /// lost acknowledged rows -- refused with no reason code, which the caller
    /// may ask again.
    Unavailable,
    /// Contract 31 (F-P6; the P31 plan, ruled 2026-11-30): an operation the
    /// contract carries whose build is v32's, answered by a handler of its
    /// own rather than by nothing serving it, with no reason code until v32
    /// ([`not_served`]).
    Unimplemented,
}

impl RefusalStatus {
    fn word(self) -> &'static str {
        match self {
            RefusalStatus::InvalidArgument => "invalid-argument",
            RefusalStatus::PermissionDenied => "permission-denied",
            RefusalStatus::NotFound => "not-found",
            RefusalStatus::FailedPrecondition => "failed-precondition",
            RefusalStatus::Unavailable => "unavailable",
            RefusalStatus::Unimplemented => "unimplemented",
        }
    }
}

/// The answer to an operation of the contract its component does not serve
/// yet (contract 31, F-P6): `UNIMPLEMENTED`, naming the operation, no reason
/// code. [`crate::Bus::serve_not_yet`] registers it as the operation's handler.
pub fn not_served(operation: &str) -> String {
    refusal_with_status(
        RefusalStatus::Unimplemented,
        &[],
        format!("{operation} is not served yet"),
    )
}

/// A handler's refusal with a status and no reason code, naming each field
/// the command got wrong, where it names any.
pub fn refusal_with_status(
    status: RefusalStatus,
    fields: &[String],
    words: impl std::fmt::Display,
) -> String {
    if fields.is_empty() {
        return format!("{REFUSAL_STATUS_PREFIX}{}] {words}", status.word());
    }
    format!(
        "{REFUSAL_STATUS_PREFIX}{} {REFUSAL_FIELDS}{}] {words}",
        status.word(),
        fields.join(";")
    )
}

/// The status, the fields and the words, where the detail carries a status.
pub fn read_refusal_status(detail: &str) -> Option<(RefusalStatus, Vec<String>, &str)> {
    let rest = detail.strip_prefix(REFUSAL_STATUS_PREFIX)?;
    let (head, words) = rest.split_once("] ")?;
    let mut parts = head.split(' ');
    let word = parts.next()?;
    let mut fields = Vec::new();
    for part in parts {
        if let Some(named) = part.strip_prefix(REFUSAL_FIELDS) {
            fields.extend(
                named
                    .split(';')
                    .filter(|field| !field.is_empty())
                    .map(str::to_string),
            );
        } else if part.strip_prefix(REFUSAL_RETRY).is_none()
            && part.strip_prefix(REFUSAL_FACTS).is_none()
        {
            return None;
        }
    }
    let status = match word {
        "invalid-argument" => RefusalStatus::InvalidArgument,
        "permission-denied" => RefusalStatus::PermissionDenied,
        "not-found" => RefusalStatus::NotFound,
        "failed-precondition" => RefusalStatus::FailedPrecondition,
        "unavailable" => RefusalStatus::Unavailable,
        "unimplemented" => RefusalStatus::Unimplemented,
        _ => return None,
    };
    Some((status, fields, words))
}

#[cfg(test)]
mod refusal_status_tests {
    use super::*;

    #[test]
    fn a_refusals_facts_read_back_beside_its_code_and_words() {
        use meridian_pb::v1::{refusal_facts::Kind, DelegationRequiredFacts, RefusalFacts};
        let facts = RefusalFacts {
            kind: Some(Kind::DelegationRequired(DelegationRequiredFacts {
                connect_url: "/oauth/authorize?client_id=mdc_agent.desk-1".into(),
            })),
        };
        let said = refusal_with_facts(47, &facts, "connect the agent first");
        assert_eq!(read_refusal(&said), Some((47, "connect the agent first")));
        assert_eq!(refusal_facts(&said), Some(facts));
        assert!(refusal_fields(&said).is_empty());
        assert_eq!(refusal_facts(&refusal(47, "none")), None);
        // And beside the fields its service names, once.
        let named = refusal_also_naming(&said, &["agents[1]".into()]);
        assert_eq!(read_refusal(&named), read_refusal(&said));
        assert_eq!(refusal_facts(&named), refusal_facts(&said));
        assert_eq!(refusal_fields(&named), ["agents[1]"]);
        assert_eq!(refusal_also_naming(&named, &["other".into()]), named);
        assert_eq!(refusal_also_naming(&said, &[]), said);
        assert_eq!(
            refusal_also_naming("no code] of", &["a".into()]),
            "no code] of"
        );
        let bare = refusal_also_naming(&refusal(47, "x"), &["a".into()]);
        assert_eq!(bare, refusal_naming(47, &["a".into()], "x"));
    }

    #[test]
    fn a_status_and_its_fields_read_back_and_are_never_a_reason_code() {
        let said = refusal_with_status(
            RefusalStatus::InvalidArgument,
            &["quantity".into(), "cash_quantity".into()],
            "an order states exactly one",
        );
        let (status, fields, words) = read_refusal_status(&said).unwrap();
        assert_eq!(status, RefusalStatus::InvalidArgument);
        assert_eq!(fields, vec!["quantity", "cash_quantity"]);
        assert_eq!(words, "an order states exactly one");
        assert!(read_refusal(&said).is_none());
        let denied = refusal_with_status(RefusalStatus::PermissionDenied, &[], "outside");
        assert_eq!(
            read_refusal_status(&denied).map(|(status, fields, _)| (status, fields.len())),
            Some((RefusalStatus::PermissionDenied, 0))
        );
        let gone = refusal_with_status(RefusalStatus::NotFound, &["job_id".into()], "not held");
        assert_eq!(
            read_refusal_status(&gone).map(|(status, fields, _)| (status, fields)),
            Some((RefusalStatus::NotFound, vec!["job_id".to_string()]))
        );
        let stands = refusal_with_status(
            RefusalStatus::FailedPrecondition,
            &["pack".into()],
            "withdrawn",
        );
        assert_eq!(
            read_refusal_status(&stands).map(|(status, fields, _)| (status, fields)),
            Some((RefusalStatus::FailedPrecondition, vec!["pack".to_string()]))
        );
        assert!(read_refusal_status("[refusal-reason 21] words").is_none());
        // Step 3d: a status with a retry-after, at least a second.
        let later = refusal_status_retrying(RefusalStatus::Unavailable, 5, "not placed yet");
        assert_eq!(
            read_refusal_status(&later).map(|(status, fields, words)| (
                status,
                fields.len(),
                words
            )),
            Some((RefusalStatus::Unavailable, 0, "not placed yet"))
        );
        assert_eq!(refusal_retry_after(&later), Some(5));
        let soon = refusal_status_retrying(RefusalStatus::Unavailable, 0, "now");
        assert_eq!(refusal_retry_after(&soon), Some(1));
        assert!(read_refusal(&later).is_none(), "never a reason code");
    }

    #[test]
    fn a_refusal_for_load_carries_its_retry_after_beside_its_code_and_words() {
        let over = meridian_budget::Overloaded {
            retry_after_seconds: 3,
            words: "overloaded: list-statistics".into(),
        };
        let said = overloaded(&over);
        assert_eq!(
            read_refusal(&said),
            Some((
                meridian_pb::v1::RefusalReason::Overloaded as i32,
                "overloaded: list-statistics"
            ))
        );
        assert_eq!(refusal_retry_after(&said), Some(3));
        assert!(refusal_fields(&said).is_empty());
        let limited = refusal_retrying(33, 0, "past its share");
        assert_eq!(refusal_retry_after(&limited), Some(1), "at least a second");
        // Every refusal before carries none, and reads as before.
        let incomplete = refusal_naming(11, &["positions[0].lots".into()], "left out");
        assert_eq!(refusal_retry_after(&incomplete), None);
        assert_eq!(refusal_fields(&incomplete), vec!["positions[0].lots"]);
        assert_eq!(read_refusal("[refusal-reason 11 nonsense] words"), None);
    }
}

/// One message delivered to a subscriber.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub envelope: Envelope,

    /// Position of this message in its topic's sequence, starting at 1.
    ///
    /// Per topic rather than global: a global counter would make every publish
    /// contend on one atomic, and no consumer has a use for a total order
    /// across unrelated topics.
    pub sequence: u64,
}

/// How many messages one subscription has lost.
///
/// A handle rather than a number, so whoever forwards a subscription's
/// deliveries -- a sidecar handing them to its plugin -- can keep reading the
/// count after the subscription itself has become a stream. A count that has
/// risen since it was last read is a loss the subscriber did not see happen,
/// and the only way it can find out.
#[derive(Debug, Clone, Default)]
pub struct DropCount(Arc<AtomicU64>);

impl DropCount {
    /// Messages lost so far.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    pub(crate) fn add(&self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }

    /// The same count, held without keeping it alive: a backend counting a
    /// loss on every live subscription at once holds each this way.
    pub(crate) fn weak(&self) -> std::sync::Weak<AtomicU64> {
        Arc::downgrade(&self.0)
    }
}

/// A live subscription. Dropping it unsubscribes.
pub struct Subscription {
    pub(crate) rx: mpsc::Receiver<Delivery>,
    pub(crate) pattern: String,
    pub(crate) dropped: DropCount,
}

impl Subscription {
    pub(crate) fn new(rx: mpsc::Receiver<Delivery>, pattern: &str, dropped: DropCount) -> Self {
        Self {
            rx,
            pattern: pattern.to_string(),
            dropped,
        }
    }

    /// The next message, or `None` once the bus has shut down.
    pub async fn recv(&mut self) -> Option<Delivery> {
        self.rx.recv().await
    }

    /// The next delivery already queued, without waiting; None when nothing
    /// is.
    pub fn try_recv(&mut self) -> Option<Delivery> {
        self.rx.try_recv().ok()
    }

    pub fn pattern(&self) -> &str {
        &self.pattern
    }

    /// Messages this subscription has lost: its queue was full when they
    /// arrived, or they were not envelopes. Every backend counts the same way.
    pub fn dropped(&self) -> u64 {
        self.dropped.get()
    }

    /// The same count, as a handle that outlives [`Subscription::into_stream`].
    pub fn drop_count(&self) -> DropCount {
        self.dropped.clone()
    }

    /// Consume this subscription as a stream.
    ///
    /// Exists so a transport can hand deliveries straight to its client
    /// without reaching into the channel, which would make the channel type
    /// part of this crate's public surface.
    pub fn into_stream(self) -> tokio_stream::wrappers::ReceiverStream<Delivery> {
        tokio_stream::wrappers::ReceiverStream::new(self.rx)
    }
}

impl std::fmt::Debug for Subscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Subscription")
            .field("pattern", &self.pattern)
            .field("dropped", &self.dropped.get())
            .finish()
    }
}

/// What a handler answers a call with: a payload type and bytes, or why not.
pub type HandlerReply = std::result::Result<(String, Vec<u8>), String>;

/// A registered answer to one topic.
pub type Handler = std::sync::Arc<dyn Fn(Envelope) -> HandlerReply + Send + Sync>;

/// Where a request is to be handed before it is admitted here (step 3d;
/// section 6.7): the internal topic and the writer group that owns the
/// write, where it is another group's; none where it is this member's to
/// answer, or the request says nothing of its owner, or this member
/// refuses from here ([`crate::Bus::refuse_from_here`]).
#[derive(Clone)]
pub struct PreRoute {
    owner: OwnerOf,
    refusing: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

/// A request's owner, decided from it: the internal topic and the group.
type OwnerOf = std::sync::Arc<dyn Fn(&Envelope) -> Option<(String, u32)> + Send + Sync>;

impl PreRoute {
    /// `owner` decides a request's owner; `refusing` is set once this
    /// member refuses from here.
    pub fn new(
        owner: impl Fn(&Envelope) -> Option<(String, u32)> + Send + Sync + 'static,
        refusing: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            owner: std::sync::Arc::new(owner),
            refusing,
        }
    }

    /// The internal topic and the owning group, where the request is
    /// another group's to write and this member still passes writes on.
    /// It may read the owner's record, and blocks.
    pub fn owner(&self, envelope: &Envelope) -> Option<(String, u32)> {
        if self.refuses() {
            return None;
        }
        (self.owner)(envelope)
    }

    /// Whether this member refuses from here: nothing passed on by the
    /// owners it last read, looked at again just before the request is
    /// passed (ruled 2026-11-18, item 120; review-c5n5 F2), a fence that
    /// landed while its owner was decided included.
    pub fn refuses(&self) -> bool {
        self.refusing.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A future a backend returns, boxed so the trait stays object-safe.
///
/// Only the call path pays for this. `publish` and `subscribe` stay
/// synchronous, which is the whole reason this trait is not async.
pub type Answer<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Envelope, BusError>> + Send + 'a>>;

/// What [`Backend::subscribed`] returns, boxed as [`Answer`] is.
/// What a member leaves to its group's other members ([`Backend::withdraw`]).
#[derive(Clone)]
pub struct Withdrawn {
    /// The topics it no longer offers.
    pub topics: Arc<dyn Fn(&str) -> bool + Send + Sync>,
    /// Whether its shared subscriptions end too: the work each message
    /// brings is then another member's.
    pub shared_work: bool,
}

pub type Settled<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), BusError>> + Send + 'a>>;

/// How many delivered requests are not answered ([`Backend::answered`]).
pub type Unanswered<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = usize> + Send + 'a>>;

/// What a server of the broker has refused a member of one topic, on the
/// connection the member has now ([`Backend::refused`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Refusals {
    /// The connection counted on, by the client's count of those it has
    /// made: a refusal said on another is not in these counts.
    pub connection: u64,
    /// The refusals of the member's subscription to the topic.
    pub subscriptions: u64,
    /// The refusals of a publish to the topic, one for each time a server
    /// said it: a request refused again is counted again.
    pub publishes: u64,
    /// Whether the member has no connection now: the one counted on was
    /// lost and the next is not made yet. Nothing is refused on none, and
    /// nothing is taken either.
    pub lost: bool,
    /// Whether a server has refused the member's login since the connection
    /// counted on was lost, none made since. One server's word at one
    /// moment, never a verdict: [`Backend::login_refused`] asks each.
    pub login: bool,
}

/// What the broker's servers answer a member's login, each asked at once
/// ([`Backend::login_refused`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoginAnswer {
    /// At least one answered, and every one that answered refused it.
    Refused,
    /// One took it, or answered something other than a refusal of it.
    NotRefused,
    /// None answered: down, not found or not heard in time. No verdict.
    NoAnswer,
}

/// The answer of [`Backend::login_refused`].
pub type LoginAsked<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = LoginAnswer> + Send + 'a>>;

/// A transport the bus can route onto.
///
/// Deliberately narrow. Everything above this trait -- routing rules,
/// correlation, request-reply -- is backend-independent, so a second backend
/// implements transport and inherits the rest.
pub trait Backend: Send + Sync {
    /// The bytes one message may be at most: an answer that grows with a
    /// deployment's data is paged to it. The broker's own default, 1 MiB,
    /// where the backend knows of no other.
    fn payload_most(&self) -> usize {
        1024 * 1024
    }

    /// Deliver to every matching subscriber. Returns the topic sequence.
    ///
    /// Never blocks on a slow subscriber: a full queue drops the message for
    /// that subscriber alone.
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError>;

    /// Subscribe to a topic pattern, every subscriber hearing every message
    /// (contract v25: "every subscriber"). See [`crate::topic`] for the
    /// grammar.
    fn subscribe(&self, pattern: &str) -> Subscription;

    /// Subscribe as one of a group (contract v25; Q15; kernel/the-bus-has-no-
    /// queue-groups): each message reaches one member of `group` -- one copy
    /// of a component sharing the work with its others -- and every other
    /// group and plain subscriber as usual. At most once, as everything on
    /// this bus: a member that dies mid-work loses that message.
    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription;

    /// Ask a question of whoever serves this topic, wherever they are.
    ///
    /// Defaulted to "nobody serves this", so a backend that carries only
    /// publish and subscribe is still a backend, and the router's in-process
    /// path is unchanged.
    ///
    /// The distinction between nobody serving and nobody answering in time is
    /// the caller's whole diagnosis, so a backend must keep the two apart
    /// rather than reporting whichever its client reports.
    fn request<'a>(
        &'a self,
        topic: &'a str,
        _envelope: Envelope,
        _timeout: Duration,
    ) -> Answer<'a> {
        Box::pin(async move { Err(BusError::NoHandler(topic.to_string())) })
    }

    /// Ask whoever serves `topic` for the owner segment `owner` (M5 4.2):
    /// `g<n>`, `r<n>` or `any`. Defaulted to an unaddressed ask: a backend
    /// with no wire has one member of everything.
    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        let _ = owner;
        self.request(topic, envelope, timeout)
    }

    /// Offer `topic` to requests addressed `owner` alone (M5 4.2), one
    /// member of the queue group `group` and `owner` taking each, until
    /// [`Backend::leave_owner`]. Defaulted to nothing: an in-process
    /// backend's router already answers every owner.
    fn serve_owner(&self, topic: &str, group: &str, owner: &str, handler: Handler) {
        let _ = (topic, group, owner, handler);
    }

    /// Stop offering every topic served to `owner`, before what was
    /// delivered is answered (M5 5.5, the drain).
    fn leave_owner(&self, owner: &str) {
        let _ = owner;
    }

    /// Wait, `at_most`, for every request delivered here so far to be
    /// answered, its answer handed to the broker: those of the topics told
    /// to leave ([`Backend::leave_owner`]) up to the broker's hearing of it.
    /// How many are not answered by then. Defaulted to none: an in-process
    /// backend delivers nothing from elsewhere.
    fn answered(&self, at_most: Duration) -> Unanswered<'_> {
        let _ = at_most;
        Box::pin(std::future::ready(0))
    }

    /// Send as `sender` from now on (M5 4.1): the sender segment of every
    /// request. Defaulted to nothing: a backend with no wire names none.
    fn send_as(&self, sender: &str) {
        let _ = sender;
    }

    /// Keep time by `clock` from now on: the bus's, which it is given when
    /// the bus is made. A backend that checks the requests it delivers
    /// logs what it drops by it (M5 3.4). Defaulted to nothing: a backend
    /// with no wire checks none.
    fn keep_time_by(&self, clock: Arc<dyn meridian_clock::Clock>) {
        let _ = clock;
    }

    // INTERIM(v32): the lake's hand-on of a write of rows asks one writer group by its header, and serves one, until A2 (v32.2) has each write's asker address its owners.
    /// Ask writer group `group` of whoever serves `topic` (step 3d; the
    /// resilience spec's section 6.7): a write handed to its partition's
    /// owner. Defaulted to an unaddressed ask: a backend with one member of
    /// everything has one group.
    fn request_to_group<'a>(
        &'a self,
        topic: &'a str,
        envelope: Envelope,
        timeout: Duration,
        group: u32,
    ) -> Answer<'a> {
        let _ = group;
        self.request(topic, envelope, timeout)
    }

    /// Offer `topic` to writer group `group`'s callers alone, one member of
    /// `queue` taking each: a request addressed to another group is left
    /// unanswered, for that group's member.
    fn serve_group(&self, topic: &str, queue: &str, group: u32, handler: Handler) {
        let _ = group;
        self.serve(topic, queue, handler);
    }

    /// Offer this topic's answer to callers in other processes.
    ///
    /// Defaulted to nothing, because an in-process backend has nowhere else to
    /// offer it to: the router already holds the handler and answers locally.
    ///
    /// From contract v25 every copy of a component offering a topic shares
    /// it as one `group` (the component's name), so each request is answered
    /// once, not once per copy with all but the first answer thrown away.
    fn serve(&self, _topic: &str, _group: &str, _handler: Handler) {}

    /// [`Backend::serve`], each request first offered to `route`: one it
    /// names another writer group's is passed to that group on the internal
    /// topic as it came, its caller's reply address kept, so the owner
    /// answers the caller itself -- never admitted here, never waited on
    /// here (step 3d). Defaulted to serving alone: an in-process backend's
    /// router hands it on in its handler.
    fn serve_routed(&self, topic: &str, group: &str, handler: Handler, route: PreRoute) {
        let _ = route;
        self.serve(topic, group, handler);
    }

    /// The same, and signal once an answer has actually reached the broker.
    ///
    /// For a component that replies and then stops. Returning from a handler
    /// says the answer was composed, not that it was sent, and a process that
    /// exits on the strength of the first takes the answer with it.
    ///
    /// Defaulted to permitting immediately, because a backend with no wire
    /// cannot hold an answer in flight: the router answered from its own map
    /// before this was ever reached, so there is nothing left to wait for and
    /// a caller that waited would wait forever.
    fn serve_delivered(&self, topic: &str, group: &str, handler: Handler, delivered: Arc<Notify>) {
        self.serve(topic, group, handler);
        delivered.notify_one();
    }

    /// Every `serve` and `subscribe` asked of this backend so far in force
    /// where its messages are routed: what a component waits for before it
    /// says it serves (step 3d, stage T: a pod ready before the broker held
    /// its subscriptions left its topics served by nobody).
    ///
    /// Defaulted to at once: a backend with no wire holds a subscription
    /// from the moment it is asked for.
    fn subscribed(&self) -> Settled<'_> {
        Box::pin(async { Ok(()) })
    }

    /// As [`Backend::subscribed`], with what the broker refused judged
    /// against `topic`'s subscription alone: whether a subscription the
    /// caller watches is held, whatever became of the others. Defaulted to
    /// [`Backend::subscribed`]: a backend that cannot tell its
    /// subscriptions apart judges every one.
    fn subscribed_to<'a>(&'a self, topic: &'a str) -> Settled<'a> {
        let _ = topic;
        self.subscribed()
    }

    /// What a server of the broker has refused this member of `topic` on
    /// the connection it has now ([`Refusals`]): read from a count the
    /// backend already keeps, with no round trip. A broker that is down or
    /// restarting refuses nothing: the count is of the connection, and
    /// begins again with the next.
    ///
    /// Defaulted to nothing refused, on connection 0: a backend with no
    /// wire has no server to refuse it.
    fn refused(&self, topic: &str) -> Refusals {
        let _ = topic;
        Refusals::default()
    }

    /// Give up the connection to the broker and make it again: at a
    /// broker of several servers, maybe at another, which may take what
    /// this one refuses (M2 4.1.2). Every subscription is sent again on
    /// the connection made, and what [`Backend::refused`] counts begins
    /// again with it. Returns once the connection is given up, not once
    /// the next is made: [`Refusals::connection`] says when it is.
    ///
    /// Defaulted to nothing: a backend with no wire has no connection.
    fn reconnect(&self) -> Settled<'_> {
        Box::pin(async { Ok(()) })
    }

    /// Every server of the broker this member knows asked at once whether it
    /// takes the member's login, each on a connection of its own dropped as
    /// it is made: one round, on purpose (M2 4.1.2). The connection the
    /// member has, or is making again, is not touched.
    ///
    /// Defaulted to no verdict: a backend with no wire has no server.
    fn login_refused(&self) -> LoginAsked<'_> {
        Box::pin(async { LoginAnswer::NoAnswer })
    }

    /// Leave what `what` names, from now on (step 3d, stage T's review,
    /// finding 3): each topic offered that it names is no longer offered
    /// here -- another member of its queue group is asked instead, and
    /// what had already arrived is still answered -- and, where it says
    /// so, every shared subscription is ended. What a writer does when it
    /// is told to stop and serves on beside its replacement.
    ///
    /// Defaulted to nothing: a backend with no wire has no other member to
    /// leave a topic to.
    fn withdraw(&self, what: Withdrawn) {
        let _ = what;
    }

    /// Messages dropped across every subscription on this backend: a
    /// subscriber's queue was full, or what arrived was not an envelope. Each
    /// subscription's own share is [`Subscription::dropped`].
    ///
    /// Exposed because at-most-once delivery is only defensible if the losses
    /// are observable. A silent drop is indistinguishable from a message that
    /// was never sent.
    fn dropped(&self) -> u64;
}

#[cfg(test)]
mod refusal_tests {
    use super::*;

    #[test]
    fn a_refusal_carries_its_code_beside_its_words() {
        let said = refusal(4, "ACC-1 has an opening balance standing");
        assert_eq!(
            read_refusal(&said),
            Some((4, "ACC-1 has an opening balance standing"))
        );
    }

    #[test]
    fn a_refusal_names_the_fields_it_left_out() {
        let fields = vec!["positions[0].lots".to_string(), "sources".to_string()];
        let said = refusal_naming(11, &fields, "the opening balance is incomplete");
        assert_eq!(
            read_refusal(&said),
            Some((11, "the opening balance is incomplete"))
        );
        assert_eq!(refusal_fields(&said), fields);
        // A refusal naming none reads as v8's did.
        assert_eq!(refusal_naming(4, &[], "standing"), refusal(4, "standing"));
        assert!(refusal_fields(&refusal(4, "standing")).is_empty());
        assert!(refusal_fields("no statement STMT-1").is_empty());
    }

    #[test]
    fn words_alone_carry_no_code() {
        assert_eq!(read_refusal("no statement STMT-1"), None);
        // Nor does a code of 0, the unspecified reason, or one not a number.
        assert_eq!(read_refusal("[refusal-reason 0] nothing"), None);
        assert_eq!(read_refusal("[refusal-reason four] nothing"), None);
    }
}
