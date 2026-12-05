//! The domain messages: holdings, reference data and accounts.
//!
//! Generated from `proto/` by `make codegen`, and never edited by hand;
//! `make check-codegen` fails when `v1.rs` and the protos disagree. These are
//! the runtime's own traffic past the sidecar. What a plugin sees is the
//! sidecar's surface in meridian-schema, which carries none of them.
//!
//! And one type written by hand, [`exact::Exact`]: a `meridian.v1.Decimal` as
//! the runtime holds it. Here because every component that reads a quantity
//! has to read it the same way, and this is the crate they all share. For the
//! same reason, [`asset_class`]'s reading of an asset class from text. The
//! bounds on a value -- an account's free text, a Decimal's places and digits --
//! are the data dictionary's, generated into `meridian_pb::bounds`. And
//! [`text`], the characters a ticket's text may hold, which a plugin's
//! sidecar and the dashboard both refuse alike (W4.12, W6.21). And
//! [`setting_table`], a table setting's rows, which the dashboard and the
//! conductor check alike, cell by cell (W6.11, contract v14). And
//! [`declaration`], a version's declaration as the SDK prints it in JSON
//! ([`protojson`] for the messages registration sends), which the dashboard
//! reads from an upload and a harness's sidecar from its file alike (W8.1,
//! W4.1, contract v25).

pub mod asset_class;
pub mod attestation;
pub mod conventions;
pub mod date;
pub mod debt;
pub mod declaration;
pub mod exact;
pub mod instrument_type;
pub mod lake;
pub mod latency;
pub mod money;
pub mod protojson;
pub mod semver;
pub mod sessions;
pub mod setting_table;
pub mod template;
pub mod text;
pub mod zone;
pub mod zones;

/// The roles at the edge, which alone may own storage for their raw external
/// records (decisions/028, ruled point 1 and its amendment for `reporting`;
/// meridian-design's matrix/boundaries/roles.yaml marks the same seven, and
/// the chart says them for the launcher). Read by the sidecar and the
/// conductor, each refusing a declaration asking for storage without one.
pub const EDGE_ROLES: [&str; 7] = [
    "confirmation",
    "connectivity",
    "custody",
    "data",
    "reporting",
    "servicing",
    "settlement",
];

/// The three roles renamed at contract v20 (the product owner, 2026-10-10:
/// plans/an-agents-prepared-change-waits-for-the-person, "Three roles
/// renamed"), each old code name and the name it became. A plugin built
/// before v20 still declares the old one, and deployment data written
/// before v20 names it: each is read as the new name for one revision, and
/// the configuration store's one-time rewrite renames what it keeps, each
/// rename its own record (decisions/031).
pub const RENAMED_ROLES: [(&str, &str); 3] = [
    ("ccm", "connectivity"),
    ("dgm", "data"),
    ("match", "confirmation"),
];

/// A role's name now: the new name of one renamed at v20, any other as given.
pub fn role_now(role: &str) -> &str {
    RENAMED_ROLES
        .iter()
        .find(|(old, _)| *old == role)
        .map_or(role, |(_, new)| new)
}

/// Each of `roles` by its name now ([`role_now`]), in the same order.
pub fn roles_now(roles: &[String]) -> Vec<String> {
    roles
        .iter()
        .map(|role| role_now(role).to_string())
        .collect()
}

/// Whether the subject a message is sent for is a service account's (W9.8,
/// contract v21): its kind stamped `SUBJECT_KIND_SERVICE_ACCOUNT`, or the
/// subject a service account's `SA-` ID, or an owner sent beside it, which
/// only a service account has -- whatever its kind says. The one rule, used
/// by the book, the dashboard and the sidecar alike (the review of
/// v31a-core-1, finding 5). It is only this: a subject that is none of
/// these, its kind unset, is not a service account here, as the contract's
/// `SUBJECT_KIND_UNSPECIFIED` reads; failing closed on the unset kind
/// waits for a person kind (`SUBJECT_KIND_PERSON`, contract 31).
pub fn is_service_account(subject: &str, kind: i32, owner_subject: &str) -> bool {
    !subject.is_empty()
        && (kind == meridian_pb::v1::SubjectKind::ServiceAccount as i32
            || subject.starts_with("SA-")
            || !owner_subject.is_empty())
}

/// A count as a sentence says it, "2,190": a hold's days and a span's
/// records (contract v16), which the sidecar's refusal, the conductor's and
/// the dashboard's pages each name, and must name alike.
pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, digit) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_renamed_role_reads_as_its_new_name_and_any_other_as_given() {
        assert_eq!(super::role_now("dgm"), "data");
        assert_eq!(super::role_now("ccm"), "connectivity");
        assert_eq!(super::role_now("match"), "confirmation");
        for kept in ["data", "custody", "reporting", ""] {
            assert_eq!(super::role_now(kept), kept);
        }
        assert_eq!(
            super::roles_now(&["custody".into(), "dgm".into()]),
            vec!["custody".to_string(), "data".to_string()]
        );
        // Every edge role is a role now, none an old name.
        for role in super::EDGE_ROLES {
            assert_eq!(super::role_now(role), role);
        }
    }

    #[test]
    fn a_count_is_grouped_by_thousands() {
        assert_eq!(super::thousands(0), "0");
        assert_eq!(super::thousands(999), "999");
        assert_eq!(super::thousands(2190), "2,190");
        assert_eq!(super::thousands(1_000_000_000), "1,000,000,000");
    }
}

#[allow(clippy::all)]
pub mod v1 {
    include!("v1.rs");

    // journal.proto moved into meridian-schema at contract v30, so the
    // envelope's `MessageMeta.read_after` can name a Watermark: its package,
    // messages and numbers unchanged, generated there and referred to here.
    // Named here as before, so every reader of `meridian_domain::v1` keeps
    // its paths.
    pub use meridian_pb::v1::{ChangeCause, JournalRef, PartitionSequence, Watermark};

    // The trading instruction's value, setter level and target moved into
    // meridian-schema's sidecar.proto at contract 31, so a refusal's facts
    // can name them: package, names and numbers unchanged, named here as
    // before.
    pub use meridian_pb::v1::{SetterLevel, TradingInstructionTarget, TradingInstructionValue};
}
