//! The conservation check (M8 4.3, *candidate* `conservation check`; spec
//! the-books-posting-rules, decisions 17 and 35): every entry that moves
//! value between accounts, taken with its clearing lines, sums to zero per
//! (instrument, bucket, value date), in quantity. Nothing is summed in value.
//!
//! - **At decide** (rule 1, [`balanced`]): an entry carrying clearing lines
//!   (a booking and its children), and a sleeve cross, is refused
//!   REFUSAL_REASON_ENTRY_UNBALANCED (FAILED_PRECONDITION, never re-sent)
//!   when its sum is not zero; nothing is recorded but an `IntegrityFinding`
//!   ([`kept_if_unbalanced`]), which reaches `~control` by the records the
//!   control journal owes. In v32 only the book builds these lines, so a
//!   refusal here is a book defect. Sources of value from outside (fills,
//!   charges, income, opening balances, adjustments, custody) are exempt
//!   until v36 gives them contras.
//! - **Across partitions, on a schedule** (rule 3): next.
//!
//! Every finding is a record; nothing is repaired.

use std::collections::BTreeMap;

use meridian_changes::integrity::Finding;
use meridian_domain::exact::Exact;
use meridian_domain::v1::{IntegrityCheck, MovementLine};
use meridian_pb::v1::RefusalReason;

use crate::book::Book;
use crate::journal::Body;
use crate::store::{Result, Store, StoreError};

/// How a conservation finding's words begin, so the control journal records
/// it as `INTEGRITY_CHECK_CONSERVATION` ([`check_of`]).
pub const FOUND: &str = "conservation: ";

/// What a line is summed under: its instrument, bucket and value date.
pub type Leg = (String, i32, String);

/// The sleeve cross's entry kind: two sides of one account, checked too
/// (M8 4.3 rule 1's list).
const SLEEVE_CROSSED: &str = "sleeve-crossed";

/// The check that found it: a conservation finding's, or the journal
/// chain's (every other finding the book keeps).
pub fn check_of(what: &str) -> IntegrityCheck {
    if what.starts_with(FOUND) {
        IntegrityCheck::Conservation
    } else {
        IntegrityCheck::JournalChain
    }
}

/// `lines` summed per (instrument, bucket, value date), added to `sums`.
pub fn add_up(sums: &mut BTreeMap<Leg, Exact>, lines: &[MovementLine]) -> Result<()> {
    for line in lines {
        let Some(quantity) = line.quantity.as_ref() else {
            continue;
        };
        let quantity = Exact::from_wire(quantity)
            .map_err(|failed| StoreError::Unavailable(format!("a line's quantity: {failed}")))?;
        let leg = (
            line.instrument_id.clone(),
            line.bucket,
            line.value_date.clone(),
        );
        let held = sums.entry(leg).or_default();
        *held = crate::numbers::add("conservation", *held, quantity)?;
    }
    Ok(())
}

/// Whether rule 1 applies to an entry: it carries clearing lines, or it is
/// a sleeve cross.
pub fn applies(kind: &str, body: &Body) -> bool {
    !body.clearing.is_empty() || kind == SLEEVE_CROSSED
}

/// The first (instrument, bucket, value date) an entry's lines and clearing
/// lines do not sum to zero on, and its sum; `None` where it balances or
/// rule 1 does not apply.
pub fn unbalanced(kind: &str, body: &Body) -> Result<Option<(Leg, Exact)>> {
    if !applies(kind, body) {
        return Ok(None);
    }
    let mut sums = BTreeMap::new();
    add_up(&mut sums, &body.lines)?;
    add_up(&mut sums, &body.clearing)?;
    Ok(sums.into_iter().find(|(_, sum)| !sum.is_zero()))
}

/// Rule 1, at decide: an entry of `kind` with `body`, about to be numbered
/// after `head` in `book`'s partition, refused ENTRY_UNBALANCED where it
/// does not sum to zero. The words name the entry's place, which
/// [`kept_if_unbalanced`] keeps as the finding.
pub(crate) fn balanced(book: &Book, head: u64, kind: &str, body: &Body) -> Result<()> {
    #[cfg(test)]
    let planted = planted(&book.account_id, body);
    #[cfg(test)]
    let body = planted.as_ref().unwrap_or(body);
    let Some(((instrument, bucket, value_date), sum)) = unbalanced(kind, body)? else {
        return Ok(());
    };
    Err(StoreError::refused(
        RefusalReason::EntryUnbalanced,
        format!(
            "the {kind} entry for account {} does not balance: {instrument} in bucket {bucket} \
             for value date {value_date:?} sums to {sum} with its clearing lines, at sequence {} \
             of partition {}; nothing was recorded, and the book keeps an integrity finding",
            book.account_id,
            head + 1,
            book.partition
        ),
    ))
}

/// Where an act was decided: its partition and the head it decided after,
/// as the decision last saw them.
pub(crate) type DecidedAt = Option<(String, u64)>;

/// After an act: where its entry was refused ENTRY_UNBALANCED, an
/// `IntegrityFinding` kept beside the journal at the sequence the entry
/// would have taken, for the control journal to record (rule 1). A finding
/// that cannot be kept is said loudly in the log, never dropped silently.
pub(crate) fn kept_if_unbalanced<T>(
    store: &dyn Store,
    at: &DecidedAt,
    acted: &Result<T>,
    now_ns: i64,
) {
    let Err(StoreError::Refused {
        reason: RefusalReason::EntryUnbalanced,
        words,
        ..
    }) = acted
    else {
        return;
    };
    let (partition, head) = at.clone().unwrap_or_default();
    let finding = Finding {
        partition,
        sequence: head + 1,
        committed_at_ns: now_ns,
        what: format!("{FOUND}{words}"),
    };
    tracing::error!(
        partition = finding.partition,
        sequence = finding.sequence,
        "integrity finding: {}",
        finding.what
    );
    if let Err(failed) = store.keep_finding(&finding, now_ns) {
        tracing::error!(%failed, "the conservation finding above could not be kept");
    }
}

/// A test's planted one-sided line (T11): the next entry carrying clearing
/// lines in a named account loses its last clearing line, as a defect
/// building them would.
#[cfg(test)]
static PLANTED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Plant one one-sided clearing line in `account`'s next clearing entry.
#[cfg(test)]
pub(crate) fn plant_one_sided(account: &str) {
    PLANTED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(account.to_string());
}

#[cfg(test)]
fn planted(account: &str, body: &Body) -> Option<Body> {
    if body.clearing.is_empty() {
        return None;
    }
    let held = PLANTED
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !held.iter().any(|planted| planted == account) {
        return None;
    }
    let mut body = body.clone();
    body.clearing.pop();
    Some(body)
}
