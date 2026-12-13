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
//! - **Across partitions, on a schedule** (rule 3, [`check`]): run where the
//!   scrub runs, every [`CHECK_EVERY_NS`], at one vector of partition
//!   sequences, holding no lock (`PostgresStore::conservation_run`); each
//!   finding an `IntegrityFinding`, counted in `status`, journalled in
//!   `~control`, said loudly in the log.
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
/// rule 1 does not apply. The lines among `lines` in `outside` are left out
/// of the sum: sources of value from outside, exempt in v32, and a version
/// reversed with its own clearing lines.
pub fn unbalanced(
    kind: &str,
    body: &Body,
    outside: &[MovementLine],
) -> Result<Option<(Leg, Exact)>> {
    if !applies(kind, body) {
        return Ok(None);
    }
    let mut sums = BTreeMap::new();
    add_up(&mut sums, &body.lines)?;
    add_up(&mut sums, &body.clearing)?;
    add_up(&mut sums, &crate::booking::clearing_of(outside))?;
    Ok(sums.into_iter().find(|(_, sum)| !sum.is_zero()))
}

/// Rule 1, at decide: an entry of `kind` with `body`, about to be numbered
/// in `book`'s partition, refused ENTRY_UNBALANCED where it
/// does not sum to zero. The words name the account and the partition, not
/// the sequence, so an act tried again is worded the same and
/// [`kept_if_unbalanced`] keeps one finding for it.
pub(crate) fn balanced(
    book: &Book,
    kind: &str,
    body: &Body,
    outside: &[MovementLine],
) -> Result<()> {
    #[cfg(test)]
    let planted = planted(&book.account_id, body);
    #[cfg(test)]
    let body = planted.as_ref().unwrap_or(body);
    let Some(((instrument, bucket, value_date), sum)) = unbalanced(kind, body, outside)? else {
        return Ok(());
    };
    Err(StoreError::refused(
        RefusalReason::EntryUnbalanced,
        format!(
            "the {kind} entry for account {} does not balance: {instrument} in bucket {bucket} \
             for value date {value_date:?} sums to {sum} with its clearing lines, in partition \
             {}; nothing was recorded, and the book keeps an integrity finding",
            book.account_id, book.partition
        ),
    ))
}

/// Where an act was decided: its partition and the head it decided after,
/// as the decision last saw them.
pub(crate) type DecidedAt = Option<(String, u64)>;

/// After an act keyed `key`: where its entry was refused ENTRY_UNBALANCED,
/// an `IntegrityFinding` kept beside the journal, for the control journal
/// to record (rule 1). It is keyed by the act -- its words name the act's
/// key and account, never the sequence -- so the act tried again (a child
/// the sweep still owes, a command sent again) is one finding; the
/// sequence the entry would first have taken is in the record. Says how
/// the act is answered: as it was, or, where its finding could not be kept,
/// DATABASE_UNAVAILABLE (UNAVAILABLE) with nothing recorded, so the act is
/// sent again and found again -- never only logged.
pub(crate) fn kept_if_unbalanced<T>(
    store: &dyn Store,
    at: &DecidedAt,
    key: &str,
    acted: Result<T>,
    now_ns: i64,
) -> Result<T> {
    let Err(StoreError::Refused {
        reason: RefusalReason::EntryUnbalanced,
        words,
        ..
    }) = &acted
    else {
        return acted;
    };
    let (partition, head) = at.clone().unwrap_or_default();
    let finding = Finding {
        partition,
        sequence: head + 1,
        committed_at_ns: now_ns,
        what: format!("{FOUND}{words} (the act keyed {key:?})"),
    };
    tracing::error!(
        partition = finding.partition,
        sequence = finding.sequence,
        "integrity finding: {}",
        finding.what
    );
    match keep(store, &finding, now_ns) {
        Ok(()) => acted,
        Err(failed) => {
            tracing::error!(%failed, "the conservation finding above could not be kept");
            Err(StoreError::refused(
                RefusalReason::DatabaseUnavailable,
                format!(
                    "{words}; but the finding could not be kept ({failed}), so nothing was \
                     recorded: send it again"
                ),
            ))
        }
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

/// A test's finding that cannot be kept (review F7): the next finding
/// naming a planted account fails to be kept, once.
#[cfg(test)]
static KEEP_FAILS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Make the next finding naming `account` fail to be kept.
#[cfg(test)]
pub(crate) fn plant_keep_fails(account: &str) {
    KEEP_FAILS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(account.to_string());
}

/// `finding` kept by `store`, unless a test planted its keep to fail.
fn keep(store: &dyn Store, finding: &Finding, now_ns: i64) -> Result<()> {
    #[cfg(test)]
    {
        let mut held = KEEP_FAILS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(at) = held
            .iter()
            .position(|planted| finding.what.contains(planted))
        {
            held.remove(at);
            return Err(StoreError::Unavailable("a test's planted failure".into()));
        }
    }
    store.keep_finding(finding, now_ns)
}

/// A test's booking made before clearing lines (review F2): the next
/// booking naming a planted account is decided with no clearing
/// partitions, as before M8 4.2, once.
#[cfg(test)]
static BEFORE_CLEARING: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Make the next booking naming `account` as one made before clearing lines.
#[cfg(test)]
pub(crate) fn plant_before_clearing(account: &str) {
    BEFORE_CLEARING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push(account.to_string());
}

/// Whether a booking naming `accounts` is to be made before clearing lines:
/// a planted account, taken.
#[cfg(test)]
pub(crate) fn before_clearing(accounts: &[String]) -> bool {
    let mut held = BEFORE_CLEARING
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let before = held.len();
    held.retain(|planted| !accounts.contains(planted));
    held.len() != before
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

// ── Rule 3: across partitions, on a schedule ──────────────────────────────

/// How often the scheduled check runs where the scrub runs (M8 4.3 rule 3:
/// a constant, not a chart value): the pending bound's own length, so a
/// balance open past the bound is found within two bounds.
pub const CHECK_EVERY_NS: i64 = crate::booking::PENDING_BOUND_NS;

/// The entry kinds that carry a booking's legs, its clearing lines and its
/// post: what the scheduled check reads.
pub const LEG_KINDS: [&str; 6] = [
    crate::booking::BOOKED,
    crate::booking::CORRECTED,
    crate::booking::CANCELLED,
    crate::booking::ALLOCATION_MOVED,
    crate::booking::POSTED,
    crate::booking::HELD,
];

/// One entry as the scheduled check reads it, at the vector of partition
/// sequences its read stood at, with when it was committed.
#[derive(Debug, Clone)]
pub struct Read {
    pub entry: crate::journal::Entry,
    pub committed_at_ns: i64,
}

/// The booking an act belongs to, where one.
fn booking_of(act: &crate::orders::Act) -> Option<&str> {
    use crate::orders::Act;
    match act {
        Act::BookingOpened { booking, .. } => Some(&booking.booking_id),
        Act::BookingReplaced { booking_id, .. }
        | Act::BookingCancelled { booking_id, .. }
        | Act::BookingPosted { booking_id }
        | Act::AllocationReceived { booking_id, .. }
        | Act::AllocationWithdrawn { booking_id, .. } => Some(booking_id),
        _ => None,
    }
}

/// A booking as the check folds it: its clearing lines' sum across every
/// partition, where its first entry is, and its latest entry's commit.
#[derive(Default)]
struct Folded {
    sums: BTreeMap<Leg, Exact>,
    home: Option<(String, u64)>,
    latest_ns: i64,
    latest: Option<(String, u64)>,
}

/// Rule 3's fold, kept between runs where the check runs (M8 4.3; review
/// F5): per database and partition the last sequence folded, and per booking its
/// clearing balance while it is not zero -- a booking netted to zero is
/// dropped -- so a run after the first folds only the entries past the
/// heads it last read, and memory holds the open bookings, never the
/// history. Held in memory only: a restart reads in full again, in pages.
#[derive(Default)]
pub struct Running {
    heads: BTreeMap<String, u64>,
    bookings: BTreeMap<String, Folded>,
    /// Entries carrying clearing lines and naming no booking, found as
    /// read, said until kept ([`Running::kept`]).
    unnamed: Vec<Finding>,
    /// How many entries the last run read, and its largest page.
    pub read: usize,
    pub largest_page: usize,
}

impl Running {
    /// The last sequence folded at `place` (a database's partition): 0
    /// before any.
    pub fn head(&self, place: &str) -> u64 {
        self.heads.get(place).copied().unwrap_or(0)
    }

    /// `place` (a database's partition) folded through `sequence`.
    pub fn folded_through(&mut self, place: &str, sequence: u64) {
        let held = self.heads.entry(place.to_string()).or_default();
        *held = (*held).max(sequence);
    }

    /// One entry rule 3 takes, folded: its clearing lines added to its
    /// booking's balance, each naming the record its instrument became; a
    /// clearing line on an entry naming no booking is a finding at once.
    pub fn fold(&mut self, read: &Read) -> Result<()> {
        let entry = &read.entry;
        let place = (entry.partition.clone(), entry.first_sequence);
        let named: Vec<&str> = entry.body.acts.iter().filter_map(booking_of).collect();
        let Some(booking) = named.first() else {
            if !entry.body.clearing.is_empty() {
                self.unnamed.push(Finding {
                    partition: place.0,
                    sequence: place.1,
                    committed_at_ns: read.committed_at_ns,
                    what: format!(
                        "{FOUND}entry {} ({}) in account {} carries clearing lines and names \
                         no booking",
                        entry.entry_id, entry.meta.kind, entry.account_id
                    ),
                });
            }
            return Ok(());
        };
        let mut sums = BTreeMap::new();
        add_up(&mut sums, &as_now(&entry.body.clearing))?;
        let folded = self.bookings.entry(booking.to_string()).or_default();
        for (leg, sum) in sums {
            let held = folded.sums.entry(leg).or_default();
            *held = crate::numbers::add("conservation", *held, sum)?;
        }
        let opens = entry
            .body
            .acts
            .iter()
            .any(|act| matches!(act, crate::orders::Act::BookingOpened { .. }));
        if opens || folded.home.is_none() {
            folded.home = Some(place.clone());
        }
        if read.committed_at_ns >= folded.latest_ns {
            folded.latest_ns = read.committed_at_ns;
            folded.latest = Some(place);
        }
        Ok(())
    }

    /// What the fold finds at `now_ns` (see [`check`]); the bookings whose
    /// balance is zero dropped.
    pub fn found(&mut self, now_ns: i64) -> Vec<Finding> {
        let mut found = self.unnamed.clone();
        self.bookings.retain(|_, folded| {
            folded.sums.retain(|_, sum| !sum.is_zero());
            !folded.sums.is_empty()
        });
        for (booking_id, folded) in &self.bookings {
            if now_ns - folded.latest_ns < crate::booking::PENDING_BOUND_NS {
                continue;
            }
            let (partition, sequence) = folded
                .latest
                .clone()
                .or(folded.home.clone())
                .unwrap_or_default();
            let legs: Vec<String> = folded
                .sums
                .iter()
                .map(|((instrument, bucket, date), sum)| {
                    format!("{instrument} bucket {bucket} value date {date:?}: {sum}")
                })
                .collect();
            found.push(Finding {
                partition,
                sequence,
                committed_at_ns: folded.latest_ns,
                what: format!(
                    "{FOUND}booking {booking_id}'s clearing lines do not net to zero across \
                     partitions past the pending bound ({}): a child lost or a line one-sided",
                    legs.join("; ")
                ),
            });
        }
        found
    }

    /// The findings said kept: an entry naming no booking is not said again.
    pub fn kept(&mut self) {
        self.unnamed.clear();
    }
}

/// Rule 3, as a pure fold over one read (M8 4.3): per booking, its clearing
/// lines across every partition -- the parent's in its partition, each
/// child's in its own -- sum per (instrument, bucket, value date) to what
/// its children still owe, and to zero once none is owed. So the sum of every
/// `~clearing/<partition>` balance is the legs of the bookings still pending.
/// A booking whose clearing balance is not zero and whose latest entry is
/// older than [`crate::booking::PENDING_BOUND_NS`] at `now_ns` is a finding
/// (a lost child, a one-sided line): open past the bound, never inside it,
/// as the vector's partitions are read one database at a time. A clearing
/// line on an entry naming no booking is a finding at once. Findings come
/// out in a stable order, each worded the same at every run until the
/// booking changes, so a finding is kept once. [`Running`] keeps the same
/// fold between runs.
pub fn check(reads: &[Read], now_ns: i64) -> Result<Vec<Finding>> {
    let mut running = Running::default();
    for read in reads {
        running.fold(read)?;
    }
    Ok(running.found(now_ns))
}

/// `lines`, each naming the record its instrument became: a booking's legs
/// land per account (a block still holding the replaced ID clears on it,
/// a child in an account holding none on the record it became), so rule 3
/// folds them by the record each is now.
fn as_now(lines: &[MovementLine]) -> Vec<MovementLine> {
    lines
        .iter()
        .map(|line| MovementLine {
            instrument_id: crate::became::current(&line.instrument_id),
            ..line.clone()
        })
        .collect()
}

/// Whether rule 3 takes an entry: one of a booking's legs ([`LEG_KINDS`]),
/// or any entry carrying clearing lines, whatever its kind -- one naming no
/// booking is a finding. The memory read and the Postgres read take the
/// same entries.
pub fn read_takes(entry: &crate::journal::Entry) -> bool {
    LEG_KINDS.contains(&entry.meta.kind.as_str()) || !entry.body.clearing.is_empty()
}

/// Every account's leg entries as `store` holds them now, each with its
/// commit as its cause records it: the fold's input from a store with no
/// snapshot read (the memory store's tests; a harness replaying a journal).
pub fn read_of(store: &dyn Store) -> Result<Vec<Read>> {
    let mut reads = Vec::new();
    for account in store.accounts()? {
        for entry in store.journal(&account)? {
            if read_takes(&entry) {
                let committed_at_ns = entry.cause.committed_at_ns;
                reads.push(Read {
                    entry,
                    committed_at_ns,
                });
            }
        }
    }
    Ok(reads)
}
