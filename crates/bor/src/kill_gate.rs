//! The kill gate (M8 section 7; decision 14): while a pause or a stop is in
//! force on a target that covers an act, the book refuses that act if it is
//! a release, a place -- a placement, or a pick of a quote, which commits to
//! a trade -- or an amend-up, a change raising the ordered or placed
//! quantity. Every fact, and every act that reduces or ends exposure, is
//! recorded as before. The book cancels nothing on a stop: a stop is a pause
//! here, and honouring it by cancelling stays each plugin's.
//!
//! An instruction on one account is in that account's journal, read with the
//! decision under the partition's lock. Every other is in the control
//! partition, read fresh before the lock ([`read_control`]) and failing
//! closed: an unreadable `~control`, or its head missing, refuses a covered
//! act retryably (`DATABASE_UNAVAILABLE`), never reads as no instruction
//! (M8 7.2; K9, K10). The entry records the control sequence that read
//! held: the last its book applied, never a head read beside it (review F3).
//!
//! A refused act leaves no entry, so a plugin looping against a stop cannot
//! fill the journal (7.4). Each refusal is counted by its sender and the
//! instruction that refused it ([`note`]).

use std::collections::BTreeMap;
use std::sync::Mutex;

use meridian_domain::exact::Exact;
use meridian_domain::v1::{
    SetterLevel, TradingInstruction, TradingInstructionTarget, TradingInstructionValue,
};
use meridian_pb::v1::{refusal_facts, RefusalFacts, RefusalReason, TradingInstructionFacts};

use crate::book::Book;
use crate::decide::Context;
use crate::store::{Result, Store, StoreError, CONTROL_ACCOUNT, CONTROL_PARTITION};

/// The acts the gate covers (7.1): no other is refused by an instruction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Covered {
    /// `release-order`.
    Release,
    /// `create-placement`.
    Place,
    /// `pick-placement-quote`.
    Pick,
    /// `request-order-change` or `request-placement-change` raising the
    /// ordered or placed quantity, or the cash quantity.
    AmendUp,
}

impl Covered {
    fn words(self) -> &'static str {
        match self {
            Covered::Release => "a release",
            Covered::Place => "a placement",
            Covered::Pick => "a pick of a quote",
            Covered::AmendUp => "a change raising the quantity",
        }
    }
}

/// The control partition's instructions, as a covered act's handler read
/// them before the lock.
#[derive(Debug, Clone, Default)]
pub enum ControlRead {
    /// Not read: the act is not a covered one. A covered act decided with
    /// nothing read is refused as an unreadable read is.
    #[default]
    NotRead,
    /// Read holding the control partition through `sequence`: the last
    /// sequence its book applied.
    Read {
        sequence: u64,
        instructions: Vec<TradingInstruction>,
    },
    /// The read failed, or the control head is missing: the gate fails
    /// closed.
    Unreadable(String),
}

/// The control partition read fresh (7.2): its head must be there, then its
/// book. The sequence the entry records is the last the book read applied,
/// so it never names an instruction the read did not hold: on the member
/// that writes `~control`, a pause's commit moves the head before the held
/// book is put, and a head read beside the book can be past it (review F3).
/// A failed read, or a missing head, is [`ControlRead::Unreadable`], never
/// an empty read.
pub fn read_control(store: &dyn Store) -> ControlRead {
    match store.heads() {
        Ok(heads) if heads.contains_key(CONTROL_PARTITION) => {}
        Ok(_) => {
            return ControlRead::Unreadable("the control partition's head is missing".to_string())
        }
        Err(failed) => return ControlRead::Unreadable(failed.to_string()),
    }
    match store.book(CONTROL_ACCOUNT) {
        Ok(book) => ControlRead::Read {
            sequence: book.chains.iter().copied().max().unwrap_or(0),
            instructions: book.ledger.instructions.into_values().collect(),
        },
        Err(failed) => ControlRead::Unreadable(failed.to_string()),
    }
}

/// Whether a change from `held` to `asked` raises it: an amend-up.
pub fn raises(held: Exact, asked: Exact) -> bool {
    asked > held
}

/// Refuse `act` on `book`'s account if a pause or a stop in force covers
/// it: the account's own instructions first, then the control partition's
/// as read before the lock, which fails closed. `connectivity` is the
/// connectivity instance the act's placement names, where it names one.
pub fn refuse(book: &Book, ctx: &Context, act: Covered, connectivity: &str) -> Result<()> {
    let covering = |instruction: &&TradingInstruction| {
        holds(instruction) && covers(instruction, &book.account_id, ctx, connectivity)
    };
    if let Some(found) = strictest(book.ledger.instructions.values().filter(covering)) {
        return Err(refused(found, &book.account_id, act));
    }
    let instructions = match &ctx.control {
        ControlRead::Read { instructions, .. } => instructions,
        ControlRead::NotRead => {
            return Err(unavailable(
                &book.account_id,
                act,
                "the control partition was not read",
            ))
        }
        ControlRead::Unreadable(why) => return Err(unavailable(&book.account_id, act, why)),
    };
    match strictest(instructions.iter().filter(covering)) {
        Some(found) => Err(refused(found, &book.account_id, act)),
        None => Ok(()),
    }
}

/// A pause or a stop: the two the gate treats alike.
fn holds(instruction: &TradingInstruction) -> bool {
    instruction.value == TradingInstructionValue::Pause as i32
        || instruction.value == TradingInstructionValue::Stop as i32
}

/// The one a refusal names: a stop before a pause, else the first.
fn strictest<'a>(
    found: impl Iterator<Item = &'a TradingInstruction>,
) -> Option<&'a TradingInstruction> {
    let mut chosen: Option<&TradingInstruction> = None;
    for instruction in found {
        let stop = instruction.value == TradingInstructionValue::Stop as i32;
        match chosen {
            Some(held) if held.value == TradingInstructionValue::Stop as i32 || !stop => {}
            _ => chosen = Some(instruction),
        }
    }
    chosen
}

/// Whether an instruction's target covers the act (7.1): All accounts
/// always; otherwise every part it names matches -- the act's account, its
/// verified sender or the connectivity instance its placement names, its
/// verified actor. A user group covers nothing until groups resolve.
fn covers(
    instruction: &TradingInstruction,
    account_id: &str,
    ctx: &Context,
    connectivity: &str,
) -> bool {
    let target = instruction.target.clone().unwrap_or_default();
    if target.all_accounts {
        return true;
    }
    if !target.user_group_id.is_empty() {
        return false;
    }
    let named = [
        !target.account_id.is_empty(),
        !target.instance_id.is_empty(),
        !target.subject.is_empty(),
        !target.service_account_id.is_empty(),
    ];
    if !named.contains(&true) {
        return false;
    }
    let plugin = target.instance_id == ctx.instance_id
        || (!connectivity.is_empty() && target.instance_id == connectivity);
    let service_account = ctx.service_account();
    (target.account_id.is_empty() || target.account_id == account_id)
        && (target.instance_id.is_empty() || plugin)
        && (target.subject.is_empty() || (!service_account && target.subject == ctx.acting_for))
        && (target.service_account_id.is_empty()
            || (service_account && target.service_account_id == ctx.acting_for))
}

fn target_words(target: &TradingInstructionTarget) -> String {
    let mut parts = Vec::new();
    if target.all_accounts {
        parts.push("All accounts".to_string());
    }
    if !target.account_id.is_empty() {
        parts.push(format!("account {}", target.account_id));
    }
    if !target.instance_id.is_empty() {
        parts.push(format!("plugin {}", target.instance_id));
    }
    if !target.subject.is_empty() {
        parts.push(format!("person {}", target.subject));
    }
    if !target.service_account_id.is_empty() {
        parts.push(format!("service account {}", target.service_account_id));
    }
    parts.join(", ")
}

/// REFUSAL_REASON_TRADING_INSTRUCTION (7.4), its facts the instruction's:
/// the value, the target, its entry and its setter's level. FAILED_PRECONDITION:
/// not retried until the instruction is lifted, at the level that set it.
fn refused(instruction: &TradingInstruction, account_id: &str, act: Covered) -> StoreError {
    let target = instruction.target.clone().unwrap_or_default();
    let value = TradingInstructionValue::try_from(instruction.value)
        .unwrap_or(TradingInstructionValue::Unspecified);
    let level = SetterLevel::try_from(instruction.setter_level).unwrap_or(SetterLevel::Unspecified);
    let words = format!(
        "{} on account {account_id} is refused: a {} on {} is in force, set at the {} level{}; \
         it is lifted only at that level",
        capitalised(act.words()),
        if value == TradingInstructionValue::Stop {
            "stop"
        } else {
            "pause"
        },
        target_words(&target),
        level_words(level),
        instruction
            .last_change
            .as_ref()
            .map(|entry| format!(" (journal {} at {})", entry.partition, entry.sequence))
            .unwrap_or_default(),
    );
    StoreError::RefusedWithFacts {
        reason: RefusalReason::TradingInstruction,
        facts: Box::new(RefusalFacts {
            kind: Some(refusal_facts::Kind::TradingInstruction(
                TradingInstructionFacts {
                    value: instruction.value,
                    target: Some(target),
                    entry: instruction.last_change.clone(),
                    setter_level: instruction.setter_level,
                    restore_id: String::new(),
                },
            )),
        }),
        words,
    }
}

fn level_words(level: SetterLevel) -> &'static str {
    match level {
        SetterLevel::DeploymentAdmin => "deployment admin's",
        SetterLevel::PluginAdmin => "plugin admin's",
        SetterLevel::Unspecified => "unstated",
    }
}

fn capitalised(words: &str) -> String {
    let mut chars = words.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

/// The gate's read failed: REFUSAL_REASON_DATABASE_UNAVAILABLE, retried
/// after a second (7.2), never taken as no instruction.
fn unavailable(account_id: &str, act: Covered, why: &str) -> StoreError {
    StoreError::refused(
        RefusalReason::DatabaseUnavailable,
        format!(
            "{} on account {account_id} is refused for now: the trading instructions in force \
             could not be read ({why}); ask again",
            capitalised(act.words())
        ),
    )
}

/// The refusals the gate made in this process, by (sender, instruction
/// key): what each pair's one standing notice would carry (7.4).
static REFUSALS: Mutex<BTreeMap<(String, String), u64>> = Mutex::new(BTreeMap::new());

/// One refusal by the gate counted, against the sender and the instruction
/// that refused it, both by the registry's names: the first of each pair is
/// said once, a warning naming no value the sender supplied; later ones
/// only count. Answers the pair's count.
pub fn note(sender: &str, facts: &TradingInstructionFacts) -> u64 {
    let target = facts.target.clone().unwrap_or_default();
    let level = SetterLevel::try_from(facts.setter_level).unwrap_or(SetterLevel::Unspecified);
    let key = crate::order_decide::instruction_key(&target, level);
    let mut held = REFUSALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let count = held.entry((sender.to_string(), key)).or_insert(0);
    *count += 1;
    if *count == 1 {
        tracing::warn!(
            sender,
            target = %target_words(&target),
            level = level_words(level),
            "the kill gate refused a covered act from this sender under a trading instruction; \
             later ones are counted"
        );
    }
    *count
}

/// How many of `sender`'s acts the instruction at `target` and `level`
/// refused in this process.
pub fn refusals(sender: &str, target: &TradingInstructionTarget, level: SetterLevel) -> u64 {
    let key = crate::order_decide::instruction_key(target, level);
    REFUSALS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&(sender.to_string(), key))
        .copied()
        .unwrap_or(0)
}
