//! What the book holds, and what any store of it must provide.
//!
//! Two things, and the relationship between them is the whole design (W9.8).
//!
//! The **journal**: every act the book took, an entry in its account's
//! partition, each record it changed numbered from that partition's head in
//! the entry's own transaction. Append-only: a correction is a later entry,
//! and the Postgres store's trigger refuses an update or a delete of an entry
//! whoever asks.
//!
//! The **projections**: positions, lots and pending settlements, breaks,
//! figures and attributes, each the sum of an account's entries, kept for
//! reading and rebuilt from the journal by `meridian-bor rebuild`. A command
//! is decided against the account replayed from its journal, under the
//! partition's lock, so a projection is never the thing a decision reads.

use std::collections::{BTreeMap, BTreeSet};

use meridian_bus::read_after::Head;
use meridian_domain::v1::{
    AccountAttributes, AccountFigures, BookPosition, Break, BreakState, MarginAgreementRef,
    Watermark,
};
use meridian_pb::v1::RefusalReason;

use crate::book::{Book, Changes};
use crate::journal::Entry;

pub use meridian_changes::shard_fence::{ShardFenced, ShardStamp};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the book is unavailable: {0}")]
    Unavailable(String),

    /// A command refused by its plugin shard's epoch (step 3d, checkpoint 5,
    /// item 32): another pod took the shard and this database has seen its
    /// epoch. FAILED_PRECONDITION, REFUSAL_REASON_SHARD_FENCED; nothing
    /// applied, and its sidecar exits.
    #[error("{0}")]
    ShardFenced(ShardFenced),

    /// A command refused by its partition's epoch: another writer took the
    /// book over, and this one steps down (step 3a; ruling 1060).
    #[error("{0}")]
    Fenced(#[from] meridian_changes::Fenced),

    /// The database was migrated by a newer release than this binary: the
    /// one refusal at start that waiting never fixes.
    #[error("{0}")]
    SchemaAhead(String),

    /// A refusal the plugin acts on by its code (W9.1 to W9.7; the
    /// typed-operations refusal catalogue, contract v8).
    /// The same (account, sender, key) held for another request or another
    /// actor (M8 3.2): REFUSAL_REASON_IDEMPOTENCY_CONFLICT, its facts saying
    /// which differed, never the first's reply or actor.
    #[error("{words}")]
    Conflicted {
        facts: meridian_pb::v1::IdempotencyConflictFacts,
        words: String,
    },

    /// A refusal whose reason carries facts (contract 31's `Refusal.facts`):
    /// the kill gate's REFUSAL_REASON_TRADING_INSTRUCTION, naming the
    /// instruction in force (M8 7.4).
    #[error("{words}")]
    RefusedWithFacts {
        reason: RefusalReason,
        facts: Box<meridian_pb::v1::RefusalFacts>,
        words: String,
    },

    #[error("{words}")]
    Refused {
        reason: RefusalReason,
        words: String,
        /// Each field the command left out, by its path, for
        /// REFUSAL_REASON_INCOMPLETE (contract v9); empty for every other.
        fields: Vec<String>,
    },

    /// A command or a read that cannot stand as sent, with no code: the words
    /// say what to fix.
    #[error("{0}")]
    Invalid(String),

    /// A plugin's read naming an account outside its read scope (W4.11). The
    /// sidecar refuses it first; this is the second line.
    #[error("{0} is not in this plugin's read scope")]
    OutOfScope(String),

    #[error("{0} is not a cursor this store wrote; start again from the first page")]
    UnreadableCursor(String),

    /// A command the book reads as malformed, naming each field it got
    /// wrong (contract v22: INVALID_ARGUMENT, no reason code): an order
    /// naming both a quantity and a cash quantity, or neither; a child on
    /// another side; a fill with no settlement date.
    #[error("{words}")]
    Malformed { fields: Vec<String>, words: String },

    /// A command naming its record by ID alone whose account is outside the
    /// write scope the sidecar stamped on it (contract v22, W4.9): refused
    /// PERMISSION_DENIED with no reason code, nothing changed.
    #[error("{0}")]
    Denied(String),

    /// A venue's fact already applied, recognised by its venue identifiers
    /// (requirement 14): answered as it stands, nothing applied.
    #[error("the fact was applied already")]
    Repeated(Vec<u8>),

    /// A venue's fact the account's book cannot place -- its placement not
    /// the sender's, or its account outside the sender's scope -- to be kept
    /// as an unplaced fact naming no account (W11.13).
    #[error("{words}")]
    Unplace { reason: i32, words: String },

    /// A refusal the book recorded (W11.8), as it is said on the bus.
    #[error("{0}")]
    Recorded(String),

    /// A decision asked for entries' bodies the book does not hold
    /// (contract v26, W9.10): the store loads them from the journal and
    /// decides again ([`with_bodies`]). Never leaves the store.
    #[error("the book holds no body for entries {0:?}")]
    BodiesNeeded(Vec<String>),

    /// An account found, under its partition's lock, in another partition
    /// than the one its act was queued in (step 3d; the resilience spec's
    /// section 6.3): the act goes on in that one. Never leaves the store.
    #[error("the account is in partition {0}")]
    Moved(String),

    /// An account that has left the partition its act was queued in,
    /// answered from that partition's close entry where its database holds
    /// no row of it (M2 4.5): "not the owner", naming the partition the
    /// close names. Its act goes on there, or is handed to that
    /// partition's group by the member's view. Never leaves the store.
    #[error("the account has left for partition {0}")]
    Left(String),

    /// An act on a partition another writer group owns (step 3d; the
    /// resilience spec's section 6.7): handed to that group's writer.
    #[error("partition {partition} is writer group {group}'s to write; this member's group does not own it")]
    NotOwned { partition: String, group: u32 },

    /// An account's first act, refused because its owner label could not
    /// be read to place it (step 3d; section 6.3, ruled 2026-11-13): never
    /// placed by its ID instead. UNAVAILABLE, with a retry-after.
    #[error("{0}")]
    NotPlaced(String),

    /// An act on an account between its move's close and its open (step
    /// 3d; the resilience spec's section 6.8, the hold), or on a partition
    /// a move holds: refused with a retry-after, UNAVAILABLE where it was
    /// addressed to an owner value (M5 5.5), else OVERLOADED.
    #[error("{0}")]
    Held(String),

    /// Refused since the ownership record did not answer for the act's item,
    /// its seat or its account, or its partition's head, not found open here
    /// yet, was not read: nothing said of whose it is, and
    /// nothing recorded (M2 6.1). So is a read, or a move before its first
    /// record, one of the book's databases did not answer
    /// ([`Self::nothing_recorded`]). In words, and UNAVAILABLE with a
    /// retry-after where it was addressed to an owner value (M5 5.3).
    #[error("the book is unavailable: {0}")]
    RecordUnread(String),

    /// A read whose account, or whose partition, moved again as it was made
    /// again where the first move took it: nothing recorded, and asked again
    /// it is answered where the account is by then (CTO 1228f, 1).
    /// UNAVAILABLE, with a retry-after, however it was asked, and never
    /// waited on here.
    #[error("{0}")]
    MovedAgain(String),

    /// An act refused for load or for a rollout, no hold of its own ended:
    /// an account's move aborted for its target's lag or its switch's
    /// bound, or waiting for the book's rollout. OVERLOADED, with a
    /// retry-after, whatever it was addressed to.
    #[error("{0}")]
    Overloaded(String),

    /// An act refused while something else under way stands in its way
    /// (step 3d: a move of the same account), naming the field:
    /// FAILED_PRECONDITION.
    #[error("{words}")]
    Precondition { field: &'static str, words: String },
}

/// How many times a decision may ask for bodies before it is a fault: each
/// round loads every body the decision named at once.
pub const BODY_ROUNDS: usize = 16;

/// `decide` against `book`, loading from `load` each entry's body it asks
/// for and deciding again (contract v26, W9.10; ruling 165): a decision is a
/// pure function of the book, so deciding again with the bodies held is the
/// decision a book holding every body makes.
pub fn with_bodies<T>(
    book: &mut Book,
    mut load: impl FnMut(&str, &[String]) -> Result<Vec<(String, crate::journal::Body)>>,
    mut decide: impl FnMut(&Book) -> Result<T>,
) -> Result<T> {
    for _ in 0..BODY_ROUNDS {
        match decide(book) {
            Err(StoreError::BodiesNeeded(entry_ids)) => {
                let loaded = load(&book.account_id, &entry_ids)?;
                if loaded.len() != entry_ids.len() {
                    return Err(StoreError::Unavailable(format!(
                        "account {}'s journal holds {} of the {} entries a decision named",
                        book.account_id,
                        loaded.len(),
                        entry_ids.len()
                    )));
                }
                book.hold_bodies(loaded);
            }
            other => return other,
        }
    }
    Err(StoreError::Unavailable(format!(
        "a decision on account {} asked for entries' bodies {BODY_ROUNDS} times",
        book.account_id
    )))
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// The sender the book's own acts are kept under (M8 3.6, *candidate*
/// `book`): whichever member acts, so a takeover's re-run finds its own.
pub const BOOK_SENDER: &str = "book";

/// The key shapes the book derives for its own acts (M8 3.6): no caller's
/// command is kept under one.
pub const BOOK_KEY_SHAPES: [&str; 11] = [
    "account-move:",
    "account-open:",
    "allocation-in:",
    "allocation-out:",
    "agent-orders-demo-only:",
    "backfill:",
    "booking-pending-held:",
    "booking-post:",
    "control-record:",
    "local-record-orders:",
    "net-link:",
];

/// Whether `key` is shaped as one of the book's own (M8 3.6).
pub fn is_book_key(key: &str) -> bool {
    BOOK_KEY_SHAPES.iter().any(|shape| key.starts_with(shape))
}

/// Who acts, as a key's match reads it (M8 3.2): the verified sender a key
/// is scoped to, and the actor compared on a match -- its kind and subject,
/// never the client or delegation it came through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Caller {
    pub sender: String,
    pub actor: String,
    /// The key's old forms (M8 24.1 item 3): a key not held is found under
    /// one of these, by the same sender, and answered as that act.
    pub old_keys: Vec<String>,
}

impl Caller {
    /// The book's own acts: its sender, and itself as the actor.
    pub fn book() -> Caller {
        Caller {
            sender: BOOK_SENDER.into(),
            actor: "system".into(),
            old_keys: Vec::new(),
        }
    }

    /// A command's caller: its envelope's sender, and the actor its entry
    /// records.
    pub fn of(ctx: &crate::decide::Context) -> Caller {
        Caller {
            sender: ctx.instance_id.clone(),
            actor: actor_key(&ctx.actor()),
            old_keys: ctx.old_key_forms.clone(),
        }
    }
}

/// An actor as a key's match compares it (M8 3.2): its kind and subject. A
/// system actor is its sender, and a venue speaks through it: no person, so
/// both are the sender's own act.
pub fn actor_key(actor: &meridian_domain::v1::Actor) -> String {
    use meridian_domain::v1::actor::Kind;
    match &actor.kind {
        Some(Kind::Person(person)) => format!("person:{}", person.subject),
        Some(Kind::ServiceAccount(account)) => format!("service-account:{}", account.subject),
        Some(Kind::Venue(_) | Kind::System(_)) | None => "system".into(),
    }
}

impl StoreError {
    /// A key the account's book holds, from this sender, for another command
    /// (Q12; M8 3.2).
    pub fn conflict(idempotency_key: &str, account_id: &str) -> StoreError {
        StoreError::Conflicted {
            facts: meridian_pb::v1::IdempotencyConflictFacts {
                request_differs: true,
                actor_differs: false,
            },
            words: format!(
                "account {account_id}'s book holds idempotency key {idempotency_key:?} for \
                 another command; a key names one command, and the same command again is \
                 answered as the first was"
            ),
        }
    }

    /// A key the account's book holds, from this sender, for the same
    /// command by another actor (M8 3.2): refused, naming neither.
    pub fn conflict_of_actor(idempotency_key: &str, account_id: &str) -> StoreError {
        StoreError::Conflicted {
            facts: meridian_pb::v1::IdempotencyConflictFacts {
                request_differs: false,
                actor_differs: true,
            },
            words: format!(
                "account {account_id}'s book holds idempotency key {idempotency_key:?} for \
                 the same command by another actor; a key names one act, so each actor's \
                 act needs its own"
            ),
        }
    }

    /// A message identifier the account's book holds, from this sender, for
    /// another command (M8 3.9).
    pub fn conflict_of_message(message_id: &str, account_id: &str) -> StoreError {
        StoreError::Conflicted {
            facts: meridian_pb::v1::IdempotencyConflictFacts {
                request_differs: true,
                actor_differs: false,
            },
            words: format!(
                "account {account_id}'s book holds message_id {message_id:?} for another \
                 command; a message identifier names one send"
            ),
        }
    }

    pub fn refused(reason: RefusalReason, words: impl Into<String>) -> StoreError {
        StoreError::Refused {
            reason,
            words: words.into(),
            fields: Vec::new(),
        }
    }

    /// An entry missing what the book requires for tax tracking, valuation,
    /// confirmation or settlement, naming each field by its path (W9.1,
    /// W9.7, contract v9): nothing applied.
    pub fn incomplete(what: &str, fields: Vec<String>) -> StoreError {
        let words = format!(
            "{what} is incomplete: the book requires {}; supply each before it is sent",
            fields.join(", ")
        );
        StoreError::Refused {
            reason: RefusalReason::Incomplete,
            words,
            fields,
        }
    }

    /// As a look or a raise says it, no one request's to be answered: its
    /// callers read an ownership record that is silent as a database that is.
    pub(crate) fn at_a_raise(self) -> Self {
        match self {
            StoreError::RecordUnread(words) => StoreError::Unavailable(words),
            failed => failed,
        }
    }

    /// A refusal of a request before anything of it was recorded: where a
    /// database, or the ownership record, did not answer it
    /// ([`meridian_changes::serving::is_unanswered`]), or the record's login
    /// lacks its right, to be asked again whole ([`Self::RecordUnread`]);
    /// any other as it is, for asking again does not end it.
    pub(crate) fn nothing_recorded(self) -> Self {
        match self {
            StoreError::Unavailable(words)
                if meridian_changes::serving::is_unanswered(&words)
                    || words.contains(meridian_changes::serving::LACKS_A_RIGHT) =>
            {
                StoreError::RecordUnread(words)
            }
            refused => refused,
        }
    }

    /// This failure in the words of `what` it ended, its kind its own: one to
    /// be asked again still is, and no other is.
    pub(crate) fn under(self, what: &str) -> Self {
        let under = |words: String| format!("{what}: {words}");
        match self {
            StoreError::Unavailable(words) => StoreError::Unavailable(under(words)),
            StoreError::RecordUnread(words) => StoreError::RecordUnread(under(words)),
            StoreError::Overloaded(words) => StoreError::Overloaded(under(words)),
            failed => failed,
        }
    }

    /// As the bus carries it: a refusal's code ahead of its words, which the
    /// sidecar puts beside the status (open point 13).
    pub fn on_the_bus(&self) -> String {
        match self {
            StoreError::Refused {
                reason,
                words,
                fields,
            } => meridian_bus::refusal_naming(*reason as i32, fields, words),
            StoreError::Conflicted { facts, words } => meridian_bus::refusal_with_facts(
                RefusalReason::IdempotencyConflict as i32,
                &meridian_pb::v1::RefusalFacts {
                    kind: Some(meridian_pb::v1::refusal_facts::Kind::IdempotencyConflict(
                        *facts,
                    )),
                },
                words,
            ),
            StoreError::RefusedWithFacts {
                reason,
                facts,
                words,
            } => meridian_bus::refusal_with_facts(*reason as i32, facts, words),
            StoreError::Malformed { fields, words } => meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                fields,
                words,
            ),
            StoreError::Denied(words) => meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::PermissionDenied,
                &[],
                words,
            ),
            StoreError::Recorded(said) => said.clone(),
            StoreError::NotPlaced(words) => meridian_bus::refusal_status_retrying(
                meridian_bus::RefusalStatus::Unavailable,
                PLACEMENT_RETRY_SECONDS,
                words,
            ),
            StoreError::Precondition { field, words } => meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::FailedPrecondition,
                &[field.to_string()],
                words,
            ),
            StoreError::MovedAgain(words) => meridian_bus::refusal_status_retrying(
                meridian_bus::RefusalStatus::Unavailable,
                crate::moves::HELD_RETRY_SECONDS,
                words,
            ),
            // A command the broker delivered, its hold ended first (M5 5.5):
            // UNAVAILABLE, its retry-after.
            StoreError::Held(words) if meridian_bus::routing::asked::delivered() => {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    crate::moves::HELD_RETRY_SECONDS,
                    words,
                )
            }
            // Delivered by the broker, and the ownership record unread (M2
            // 6.1): UNAVAILABLE, its retry-after.
            StoreError::RecordUnread(_) if meridian_bus::routing::asked::delivered() => {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    crate::moves::HELD_RETRY_SECONDS,
                    self,
                )
            }
            // Any other held past the hold (section 6.8), and every act
            // refused for load: OVERLOADED, its retry-after.
            StoreError::Held(words) | StoreError::Overloaded(words) => {
                meridian_bus::refusal_retrying(
                    meridian_pb::v1::RefusalReason::Overloaded as i32,
                    crate::moves::HELD_RETRY_SECONDS,
                    words,
                )
            }
            // Its plugin shard's epoch is no longer the instance's (step 3d,
            // checkpoint 5, item 32): its sidecar exits.
            StoreError::ShardFenced(fenced) => {
                meridian_bus::refusal(meridian_pb::v1::RefusalReason::ShardFenced as i32, fenced)
            }
            // Its writer fenced, by a newer epoch or told to stop: asked
            // again of the writer that serves (items 110 and 120).
            StoreError::Fenced(fenced) => fenced.on_the_bus(),
            // Delivered here and another group's (M5 5.3): never handed on.
            // On `any`, its owner not read from the record, now or before:
            // to be asked again, never named from the rule alone.
            StoreError::NotOwned { .. } if meridian_bus::routing::asked::delivered() => {
                use meridian_bus::routing::asked;
                match asked::now().is_some() || asked::noted().is_some() {
                    true => asked::not_the_owner(self),
                    false => meridian_bus::refusal_status_retrying(
                        meridian_bus::RefusalStatus::Unavailable,
                        crate::moves::HELD_RETRY_SECONDS,
                        self,
                    ),
                }
            }
            other => other.to_string(),
        }
    }
}

/// The partition every account is in to start (decisions/024, as noted
/// 2026-10-01): partitions are data, and an account's is recorded with it.
pub const FIRST_PARTITION: &str = "P0";

/// The control partition, which holds no account; its sequence in force is
/// stamped on every entry. From contract v22 it holds the trading
/// instructions that are not a deployment admin's on one account (W11.15).
pub const CONTROL_PARTITION: &str = "control";

/// The control partition's book, as the store keys it: no account's, never
/// listed among the accounts, and read by no plugin's scope.
pub const CONTROL_ACCOUNT: &str = "~control";

/// Where a venue's fact naming no account the book can place it in is kept
/// (W11.13): an unplaced fact with an empty account, delivered to no plugin
/// and counted on its connectivity plugin's admin view. Never listed among
/// the accounts, and read by no plugin's scope.
pub const NO_ACCOUNT: &str = "~unplaced";

/// An account's copy in its move's target database, compared with its
/// source (step 3d; section 6.8, "the target compares its digest at N with
/// the source's"): each digest is taken over the account's entries in
/// order, each named by its ID -- the source's as its own chain committed
/// them, the copy's taken again of what the copy holds -- so a changed,
/// missing or extra entry in the copy differs.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Warmed {
    /// The account's last entry the copy holds: its close follows it, or
    /// the copy is brought up to date and compared again.
    pub last_entry: String,
    /// The source's digest of the account's entries.
    pub source: Vec<u8>,
    /// The copy's digest of the same, taken again of its rows.
    pub copy: Vec<u8>,
    /// The entry whose copy differs first, where one does.
    pub differs_at: Option<String>,
}

/// Whether a key the store holds a book under is an account's.
pub fn is_account(key: &str) -> bool {
    !key.starts_with('~')
}

/// How long an account's first act waits before asking again when its
/// owner label could not be read (step 3d).
pub const PLACEMENT_RETRY_SECONDS: u32 = 5;

/// The conductor's accounts read the book asks at an account's first
/// placement (matrix row ListAccounts, ruled 2026-11-13).
pub const READ_ACCOUNTS: &str = "platform.config.query.list-accounts";

/// The book's count of partitions in the environment (step 3d; section
/// 6.3; `bor.partitions`, the variable ruled 2026-11-13): `P0` to `P<n-1>`.
pub const PARTITIONS_VAR: &str = "MERIDIAN_BOR_PARTITIONS";

/// The most partitions a book takes, as the most writer groups.
pub const PARTITIONS_MOST: u32 = meridian_changes::groups::MOST;

/// The count of partitions the chart said; 1 where it said nothing.
pub fn partitions_from(said: Option<&str>) -> std::result::Result<u32, String> {
    match said.map(str::trim).filter(|said| !said.is_empty()) {
        None => Ok(1),
        Some(text) => text
            .parse::<u32>()
            .ok()
            .filter(|n| (1..=PARTITIONS_MOST).contains(n))
            .ok_or_else(|| {
                format!("{PARTITIONS_VAR} is {text:?}; a whole number of partitions from 1 to {PARTITIONS_MOST}")
            }),
    }
}

/// A partition's name: `P<n>`.
pub fn partition_named(n: u32) -> String {
    format!("P{n}")
}

/// The partition a new account is placed in (step 3d; section 6.3): by
/// rendezvous hashing of its placement key -- its owner label when set,
/// else its ID -- over `P0` to `P<count-1>`, so a fund's or a household's
/// accounts land together, and raising the count moves none placed before.
pub fn placement_of(key: &str, count: u32) -> String {
    partition_named(meridian_changes::groups::owner(key, count.max(1)))
}

/// The partition a book key starts in.
pub fn first_partition_of(key: &str) -> &'static str {
    if key == CONTROL_ACCOUNT {
        CONTROL_PARTITION
    } else {
        FIRST_PARTITION
    }
}

/// A record a command may name by its ID alone (contract v22, W4.9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Record {
    Order,
    Placement,
    ChangeRequest,
    Locate,
    /// An execution, which an accept or a DK names (contract v23).
    Execution,
    /// A booking and an alert, which a hand-off, a correction or an
    /// acknowledgement names (contract v24).
    Booking,
    Alert,
}

/// The accounts a member reaches, where the ownership record may place
/// others in a database it does not run (M2 section 5).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InReach {
    pub accounts: Vec<String>,
    /// How many partitions are out of its reach, their accounts left: the
    /// record answers for a partition, never listing its accounts.
    pub left: usize,
}

impl InReach {
    /// Says in the log how many partitions `work` leaves, where it leaves
    /// any.
    pub fn say(&self, work: &str) {
        if self.left > 0 {
            tracing::warn!(
                work,
                partitions = self.left,
                "the accounts of the partitions in a database this member does not run are left: \
                 they are done once the store's databases are raised again"
            );
        }
    }
}

/// The orders due to expire where the book answered: each is decided again
/// under its account's lock, so what did not answer keeps none back.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Expiring {
    /// Each order's account and its ID.
    pub orders: Vec<(String, String)>,
    /// What was not read, and why, in words: its orders are found by the
    /// next look that reads it.
    pub left: Vec<String>,
}

/// Whose accounts a read answers for (W4.11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// A core component reading as itself: every account.
    Everything,
    /// A plugin's read, its scope marked as applying: these accounts, and
    /// none when there are none.
    Within(BTreeSet<String>),
}

impl Scope {
    pub fn holds(&self, account_id: &str) -> bool {
        match self {
            Scope::Everything => true,
            Scope::Within(accounts) => accounts.contains(account_id),
        }
    }

    /// The account a read names, refused when it is outside the scope.
    pub fn admit(&self, account_id: &str) -> Result<()> {
        if account_id.is_empty() || self.holds(account_id) {
            return Ok(());
        }
        Err(StoreError::OutOfScope(account_id.to_string()))
    }

    /// Whether a record of `account_id` answers a read naming `named`.
    pub fn answers(&self, named: &str, account_id: &str) -> bool {
        (named.is_empty() || named == account_id) && self.holds(account_id)
    }
}

/// A watermark as the book reads one: each partition's sequence, under its
/// owner's token where one is said with it (M2 section 5, rule 1).
pub type Mark = BTreeMap<String, Head>;

pub fn mark_of(watermark: Option<&Watermark>) -> Option<Mark> {
    watermark.map(|watermark| {
        watermark
            .partitions
            .iter()
            .map(|held| (held.partition.clone(), held.into()))
            .collect()
    })
}

/// The watermark a read of `account_id` is answered at (step 3d): its own
/// partition's head alone where the book has several, since a record of the
/// account is numbered in its partition and no other's number is comparable
/// with it. A follower that read an account with nothing to pass its reader is had
/// to its partition's head, never another partition's (found by e2e-orders
/// at two partitions: a venue's SDK took P0's head for an account in P1, and
/// passed over the account's first placement as had). No partition where
/// the account is not placed yet; every partition for a read of no account,
/// and with one partition, as ever.
pub fn watermark_for(store: &dyn Store, account_id: &str, mark: &Mark) -> Watermark {
    if account_id.is_empty() || store.partition_count() < 2 {
        return watermark_of(mark);
    }
    let own: Mark = store
        .partition_of(account_id)
        .and_then(|partition| mark.get(&partition).map(|head| (partition, *head)))
        .into_iter()
        .collect();
    watermark_of(&own)
}

pub fn watermark_of(mark: &Mark) -> Watermark {
    Watermark {
        partitions: mark
            .iter()
            .map(|(partition, head)| meridian_domain::v1::PartitionSequence {
                partition: partition.clone(),
                sequence: head.sequence,
                epoch: head.epoch,
                generation: head.generation,
            })
            .collect(),
    }
}

/// How a page is sized: 100 when none is asked, and at most the read's
/// page_size entry allows, answered at the bound rather than refused (as the
/// street's reads are); `bound` is that entry's, from `meridian_pb::bounds`.
pub fn page_limit(page_size: i32, bound: meridian_pb::bounds::Range) -> usize {
    match page_size {
        size if size <= 0 => 100,
        size => (size as i64).min(bound.most) as usize,
    }
}

/// W9.10.
#[derive(Debug, Clone)]
pub struct PositionsRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    /// By replay of the journal: the end of this business date, as known at
    /// `at` or now (Q22).
    pub business_date: String,
    pub at: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

/// W9.11.
#[derive(Debug, Clone)]
pub struct BreaksRead {
    pub scope: Scope,
    pub account_id: String,
    pub states: Vec<BreakState>,
    pub since: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

/// W9.12.
#[derive(Debug, Clone)]
pub struct FiguresRead {
    pub scope: Scope,
    pub account_id: String,
    pub agreement: Option<MarginAgreementRef>,
    pub from_date: String,
    pub to_date: String,
    pub since: Option<Mark>,
    pub at: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

/// W9.14.
#[derive(Debug, Clone)]
pub struct AttributesRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

/// W11.17: the orders and the records the order path delivers, as of now
/// or changed since a watermark.
#[derive(Debug, Clone)]
pub struct OrdersRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
    /// Contract v23 (W11.17): only executions in this state, 0 for every
    /// record; unmatched answers those still waiting for an answer.
    pub execution_state: i32,
}

/// A page of them: each kind in its own list, paged as one stream in the
/// order orders, placements, executions, unplaced facts.
#[derive(Debug, Clone, Default)]
pub struct OrdersPage {
    pub orders: Vec<meridian_domain::v1::Order>,
    pub placements: Vec<meridian_domain::v1::Placement>,
    pub executions: Vec<meridian_domain::v1::Execution>,
    pub unplaced: Vec<meridian_domain::v1::UnplacedFact>,
    pub next_cursor: String,
    pub as_of: Mark,
}

/// W11.17: one order's journal from its first entry.
#[derive(Debug, Clone)]
pub struct HistoryRead {
    pub scope: Scope,
    pub account_id: String,
    pub order_id: String,
    pub limit: usize,
    pub cursor: String,
}

/// W11.18: the locates.
#[derive(Debug, Clone)]
pub struct LocatesRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

/// W11.31: the bookings, as of now or changed since a watermark, filtered by
/// state (contract v24).
#[derive(Debug, Clone)]
pub struct BookingsRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    /// 0 for every state.
    pub state: i32,
    pub limit: usize,
    pub cursor: String,
}

/// W11.35: the alerts, as of now or changed since a watermark, filtered by
/// state and kind (contract v24).
#[derive(Debug, Clone)]
pub struct AlertsRead {
    pub scope: Scope,
    pub account_id: String,
    pub since: Option<Mark>,
    pub state: i32,
    pub kind: i32,
    pub limit: usize,
    pub cursor: String,
}

/// W11.16: the trading instructions in force, whatever the reader's scope.
#[derive(Debug, Clone)]
pub struct InstructionsRead {
    pub since: Option<Mark>,
    pub limit: usize,
    pub cursor: String,
}

#[derive(Debug, Clone, Default)]
pub struct Page<T> {
    pub records: Vec<T>,
    pub next_cursor: String,
    pub as_of: Mark,
}

/// What a command's decision is handed: the account replayed from its
/// journal, and the head of its partition, from which its changes are
/// numbered.
pub type Decide<'a> = dyn FnMut(&Book, u64) -> Result<Decided> + 'a;

/// A decision: the entry, numbered, and the account after it.
pub struct Decided {
    pub entry: Entry,
    pub book: Book,
    pub changes: Changes,
    /// The command's answer, encoded, kept with the entry so a duplicate is
    /// answered with it (decisions/024).
    pub reply: Vec<u8>,
}

/// What a store tells of a batch's commits, once they commit (step 3d,
/// group commit): the epoch they committed under, and each decision in its
/// order in the partition.
pub type Committed = Box<dyn Fn(u64, &[&Decided]) + Send + Sync>;

/// What acting did.
pub enum Acted {
    /// The same command again, by its message identifier or its idempotency
    /// key: answered with the first's reply, nothing applied.
    Duplicate(Vec<u8>),
    Committed(Box<Decided>),
}

/// Where the book keeps its journal and projections.
pub trait Store: Send + Sync {
    /// The command path (W9.8). Under the account's partition lock, in one
    /// transaction: answer a duplicate with the first's reply; otherwise
    /// replay the account's journal, ask `decide` for the entry, append it,
    /// move the partition's head to its last number, and write the
    /// projections it changed. Nothing is decided against a projection.
    ///
    /// A key's scope is (account, sender, key) (M8 3.2): the same command
    /// under it again -- `request`, its encoding, the same -- by the same
    /// actor is a duplicate; another command, or the same by another actor,
    /// is refused, `REFUSAL_REASON_IDEMPOTENCY_CONFLICT`, nothing applied.
    /// The book's own acts, which this is, are kept under [`BOOK_SENDER`].
    fn act(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        decide: &mut Decide<'_>,
    ) -> Result<Acted> {
        self.act_stamped(
            account_id,
            message_id,
            idempotency_key,
            request,
            &Caller::book(),
            None,
            decide,
        )
    }

    /// [`Store::act`], for a command a plugin's sidecar stamped with its
    /// shard and epoch (step 3d, checkpoint 5, item 32): checked in the
    /// command's batch's transaction against `book_shard_fence`, a command
    /// under an epoch lower than its shard's held refused alone
    /// ([`StoreError::ShardFenced`]), a higher one raising it. None is the
    /// book's own act, or a one-pod instance's, which nothing checks. Its
    /// key and message identifier are its `caller`'s (M8 3.2, 3.9).
    #[allow(clippy::too_many_arguments)]
    fn act_stamped(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        caller: &Caller,
        shard: Option<&ShardStamp>,
        decide: &mut Decide<'_>,
    ) -> Result<Acted>;

    /// A plugin shard's epoch raised to `epoch` where this group's
    /// databases hold it lower -- a take the lake's control writer asked it
    /// to raise -- and the epoch held after (step 3d, checkpoint 5, item 32).
    fn raise_shard(&self, instance: &str, shard: u32, epoch: u64) -> Result<u64> {
        let _ = (instance, shard, epoch);
        Err(StoreError::Unavailable(
            "this store keeps no shard epochs: a writer does".into(),
        ))
    }

    /// Have `observer` told of each batch's commits, in order, once they
    /// commit (step 3d, group commit), with the epoch they were committed
    /// under -- the head's, as the commit itself read it, never the
    /// writer's read again after it (M2 7.1 I1) -- and answer whether this
    /// store tells it. A store that commits tells; one that answers false
    /// commits nothing (a reader), and nothing of it is told.
    fn on_commit(&self, observer: Committed) -> bool {
        let _ = observer;
        false
    }

    /// Whether this store's writer group writes `account_id`'s partition
    /// (step 3d; section 6.3): a book of another group's is never held in
    /// this member's memory, which that group's commits never reach.
    fn writes(&self, account_id: &str) -> bool {
        let _ = account_id;
        true
    }

    /// How many times this member's view of the writer groups has named a
    /// partition another owner (step 3d): what a book held in memory is
    /// kept by, since a partition moved away and back was written by
    /// another group meanwhile. 0 where no view is kept.
    fn owner_changes(&self) -> u64 {
        0
    }

    /// The writer group `account_id`'s commands are its owner's by, decided
    /// from its placement as this store last found it, never read from the
    /// record (step 3d): none with one writer group.
    fn writer_group_of(&self, account_id: &str) -> Option<u32> {
        let _ = account_id;
        None
    }

    /// What this member answers a request addressed to an owner value about
    /// `partition` or an account in it, before any work on it (M5 5.3's table):
    /// served, or refused "not the owner" with the facts said
    /// ([`meridian_bus::routing::asked`]). An act is asked by its store
    /// itself; this is a request's that does more than act. Every store says
    /// its own: a default would answer for one that reads the record.
    fn answers_as_routed(&self, partition: &str) -> Result<()>;

    /// The owner the ownership record names for `partition`, another
    /// group's, for a request to be sent it: its group and its token.
    /// `group`, which this member was refused `partition` for, with no
    /// token, where no record is wired or it does not answer.
    fn owner_named(&self, partition: &str, group: u32) -> meridian_pb::v1::OwnershipFacts {
        meridian_changes::owning::facts(partition, None, None, Some(group))
    }

    /// An account's move settled where it crossed databases (step 3d;
    /// section 6.4, "a move between databases copies the data"): once its
    /// open is journalled in the new partition's database, every other
    /// database lets go of what it projected of the account, keeping its
    /// entries. Idempotent; nothing for a store of one database.
    fn settle_move(&self, account_id: &str) -> Result<()> {
        let _ = account_id;
        Ok(())
    }

    /// The newest change of an account's row in the ownership record, by its
    /// sequence (M2 4.5; DL 2026-12-25, "CTO batch 1225v", 1): a move reads
    /// it before the account's journal, and names it at its switch. None
    /// where the record holds no change of it, and where none is wired.
    fn last_change(&self, account_id: &str) -> Result<Option<i64>> {
        let _ = account_id;
        Ok(None)
    }

    /// An account's move switched in the ownership record (M2 4.2's last
    /// paragraph, 4.5; DL 2026-12-20, 4e option B): its row moved from
    /// `from` to `to` after its close and before its open, by the holder of
    /// the seat of `from`'s writer group, and only while the account's newest
    /// change is `read` ([`Self::last_change`]): whether this call switched
    /// it. Nothing where no record is wired.
    fn switch_account(
        &self,
        account_id: &str,
        from: &str,
        to: &str,
        read: Option<i64>,
    ) -> Result<bool> {
        let _ = (account_id, from, to, read);
        Ok(false)
    }

    /// The writer group that owns `partition`, as this store last read it
    /// (step 3d): 0 with one group.
    fn group_of_partition(&self, partition: &str) -> u32 {
        let _ = partition;
        0
    }

    /// Why an account's move to `target_partition` must wait for the book's
    /// rollout (step 3d; ruled 2026-11-15): the member seen lately that
    /// runs another revision than this one, where the move would take the
    /// account to another database -- a member reading fewer databases
    /// would answer the account where it was as empty. None where nothing
    /// holds it: within one database, or every member seen has rolled.
    fn rollout_holds(&self, account_id: &str, target_partition: &str) -> Result<Option<String>> {
        let _ = (account_id, target_partition);
        Ok(None)
    }

    /// An account's move warmed (step 3d; section 6.8): where its target
    /// partition is in another database, the account's entries copied there
    /// before the close, and the copy compared with the source (VDiff). None
    /// within one database, where the target reads the same rows.
    fn warm_account(&self, account_id: &str, target_partition: &str) -> Result<Option<Warmed>> {
        let _ = (account_id, target_partition);
        Ok(None)
    }

    /// The records the `~control` journal owes (step 3d; section 6.3,
    /// option (c)): each takeover and finding kept beside the journal and
    /// not yet in it, and each partition whose writer group is not the one
    /// its last assignment named. A store keeping none owes none.
    fn control_records_owed(&self) -> Result<Vec<crate::control::Owed>> {
        Ok(Vec::new())
    }

    /// An `IntegrityFinding` kept beside the journal where this member
    /// writes (`book_integrity_finding`), once by its (partition, sequence,
    /// words), for the control journal to record (M8 4.3): what the
    /// conservation check found. A store that keeps none says so.
    fn keep_finding(
        &self,
        finding: &meridian_changes::integrity::Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        let _ = (finding, found_at_ns);
        Err(StoreError::Unavailable(
            "this store keeps no integrity finding".into(),
        ))
    }

    /// A record owed to `~control` kept where this member writes, by its
    /// key, for the control partition's group to journal (step 3d;
    /// `book_control_owed`, approved 2026-11-14): this member does not write
    /// `~control`. Idempotent by the key. A store of one writer group, which
    /// journals each itself, keeps none.
    fn owe_control(&self, record: &crate::control::Owed, kept_at_ns: i64) -> Result<()> {
        let _ = (record, kept_at_ns);
        Err(StoreError::Unavailable(
            "this store keeps no record owed to the control journal".into(),
        ))
    }

    /// Whether `account_id` is to be placed before its first act (step 3d;
    /// section 6.3): an account the store has not placed, where it has more
    /// than one partition. Never the book's own keys.
    fn placement_needed(&self, account_id: &str) -> Result<bool> {
        let _ = account_id;
        Ok(false)
    }

    /// Place `account_id` by `key` -- its owner label, else its ID -- where
    /// nothing placed it yet, and answer its partition; an account placed
    /// already keeps its own, whatever the key.
    fn place_first(&self, account_id: &str, key: &str) -> Result<String> {
        let _ = (account_id, key);
        Ok(FIRST_PARTITION.to_string())
    }

    /// How many partitions the book places accounts over (step 3d;
    /// `bor.partitions`): 1, the default, and a booking is as it always was.
    fn partition_count(&self) -> u32 {
        1
    }

    /// The partition `account_id` is in, where it is placed.
    fn partition_of(&self, account_id: &str) -> Option<String> {
        let _ = account_id;
        None
    }

    /// [`Self::partition_of`], refused where what it asks does not answer:
    /// never taken for "not placed" (M2 section 5 rule 8; T12).
    fn partition_now(&self, account_id: &str) -> Result<Option<String>> {
        Ok(self.partition_of(account_id))
    }

    /// An account's journal, in order.
    fn journal(&self, account_id: &str) -> Result<Vec<Entry>>;

    /// The writer's epoch, adopted from the `control` partition where none
    /// was yet (step 3a): what a starting book does before its first
    /// command; a store not started as a writer adopts its own at its
    /// first. At one writer group, a starting writer takes over every
    /// partition held at another epoch, as several groups' does (ruled
    /// 2026-11-18): the count was lowered.
    fn adopt(&self) -> Result<u64>;

    /// The epoch this store's commands commit under; 0 before it adopted one.
    fn epoch(&self) -> u64;

    /// Take the book over: raise every partition's epoch in one transaction,
    /// record who took it over and why (step 3b, `WriterTookOver`), and
    /// adopt it. Every command another writer commits under the old one is
    /// refused.
    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64>;

    /// Hold no token and no identity of a take from here: what a member's
    /// store does where its attempt at the seat did not come through (the
    /// take-over's rule A, CTO 2026-12-24), whichever of its databases'
    /// raises committed. Called in one place, where the attempt is given up
    /// (`seated_and_raised`, crates/member/src/member/taking.rs): a failed
    /// [`Store::take_over`] keeps its take, for a raise sent and not
    /// answered. Until its next take it follows no timeline and re-takes
    /// nothing.
    fn forget_taken(&self);

    /// The `control` partition's epoch now, as the record says (step 3b): a
    /// writer steps down once it moves past its own.
    fn head_epoch(&self) -> Result<u64>;

    /// The token its commits go under, both parts (M2 3.1); absent before
    /// it adopted one. A store whose heads carry no generation answers its
    /// epoch at generation 0.
    fn token(&self) -> meridian_changes::token::Token;

    /// Its writer group's head now, as its database says, compared with
    /// `held` in the statement that reads it: what M2 section 5 rule 5's
    /// bound reads past the bound to confirm the token held
    /// ([`meridian_changes::held::Bound`]). Read where
    /// [`Store::head_epoch`] reads, at generation 0 where the heads carry
    /// none.
    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown>;

    /// The token its commits in `partition` go under in store database
    /// `database` (M2 2.3: a token per item); absent where it has none.
    fn partition_token(&self, partition: &str, database: usize) -> meridian_changes::token::Token;

    /// [`Store::head_shows`], of `partition`'s own head in store database
    /// `database`: never `Held` where a move let it go
    /// ([`meridian_changes::held::items`]).
    fn partition_shows(
        &self,
        partition: &str,
        database: usize,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown>;

    /// Follow the database's timeline (contract v30, stage C; the
    /// resilience spec's section 3): on a new one every partition's epoch
    /// raised as a takeover raises it and adopted, the takeover recorded
    /// with that cause. A store with no database never moves.
    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        Ok(meridian_changes::timeline::Timeline::Same)
    }

    /// A page of `partition`'s change log after `after` (step 3a): its
    /// journal's entries in sequence, each one change, at most `most_bytes`.
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError>;

    /// The bodies of the named entries of an account's journal (contract
    /// v26, W9.10), each with its entry: what a decision asks for that the
    /// book does not hold. An entry the journal does not have is left out.
    fn bodies(
        &self,
        account_id: &str,
        entry_ids: &[String],
    ) -> Result<Vec<(String, crate::journal::Body)>> {
        Ok(self
            .journal(account_id)?
            .into_iter()
            .filter(|entry| entry_ids.contains(&entry.entry_id))
            .map(|entry| (entry.entry_id, entry.body))
            .collect())
    }

    /// An account's book as its journal stands: from contract v25 (W9.10)
    /// from its latest snapshot and the journal's tail where the store keeps
    /// snapshots, else replayed whole.
    fn book(&self, account_id: &str) -> Result<crate::book::Book> {
        let entries = self.journal(account_id)?;
        let partition = entries
            .first()
            .map(|entry| entry.partition.clone())
            .unwrap_or_else(|| first_partition_of(account_id).to_string());
        crate::book::Book::replay_lean(account_id, &partition, &entries)
    }

    /// The same, never from a copy a writer holds, which can be behind the
    /// head of its partition (M2 section 5, rule 5): what a read marked by
    /// the heads is made of.
    fn book_in_record(&self, account_id: &str) -> Result<crate::book::Book> {
        self.book(account_id)
    }

    /// The book's health per account (W9.10, contract v25; ruling 155): its
    /// journal's length, the entries a command replays after its latest
    /// snapshot, and when that snapshot was taken -- `only` that account, or
    /// the accounts after `after` in order, at most `limit`. A store keeping
    /// no snapshots replays the whole journal, and says so.
    fn book_health(
        &self,
        only: Option<&str>,
        after: &str,
        limit: usize,
    ) -> Result<Vec<meridian_domain::v1::AccountBookHealth>> {
        let mut out = Vec::new();
        for account in self.accounts()? {
            if account.as_str() <= after || only.is_some_and(|only| only != account) {
                continue;
            }
            if out.len() == limit {
                break;
            }
            let entries = self.journal(&account)?.len() as u64;
            out.push(meridian_domain::v1::AccountBookHealth {
                account_id: account,
                journal_entries: entries,
                entries_since_snapshot: entries,
                last_snapshot_at_ns: 0,
            });
        }
        Ok(out)
    }

    /// An account's book at the end of a business date as known at a
    /// watermark (W9.10, Q22): the entries numbered at or below `at` on the
    /// account's partition, those effective on or before `until`, from the
    /// latest snapshot that holds none later where the store keeps them.
    /// `at` is the partition's watermark as a read names it per partition.
    fn book_as_of(
        &self,
        account_id: &str,
        at: &Mark,
        until: Option<&str>,
    ) -> Result<crate::book::Book> {
        let entries = self.journal(account_id)?;
        let partition = entries
            .first()
            .map(|entry| entry.partition.clone())
            .unwrap_or_else(|| FIRST_PARTITION.to_string());
        let at = at.get(&partition).map_or(0, |at| at.sequence);
        crate::book::Book::as_of(account_id, &partition, &entries, Some(at), until)
    }

    /// Every account the book holds an entry for.
    fn accounts(&self) -> Result<Vec<String>>;

    /// The accounts this member reaches ([`InReach`]): what work is made
    /// over that is decided from each account alone, and marks nothing done
    /// for the whole book.
    fn accounts_in_reach(&self) -> Result<InReach> {
        Ok(InReach {
            accounts: self.accounts()?,
            left: 0,
        })
    }

    /// The head of every partition, as one read sees them.
    fn heads(&self) -> Result<Mark>;

    /// The head of each of `partitions`, one the store does not hold absent:
    /// what a read's `read_after` waits on. A store of several databases
    /// asks each partition's own and no other.
    fn heads_of(&self, partitions: &[String]) -> Result<Mark> {
        let mut heads = self.heads()?;
        heads.retain(|partition, _| partitions.contains(partition));
        Ok(heads)
    }

    /// The `control` partition's head, none where the store holds none:
    /// read where that partition is kept and nowhere else, database 0 of
    /// several, so an act on an item in one database never waits for
    /// another that is silent (M2 6.2; PR 257, run 51484592394).
    fn control_head(&self) -> Result<Option<u64>> {
        Ok(self.heads()?.get(CONTROL_PARTITION).map(|at| at.sequence))
    }

    /// The control sequence an entry no instruction governs records: the one
    /// in force, or the last this member read where a store of several
    /// databases does not read it. No act is decided on it
    /// ([`crate::kill_gate::read_control`] is what a covered act reads).
    fn control_sequence(&self) -> Result<u64> {
        Ok(self.control_head()?.unwrap_or(0))
    }

    /// Accounts holding a position, tombstones aside, under an instrument.
    fn accounts_holding(&self, instrument_id: &str) -> Result<Vec<String>>;

    /// Every instrument ID a position or an open break is held under, each
    /// once, in order: what the sweep asks the instrument store about, for a
    /// record merged into another while the book was not listening (W9.9).
    fn instruments_held(&self) -> Result<Vec<String>>;

    fn positions(&self, read: &PositionsRead) -> Result<Page<BookPosition>>;
    fn breaks(&self, read: &BreaksRead) -> Result<Page<Break>>;
    fn figures(&self, read: &FiguresRead) -> Result<Page<AccountFigures>>;
    fn attributes(&self, read: &AttributesRead) -> Result<Page<AccountAttributes>>;

    /// Rebuild every projection from the journal (`meridian-bor rebuild`),
    /// and say how many entries were replayed.
    fn rebuild(&self) -> Result<usize>;

    /// Each code's cash instrument as resolved (contract v18), its own
    /// record.
    fn cash_instruments(&self) -> Result<Vec<meridian_domain::money::Resolution>>;

    /// Keep a code's resolution, once: a code resolved already is left.
    fn keep_cash_instrument(&self, resolution: &meridian_domain::money::Resolution) -> Result<()>;

    /// Every ISO 4217 code an amount or a base currency the book holds is in.
    fn currency_codes(&self) -> Result<Vec<String>>;

    // ── The order path (W11, contract v22) ──

    /// The account a record named by its ID alone is in, where the book
    /// holds it.
    fn owner(&self, record: Record, id: &str) -> Result<Option<String>>;

    fn orders(&self, read: &OrdersRead) -> Result<OrdersPage>;
    fn order_history(&self, read: &HistoryRead) -> Result<Page<meridian_domain::v1::EntryMeta>>;
    fn locates(&self, read: &LocatesRead) -> Result<Page<meridian_domain::v1::Locate>>;
    fn instructions(
        &self,
        read: &InstructionsRead,
    ) -> Result<Page<meridian_domain::v1::TradingInstruction>>;

    /// Each live order whose own time in force ended at or before `now_ns`
    /// and is not yet ending, with its account (W11.13), and what of the
    /// book was not read for them.
    fn expiring(&self, now_ns: i64) -> Result<Expiring>;

    // ── Booking (W11.26 to W11.37, contract v24) ──

    fn bookings(&self, read: &BookingsRead) -> Result<Page<meridian_domain::v1::Booking>>;
    fn alerts(&self, read: &AlertsRead) -> Result<Page<meridian_domain::v1::Alert>>;

    /// The live block orders naming `member_order_id`, each with its account
    /// (W11.1): a member in one is refused another.
    fn blocks_naming(&self, member_order_id: &str) -> Result<Vec<(String, String)>>;

    /// Every live order with its instrument, across the deployment: what the
    /// escape hatch's count reads (W11.37), naming no account to its reader.
    fn live_order_instruments(&self) -> Result<Vec<String>>;
}
