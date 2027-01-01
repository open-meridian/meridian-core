//! What the lake's store keeps, and what any store of it must provide.
//!
//! One writer per dataset partition: a batch takes its partition's head and
//! numbers its rows from it in its own transaction, so the numbers have no
//! holes. A row is never updated: a changed value under a row key held is a
//! new version, and an identical one changes nothing.

use std::collections::BTreeMap;

use meridian_changes::serving::is_unanswered;
use meridian_domain::date::Date;
use meridian_domain::v1::{
    DateCheck, DateCheckReason, EntitlementsChangedEvent, ObservationsWantedEvent, QualityState,
    SourcePriority,
};

use crate::row::{DataType, Observation};
pub use meridian_changes::shard_fence::{ShardFenced, ShardStamp, CONTROL_SHARD_TOOK_OVER};
use meridian_changes::{Change, ReadChangesReply, ReadError};

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the lake's store is unavailable: {0}")]
    Unavailable(String),

    /// A write to a range this store holds and does not serve, for a reason
    /// read that may last until a person acts: placed in another writer group
    /// by the ownership record, short of its last move's close, open in two
    /// databases, or its place in the stream lost
    /// ([`meridian_changes::Fence::hold_stated`]). Said as
    /// [`StoreError::Unavailable`] is; never a store that did not answer.
    #[error("the lake's store is unavailable: {0}")]
    Unserved(String),

    /// A read of one dataset that no wait makes room for in its database's
    /// lock table: refused TOO_WIDE with its facts, in the bus's own words.
    /// Its service names the dataset's place in the request
    /// ([`StoreError::of_a_read`]).
    #[error("{words}")]
    TooWide { dataset: String, words: String },

    #[error("{0}")]
    SchemaAhead(String),

    /// A commit refused by its partition's epoch: another writer took the
    /// lake over, and this one steps down (step 3a; ruling 1060).
    #[error("{0}")]
    Fenced(#[from] meridian_changes::Fenced),

    /// A write-ahead batch refused because the store's position in the
    /// stream is not the one the batch follows (the `ha` profile; the
    /// resilience spec's section 4): the database failed over and lost the
    /// commits after it, or another writer moved it. The writer reads the
    /// position again and goes on from there.
    #[error("{0}")]
    PositionMoved(String),

    /// A write to a dataset another writer group owns (step 3d; the
    /// resilience spec's section 6.7): handed to that group's writer.
    #[error("dataset {partition} is writer group {group}'s to write; this member's group does not own it")]
    NotOwned { partition: String, group: u32 },

    /// A write routed here by an owner value (M5 5.3), of a range the record
    /// gives this member's group under a token this writer does not hold:
    /// its seat another's, or a newer owner known to the asker alone.
    #[error(
        "range {partition} is writer group {group}'s, under a token this member does not hold"
    )]
    NotThisWriters { partition: String, group: u32 },

    /// A write routed here by an owner value (M5 5.3), of a range this
    /// writer holds no token for, or one below the asker's, the record
    /// unread: "not the owner", naming none.
    #[error(
        "range {partition} is not held here under the token asked by, and its owner is not known: \
         {unread}"
    )]
    OwnerUnread { partition: String, unread: String },

    /// A write to a range a move is switching (step 3d; section 6.8, the
    /// hold): tried again until the switch ends, at most
    /// `moves.holdSeconds`, then refused with a retry-after: UNAVAILABLE
    /// where it was addressed to an owner value (M5 5.5), else OVERLOADED.
    #[error("{0}")]
    Held(String),

    /// Refused since the ownership record did not answer for the write's item,
    /// its seat: nothing said of whose it is, and
    /// nothing recorded (M2 6.1). In words, and UNAVAILABLE with a
    /// retry-after where it was addressed to an owner value (M5 5.3).
    #[error("the lake's store is unavailable: {0}")]
    RecordUnread(String),

    /// Refused for load, OVERLOADED with a retry-after whatever it was
    /// addressed to: a write its database's lock table has no room for yet
    /// ([`crate::gate`]); a batch refused twice for more month tables than its
    /// transaction makes (v31a.17), made before it is asked again; and a
    /// count of the listing that is being read or could not be.
    #[error("{0}")]
    Overloaded(String),

    /// Refused for load as [`Self::Overloaded`] is, since none of its
    /// database's sessions was free in the time its request gives one (M3
    /// 4.5, check 3): never tried again within a hold, since that wait was
    /// what its caller had for one.
    #[error("{0}")]
    NoneFree(String),

    /// `refused` as it was tried again, after a transaction of it failed as
    /// `failed` says and may have committed: said as a store that did not
    /// answer, in the refusal's own words.
    #[error(
        "the lake's store is unavailable: the write may be recorded, so ask again: its \
         transaction failed ({failed}), and tried again it was refused: {refused}"
    )]
    MayBeRecorded {
        failed: String,
        refused: Box<StoreError>,
    },

    /// A write that may take more locks than its database's lock table has
    /// room for ([`crate::gate`]): refused OVERLOADED with a long
    /// retry-after, never for good, until the server's setting is raised.
    #[error("{0}")]
    PastLockBudget(String),

    /// A restatement that changes its row key's valid time or first subject
    /// (step 3d; the-lake rule 5, ruled 2026-11-12): refused
    /// INVALID_ARGUMENT naming the field, `field` its path within the row
    /// (`meta.valid_from_ns`, `meta.subjects[0].entity_id`). The plugin
    /// cancels the old key and records a new one.
    #[error("{words}")]
    KeyFixed {
        data_type: DataType,
        row_key: String,
        field: &'static str,
        words: String,
    },

    /// A partition act refused, naming the field (step 3d; section 6.1):
    /// `SplitPartition`'s INVALID_ARGUMENT naming `partition`.
    #[error("{words}")]
    Invalid { field: &'static str, words: String },

    /// A write refused by its plugin shard's epoch (step 3d, checkpoint 5,
    /// item 32): another pod took the shard and the lake has seen its
    /// epoch. FAILED_PRECONDITION, REFUSAL_REASON_SHARD_FENCED; nothing of
    /// the part is recorded, and its sidecar exits.
    #[error("{0}")]
    ShardFenced(#[from] ShardFenced),

    /// A well-formed act the store's state refuses until a person changes
    /// it, naming the field (the second review of v31a-core-2, finding 3):
    /// a shard's take whose epoch is held at the most one is.
    /// FAILED_PRECONDITION.
    #[error("{words}")]
    FailedPrecondition { field: &'static str, words: String },
}

/// The rows a removal takes: those recorded before a time, and why.
#[derive(Debug, Clone)]
pub struct Past {
    pub recorded_before_ns: i64,
    pub why: String,
}

/// What a write is refused with where its rows' ranges could not be read
/// ([`crate::service::ranges_of_rows`]).
const RANGE_UNREAD: &str = "the ranges its rows go to could not be read";

/// What a write is refused with where another database recorded a part of
/// its dataset's rows ([`StoreError::in_part`]).
const IN_PART: &str = "some rows of its dataset are recorded, or served where nothing is kept, \
                       and others not";

impl StoreError {
    /// This refusal of a part of a dataset's rows, another database having
    /// recorded the rest: one that would say nothing was recorded, by a
    /// retry-after with no reason, says that some are and carries none. One
    /// held, or refused for load, stays so, since it is tried again within
    /// the hold.
    pub(crate) fn in_part(self) -> Self {
        match self {
            StoreError::Held(words) => StoreError::Held(format!("{IN_PART}: {words}")),
            StoreError::Overloaded(words) => StoreError::Overloaded(format!("{IN_PART}: {words}")),
            StoreError::NoneFree(words) => StoreError::NoneFree(format!("{IN_PART}: {words}")),
            StoreError::PastLockBudget(words) => {
                StoreError::Unavailable(format!("{IN_PART}: {words}"))
            }
            StoreError::MayBeRecorded { failed, refused } => StoreError::MayBeRecorded {
                failed,
                refused: Box::new(refused.in_part()),
            },
            StoreError::Unavailable(words) if !words.contains(RANGE_UNREAD) => {
                StoreError::Unavailable(words)
            }
            StoreError::Unavailable(_) | StoreError::RecordUnread(_) | StoreError::Fenced(_) => {
                StoreError::Unavailable(format!("{IN_PART}: {self}"))
            }
            other => other,
        }
    }

    /// Whether it refuses a write for now, before it is looked up, by a
    /// retry-after that says nothing of it was recorded.
    pub(crate) fn is_for_now(&self) -> bool {
        matches!(
            self,
            StoreError::Held(_)
                | StoreError::Overloaded(_)
                | StoreError::NoneFree(_)
                | StoreError::RecordUnread(_)
                | StoreError::PastLockBudget(_)
        )
    }

    /// What refuses a write whose earlier transaction `failed` with its
    /// outcome not known: one refused before it is looked up is not known to
    /// be nowhere. Any other refusal is what it is.
    // INTERIM(v33): A write, or a part of it, refused as another writer group's, as fenced, or as its rows' ranges could not be read, after a transaction of it whose outcome is not known, is said plainly, not as one that may be recorded; sent again it is found unchanged. Ended when the unknown outcome is carried beside the refusal.
    pub(crate) fn after_unknown(self, failed: &str) -> StoreError {
        match self {
            for_now if for_now.is_for_now() => StoreError::MayBeRecorded {
                failed: failed.to_string(),
                refused: Box::new(for_now),
            },
            other => other,
        }
    }

    /// What a transaction of the write failed as where it may have
    /// committed: none for one refused before it was sent.
    pub(crate) fn unknown(&self) -> Option<String> {
        match self {
            StoreError::MayBeRecorded { failed, .. } => Some(failed.clone()),
            StoreError::Unavailable(words)
                if !meridian_changes::is_not_served(words) && !words.contains(RANGE_UNREAD) =>
            {
                Some(words.clone())
            }
            _ => None,
        }
    }

    /// Whether it is refused for load, by either kind.
    pub(crate) fn is_for_load(&self) -> bool {
        matches!(self, StoreError::Overloaded(_) | StoreError::NoneFree(_))
    }

    /// Whether the write is routed again for as long as a move's hold lasts:
    /// held, refused for load but for want of a session
    /// ([`Self::NoneFree`]), or another group's.
    pub(crate) fn is_held(&self) -> bool {
        match self {
            StoreError::Held(_) | StoreError::Overloaded(_) | StoreError::NotOwned { .. } => true,
            StoreError::MayBeRecorded { refused, .. } => refused.is_held(),
            _ => false,
        }
    }

    /// A write of `dataset` whose rows' ranges were not read, to be asked
    /// again. Why is said in the log, not here: the bus reads a cancelled
    /// query's words as a write refused for load.
    pub(crate) fn range_unread(dataset: &str, failed: &StoreError) -> StoreError {
        tracing::warn!(dataset, %failed, "{RANGE_UNREAD}");
        StoreError::Unavailable(format!(
            "dataset {dataset}: {RANGE_UNREAD}, so nothing says which writer group records them: \
             ask again"
        ))
    }

    /// As a look or a raise says it, no one request's to be answered: its
    /// callers read an ownership record that is silent as a database that is.
    pub(crate) fn at_a_raise(self) -> Self {
        match self {
            StoreError::RecordUnread(words) => StoreError::Unavailable(words),
            failed => failed,
        }
    }

    /// As the bus carries it to the caller of a read of `sources`: one too
    /// wide names the dataset's own place in the request, where the request
    /// named it, and no field where it did not. Every read's request keeps
    /// its choice in the same field. One a database, or the ownership record,
    /// did not answer ([`is_unanswered`]) is told as an unread record is, with
    /// its retry-after: a read is safe to send again whole, the switch or the
    /// want it left found as it was made. So is one refused for load.
    pub(crate) fn of_a_read(&self, sources: &meridian_domain::v1::SourceChoice) -> String {
        let words = self.to_string();
        let dataset = match self {
            Self::TooWide { dataset, .. } => dataset,
            Self::Unavailable(said) | Self::RecordUnread(said) if is_unanswered(said) => {
                return Self::RecordUnread(said.clone()).on_the_bus();
            }
            Self::Overloaded(said) | Self::NoneFree(said) => {
                return Self::Overloaded(said.clone()).on_the_bus();
            }
            _ => return words,
        };
        let at = sources.named_datasets.iter().position(|of| of == dataset);
        let at = at.map(|n| format!("sources.named_datasets[{n}]"));
        meridian_bus::refusal_also_naming(&words, at.as_slice())
    }

    /// As the bus carries it to the writer's caller: held past the hold,
    /// UNAVAILABLE with a retry-after where the broker delivered it (M5
    /// 5.5), else OVERLOADED with one (section 6.8), or in plain
    /// words where it needs an item its move has not opened; refused for
    /// load, OVERLOADED with a retry-after; a plugin shard's
    /// epoch passed, SHARD_FENCED, and its sidecar exits (step 3d,
    /// checkpoint 5, item 32); this writer fenced, UNAVAILABLE with
    /// retry-after 1, to be asked again (items 110 and 120; review-c5n5
    /// F1); a precondition, FAILED_PRECONDITION naming its field; every
    /// other failure as the store said it.
    pub fn on_the_bus(self) -> String {
        let asked = meridian_bus::routing::asked::now().is_some();
        match self {
            StoreError::NoneFree(words) => StoreError::Overloaded(words).on_the_bus(),
            // Recorded in part: never marked to be asked again whole. Not
            // addressed to an owner value, one held is OVERLOADED as ever.
            StoreError::Unavailable(words) if words.contains(IN_PART) => {
                meridian_bus::refusal_with_status(
                    meridian_bus::RefusalStatus::Unavailable,
                    &[],
                    words,
                )
            }
            StoreError::Held(words) | StoreError::Overloaded(words)
                if asked && words.contains(IN_PART) =>
            {
                StoreError::Unavailable(words).on_the_bus()
            }
            StoreError::MayBeRecorded { .. } => unmarked(&self),
            // A request the broker delivered, its hold ended first (M5 5.5).
            StoreError::Held(words) if meridian_bus::routing::asked::delivered() => {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    meridian_changes::moves::HELD_RETRY_SECONDS,
                    words,
                )
            }
            // Delivered by the broker, and the ownership record unread (M2
            // 6.1): UNAVAILABLE, its retry-after.
            StoreError::RecordUnread(_) if meridian_bus::routing::asked::delivered() => {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    meridian_changes::moves::HELD_RETRY_SECONDS,
                    self,
                )
            }
            // An item its move let go and has not opened, past the hold:
            // refused naming it and why (M2 4.2 step 5; DL 2026-12-19).
            StoreError::Held(words) if meridian_changes::is_not_served(&words) => words,
            StoreError::Held(words) | StoreError::Overloaded(words) => {
                meridian_bus::refusal_retrying(
                    meridian_pb::v1::RefusalReason::Overloaded as i32,
                    meridian_changes::moves::HELD_RETRY_SECONDS,
                    words,
                )
            }
            StoreError::PastLockBudget(words) => meridian_bus::refusal_retrying(
                meridian_pb::v1::RefusalReason::Overloaded as i32,
                PAST_LOCK_BUDGET_RETRY_SECONDS,
                words,
            ),
            StoreError::ShardFenced(fenced) => {
                meridian_bus::refusal(meridian_pb::v1::RefusalReason::ShardFenced as i32, fenced)
            }
            StoreError::Fenced(fenced) => fenced.on_the_bus(),
            // A row's range not read: refused naming the dataset, to be
            // asked again (M2 section 5 rule 8), after its retry-after where
            // it was addressed to an owner value.
            StoreError::Unavailable(words)
                if words.contains(RANGE_UNREAD)
                    && meridian_bus::routing::asked::now().is_some() =>
            {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    meridian_changes::moves::HELD_RETRY_SECONDS,
                    words,
                )
            }
            StoreError::Unavailable(words) if words.contains(RANGE_UNREAD) => {
                meridian_bus::refusal_with_status(
                    meridian_bus::RefusalStatus::Unavailable,
                    &[],
                    words,
                )
            }
            // Routed here and not this writer's (M5 5.3): never handed on.
            StoreError::NotThisWriters { .. } | StoreError::OwnerUnread { .. } => {
                meridian_bus::routing::asked::not_the_owner(self)
            }
            // On `any`, its owner not read from the record: to be asked
            // again, never named from this member's own view.
            StoreError::NotOwned { .. } if meridian_bus::routing::asked::delivered() => {
                use meridian_bus::routing::asked;
                match asked::now().is_some() || asked::noted().is_some() {
                    true => asked::not_the_owner(self),
                    false => meridian_bus::refusal_status_retrying(
                        meridian_bus::RefusalStatus::Unavailable,
                        meridian_changes::moves::HELD_RETRY_SECONDS,
                        self,
                    ),
                }
            }
            StoreError::FailedPrecondition { field, words } => meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::FailedPrecondition,
                &[field.to_string()],
                words,
            ),
            other => other.to_string(),
        }
    }
}

/// `failed` in its words, for an answer that says its rows are, or may be,
/// recorded: without the database's mark of a cancelled query, or of a full
/// lock table, which the bus reads anywhere in an answer as a write
/// recorded nowhere, to be sent again.
pub(crate) fn unmarked(failed: &StoreError) -> String {
    failed.to_string().replace("[sqlstate ", "[")
}

/// The retry-after of a write past its database's whole lock budget: an
/// admin raises a setting and starts the server again before it is recorded.
const PAST_LOCK_BUDGET_RETRY_SECONDS: u32 = 60;

/// The shard stamp of a batch's part at `place`: none where the part was
/// sent by no shard, or the batch names none ([`WriteAheadBatch::shards`]).
pub fn shard_at(shards: &[Option<ShardStamp>], place: usize) -> Option<&ShardStamp> {
    shards.get(place).and_then(Option::as_ref)
}

/// The field a restated row's valid time is refused by (the-lake rule 5),
/// within the row: kept exact, since SDK 0.36.3's `SeriesTimes` reads a
/// series re-send refused naming `series[i].meta.valid_from_ns` as recorded.
pub const VALID_TIME_FIELD: &str = "meta.valid_from_ns";

/// The field a restated row's first subject is refused by, within the row.
pub const FIRST_SUBJECT_FIELD: &str = "meta.subjects[0].entity_id";

pub type Result<T> = std::result::Result<T, StoreError>;

/// What a store that keeps no write-ahead position answers: a reader's.
fn no_write_ahead() -> StoreError {
    StoreError::Unavailable("this member keeps no write-ahead position: the writer does".into())
}

/// Which valid time a read asks about (W10.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum When {
    /// The latest in force at a valid time; 0 for now.
    Latest { at_ns: i64 },
    /// A business date's.
    BusinessDate(Date),
    /// A valid-time range, from inclusive to until exclusive.
    Range { from_ns: i64, until_ns: i64 },
    /// The rows each dataset partition named recorded after its sequence
    /// there, whatever their valid time (contract v19, W10.6; the plan's
    /// Q33): how a reader that lost trades catches up. A partition not named
    /// answers nothing.
    After(BTreeMap<String, u64>),
}

/// What a store reads: the rows of these datasets about these subjects, as
/// of a recorded time, each row key at its version in force then.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    pub datasets: Vec<String>,
    pub subjects: Vec<String>,
    pub data_type: DataType,
    /// Prices' kinds; empty for every kind.
    pub kinds: Vec<i32>,
    /// Bars' length; 0 for every length.
    pub interval_ns: i64,
    pub when: When,
    /// The recorded-time cut-off.
    pub as_of_ns: i64,
    /// A published-time cut-off (contract v27, W10.6); 0 for none. Given,
    /// the store answers each row key at its version in force by then, of
    /// those recorded by `as_of_ns` ([`crate::read::as_published`]), chosen
    /// as it reads: never every version held to choose from.
    pub published_as_of_ns: i64,
    /// A read of the latest that narrows its rows no further before the
    /// latest is chosen: the store may answer, of the rows it would, only
    /// each one's latest per subject, dataset, kind, venue, length, asset
    /// and point, and the latest of those not invalid, as the read chooses
    /// them ([`crate::read`]). A store may answer every row still.
    pub latest_only: bool,
}

/// The lake's place in its write-ahead stream (the `ha` profile; the
/// resilience spec's section 4): the last of the stream's sequences whose
/// writes the lake has recorded, and the stream's time for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteAheadPosition {
    pub sequence: u64,
    pub at_ns: i64,
}

/// Writes taken from the write-ahead stream, recorded as one: each part one
/// request's rows of one dataset that the lake keeps, in the stream's order,
/// and the position they take the lake to, committed with them.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WriteAheadBatch {
    /// The stream's name.
    pub stream: String,
    /// The position the writer last read or committed: the batch is refused
    /// [`StoreError::PositionMoved`] where the store holds another.
    pub after: Option<WriteAheadPosition>,
    /// The position the batch commits.
    pub through: WriteAheadPosition,
    pub parts: Vec<(String, Vec<Observation>)>,
    /// Each part's plugin shard and epoch, by the part's place, as its
    /// sidecar stamped the write (step 3d, checkpoint 5, item 32): checked
    /// in the batch's transaction, a part whose epoch is lower than the
    /// shard's held refused alone. A place past its end, or none, is a part
    /// sent by no shard.
    pub shards: Vec<Option<ShardStamp>>,
    /// Sequences the stream dropped before the lake took them, found by
    /// this batch: kept, so a later write naming one is known to follow a
    /// gap (W10.14).
    pub dropped: Vec<Dropped>,
    /// Each dataset's latest valid time the batch recorded: where a gap of
    /// it found later begins.
    pub valid: Vec<(String, i64)>,
    /// Each gap the batch found, as first recorded (W10.14): its own record,
    /// in the same transaction, so no gap found is lost with its batch.
    pub gaps: Vec<meridian_domain::v1::DatasetGap>,
    /// Each write of a dataset whose ranges span writer groups (step 3d;
    /// spec 6.7, ruled 2026-11-15): what this group's rows of it did, kept
    /// under the batch's stream and the write's sequence in the same
    /// transaction as the rows and the position, for the group answering
    /// the write to add.
    pub counted: Vec<Counted>,
}

/// One write's parts in a [`WriteAheadBatch`] whose counts are kept.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Counted {
    /// The write's sequence in the stream.
    pub sequence: u64,
    /// Its parts' places in the batch's `parts`.
    pub parts: Vec<usize>,
    /// What its parts committed in another database, before this batch,
    /// did.
    pub already: Counts,
    /// The field its request names its rows by, and every row's key in the
    /// write's order: what a refusal of a part names its row with.
    pub field: String,
    pub keys: Vec<(i16, String)>,
    /// The rows of its parts refused in another database, before this
    /// batch, by the lake's rule 5, and the first such refusal as the
    /// write's plugin hears it (`lake_write_ahead_part.refused` and
    /// `refused_detail`; ruled 2026-11-15).
    pub refused: u32,
    pub refused_detail: String,
}

/// A row key restated against the lake's rule 5, as the write's plugin
/// hears it: INVALID_ARGUMENT naming the field at the first row of the
/// write under that key (`series[3].meta.valid_from_ns`), `keys` every
/// row's key in the write's order. None for any other failure.
pub fn key_fixed_refusal(
    failed: &StoreError,
    field: &str,
    keys: &[(i16, String)],
) -> Option<String> {
    let StoreError::KeyFixed {
        data_type,
        row_key,
        field: path,
        words,
    } = failed
    else {
        return None;
    };
    let at = keys
        .iter()
        .position(|(code, key)| *code == data_type.code() && key == row_key)
        .unwrap_or(0);
    Some(meridian_bus::refusal_with_status(
        meridian_bus::RefusalStatus::InvalidArgument,
        &[format!("{field}[{at}].{path}")],
        words,
    ))
}

impl Counted {
    /// A part of this write refused by the lake's rule 5, its `rows` kept
    /// as refused with the first such refusal's words: what the group
    /// answering the write answers it with (ruled 2026-11-15). Nothing for
    /// any other failure.
    pub fn refuse(&mut self, failed: &StoreError, rows: usize) {
        if let Some(detail) = key_fixed_refusal(failed, &self.field, &self.keys) {
            self.refused += rows as u32;
            if self.refused_detail.is_empty() {
                self.refused_detail = detail;
            }
        }
    }

    /// Whether a row of this write found unchanged in a range is counted,
    /// `taken_from` the stream sequence the range's source had committed
    /// through when the range last moved to this group
    /// (`lake_partition.taken_from`; none where it never moved): its row in
    /// a write at or before that was committed, and counted, by the source,
    /// and the copy the move brought is what this group finds unchanged; in
    /// a later write it is a row sent again unchanged, which nobody has
    /// counted.
    pub fn counts_unchanged(&self, taken_from: Option<u64>) -> bool {
        taken_from.is_none_or(|taken| self.sequence > taken)
    }

    /// What `done`, a part of this write in `dataset`, did, as its group
    /// keeps it: every row recorded or restated, and each row found
    /// unchanged that [`Counted::counts_unchanged`]. A write this group
    /// takes again finds the rows its first take counted unchanged too:
    /// those are taken off where the part is kept, by what it holds
    /// already.
    pub fn did(&self, dataset: &str, done: &Recorded) -> Counts {
        let taken_from = |range: &str| {
            let of = |(named, _): &&(String, u64)| named == range;
            done.taken_from.iter().find(of).map(|(_, at)| *at)
        };
        let named: u32 = done.unchanged_in.iter().map(|(_, rows)| *rows).sum();
        // Rows found unchanged that no range was named for: the dataset's
        // own full range.
        let whole = (dataset.to_string(), done.unchanged.saturating_sub(named));
        let unchanged = done
            .unchanged_in
            .iter()
            .chain(std::iter::once(&whole))
            .filter(|(range, _)| self.counts_unchanged(taken_from(range)))
            .map(|(_, rows)| *rows)
            .sum();
        Counts {
            recorded: done.recorded,
            restated: done.restated,
            unchanged,
        }
    }

    /// [`Counted::did`], and `done` left counting the same: a row found
    /// unchanged that another take counted is not in the take's own answer
    /// either. A group keeps no part where its rows of a write did nothing
    /// it counts, and its answer is then the take's own: left as taken, the
    /// group answering a write it took again after its range moved in
    /// counted the row its source had counted (PR CI 43684440785's shape,
    /// its answering group the move's target: recorded 1, unchanged 1 for
    /// one row).
    pub fn did_and_answers(&self, dataset: &str, done: &mut Recorded) -> Counts {
        let did = self.did(dataset, done);
        done.unchanged = did.unchanged;
        did
    }
}

/// What a group's rows of one write did (`lake_write_ahead_part`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub recorded: u32,
    pub restated: u32,
    pub unchanged: u32,
}

impl Counts {
    pub fn of(done: &Recorded) -> Counts {
        Counts {
            recorded: done.recorded,
            restated: done.restated,
            unchanged: done.unchanged,
        }
    }

    pub fn add(&mut self, more: Counts) {
        self.recorded += more.recorded;
        self.restated += more.restated;
        self.unchanged += more.unchanged;
    }

    pub fn none(&self) -> bool {
        self.all() == 0
    }

    /// Every row counted.
    pub fn all(&self) -> u32 {
        self.recorded + self.restated + self.unchanged
    }
}

/// How long a group's part of a write is kept (`lake_write_ahead_part`):
/// the stream's own default bound on a write's age. The group answering
/// reads it within the hold; none waits for an answer this long.
pub const PART_KEPT_NS: i64 = 10 * 60 * 1_000_000_000;

/// A run of the write-ahead stream's sequences it dropped at its bound
/// before the lake took them (W10.14): the first and last, the stream's
/// time of the last write the lake had before them and of the first it
/// took after, and the gap recorded for it the moment it was found, its
/// datasets not yet known (approved 2026-11-11): each dataset's gap found
/// from the run names it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Dropped {
    pub first: u64,
    pub last: u64,
    pub after_at_ns: i64,
    pub until_at_ns: i64,
    /// The unattributed gap's ID; empty for a run found before the lake
    /// recorded one.
    pub gap_id: String,
}

impl Dropped {
    /// Whether the stream dropped `sequence`.
    pub fn holds(&self, sequence: u64) -> bool {
        (self.first..=self.last).contains(&sequence)
    }
}

/// A dataset gap's control change's kind (W10.14): each change of its state.
pub const CONTROL_GAP: &str = "meridian.v1.DatasetGap";

/// A default read's source switched, or switched back (W10.6; the
/// resilience spec's section 8): its control change's kind.
pub const CONTROL_SWITCH: &str = "meridian.v1.SourceSwitched";

/// A dataset's assignment to a writer group (step 3d; section 6.1, approved
/// 2026-11-12): its `PartitionOwner`, in the `control` partition, recorded
/// only when its group changes. None recorded means group 0.
pub const CONTROL_OWNER: &str = "meridian.v1.PartitionOwner";

/// A range's split (step 3d; section 6.1, approved 2026-11-12): its
/// `PartitionSplit`, in the `control` partition.
pub const CONTROL_SPLIT: &str = "meridian.v1.PartitionSplit";

/// What a batch did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Recorded {
    /// The rows it recorded, new and restated, as recorded: their envelopes
    /// filled. An unchanged row is not among them; a rate's confirmation,
    /// counted unchanged, is (contract v27).
    pub rows: Vec<Observation>,
    pub recorded: u32,
    pub restated: u32,
    pub unchanged: u32,
    /// The partition's head once the batch committed.
    pub head: u64,
    /// Each row's partition, in step with `rows` (step 3d; section 6.1):
    /// empty where every row is in the dataset's own full range.
    pub partitions: Vec<String>,
    /// How many rows were found unchanged in each range, where its ranges
    /// were written apart (step 3d; spec 6.7): what a write's part counts
    /// by the range ([`Counted::did`]).
    pub unchanged_in: Vec<(String, u32)>,
    /// Where the source of each range of `unchanged_in` stood in the stream
    /// when the range last moved in (`lake_partition.taken_from`), as the
    /// commit's own transaction read it; none for a range that never moved.
    pub taken_from: Vec<(String, u64)>,
    /// The epoch each range's rows were committed under, by its partition:
    /// the token its head was admitted under, as its commit's own
    /// transaction read it (M2 3.3; 7.1 I1). What its rows say in the
    /// store, so what its changes are told under: carried out of the
    /// commit, never read from the store again after it.
    pub epochs: Vec<(String, u64)>,
}

impl Recorded {
    /// The epoch `partition`'s rows of this batch were committed under;
    /// none where the store that recorded them said none.
    pub fn epoch_of(&self, partition: &str) -> Option<u64> {
        self.epochs
            .iter()
            .find(|(range, _)| range == partition)
            .map(|(_, epoch)| *epoch)
    }

    /// Where this commit left `dataset`, written in its own whole range:
    /// its one item, so its place in the change log entire. None where a
    /// range split from it was written, whose siblings stand elsewhere.
    pub fn left_at(&self, dataset: &str) -> Option<u64> {
        let whole = self.epochs.iter().all(|(range, _)| range == dataset);
        (whole && !self.epochs.is_empty() && self.head > 0).then_some(self.head)
    }

    /// `partition`'s rows of this batch were committed under `epoch`.
    pub fn committed_under(&mut self, partition: &str, epoch: u64) {
        if self.epoch_of(partition).is_none() {
            self.epochs.push((partition.to_string(), epoch));
        }
    }

    /// The partition `rows[at]` was recorded in.
    pub fn partition_of<'a>(&'a self, dataset: &'a str, at: usize) -> &'a str {
        self.partitions.get(at).map_or(dataset, String::as_str)
    }

    /// Another range's part of the same batch added to this one: its rows
    /// after these, its counts added.
    pub fn joined(&mut self, dataset: &str, more: Recorded, partition: &str) {
        if !self.partitions.is_empty() || partition != dataset {
            // Rows before these, unnamed, are in the dataset's own range.
            self.partitions.resize(self.rows.len(), dataset.to_string());
            self.partitions
                .extend(std::iter::repeat_n(partition.to_string(), more.rows.len()));
        }
        if more.unchanged > 0 {
            self.unchanged_in
                .push((partition.to_string(), more.unchanged));
        }
        self.unchanged_in.extend(more.unchanged_in);
        self.taken_from.extend(more.taken_from);
        for (range, epoch) in more.epochs {
            self.committed_under(&range, epoch);
        }
        self.rows.extend(more.rows);
        self.recorded += more.recorded;
        self.restated += more.restated;
        self.unchanged += more.unchanged;
        self.head = self.head.max(more.head);
    }
}

/// A change to a want, its own record (decisions/031).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum WantChangeKind {
    /// Asked of the instance serving the dataset.
    Asked,
    /// Rows recorded for it, by the instance.
    Answered,
    /// Declined per subject, by the instance, with its reason.
    Declined,
    /// A standing want no reader asked within the cadence.
    Withdrawn,
}

impl WantChangeKind {
    pub fn code(&self) -> i16 {
        match self {
            WantChangeKind::Asked => 1,
            WantChangeKind::Answered => 2,
            WantChangeKind::Declined => 3,
            WantChangeKind::Withdrawn => 4,
        }
    }

    pub fn from_code(code: i16) -> Option<Self> {
        match code {
            1 => Some(WantChangeKind::Asked),
            2 => Some(WantChangeKind::Answered),
            3 => Some(WantChangeKind::Declined),
            4 => Some(WantChangeKind::Withdrawn),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WantChange {
    pub want_id: String,
    pub dataset: String,
    pub kind: WantChangeKind,
    pub subjects: Vec<String>,
    /// A decline's reason (UnansweredReason); 0 otherwise.
    pub reason: i32,
    /// The instance that answered or declined, or the readers who asked.
    pub by: Vec<String>,
    pub at_ns: i64,
    /// The want as it was asked, on an `Asked` change.
    pub want: Option<ObservationsWantedEvent>,
}

/// That a dataset not kept was served (W10.7): what, to whom, when; never
/// its values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Served {
    pub dataset: String,
    pub first_sequence: u64,
    pub last_sequence: u64,
    pub subjects: Vec<String>,
    pub fields: Vec<String>,
    pub readers: Vec<String>,
    pub at_ns: i64,
}

/// Rows removed by retention under a dataset's licence, its own record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Removal {
    pub dataset: String,
    pub rows: u64,
    pub recorded_before_ns: i64,
    pub why: String,
    pub at_ns: i64,
}

/// A kept row's closed-day flag re-checked on a later version of its
/// dataset's calendar (contract v23, W10.4; the lake plan's vL1c, item 10):
/// journalled beside the row as a backfilled record is (decisions/031),
/// never a new version, since the source restated nothing.
#[derive(Debug, Clone, PartialEq)]
pub struct ClosedDayAmendment {
    pub dataset: String,
    pub sequence: u64,
    /// The row's key (step 3d): two ranges split from one number on from
    /// the same sequence. Empty on a re-check kept before 3d, of the one
    /// row its dataset held at that sequence.
    pub row_key: String,
    /// The flag as re-checked; None where the day is no longer closed.
    pub closed_day: Option<DateCheck>,
    /// Why: the calendar version applied.
    pub why: String,
    pub at_ns: i64,
}

/// A flag's reason, as a store keeps it beside the row: 0 for none.
pub fn closed_reason(flag: Option<&DateCheck>) -> i16 {
    flag.map_or(0, |check| check.reason as i16)
}

/// Each row's closed-day flag as known at a recorded time (0 for now): the
/// latest amendment of it at or before then, else the flag it was recorded
/// with (a point-in-time read shows the flag as known then).
pub fn as_flagged(rows: &mut [Observation], amendments: &[ClosedDayAmendment], as_of_ns: i64) {
    if amendments.is_empty() {
        return;
    }
    let mut latest: BTreeMap<(&str, u64, &str), &ClosedDayAmendment> = BTreeMap::new();
    for amendment in amendments {
        if as_of_ns != 0 && amendment.at_ns > as_of_ns {
            continue;
        }
        let key = (
            amendment.dataset.as_str(),
            amendment.sequence,
            amendment.row_key.as_str(),
        );
        match latest.get(&key) {
            Some(held) if held.at_ns > amendment.at_ns => {}
            _ => {
                latest.insert(key, amendment);
            }
        }
    }
    for row in rows.iter_mut() {
        let (dataset, sequence) = (row.dataset().to_string(), row.meta().sequence);
        let row_key = row.meta().row_key.clone();
        // The row's own re-check; one kept before 3d names no row key.
        let found = [row_key.as_str(), ""]
            .into_iter()
            .filter_map(|key| latest.get(&(dataset.as_str(), sequence, key)))
            .max_by_key(|amendment| amendment.at_ns);
        if let Some(amendment) = found {
            row.meta_mut().closed_day = amendment.closed_day.clone();
        }
    }
}

/// A `signal` plugin's escalation of one row version's quality (contract
/// v28, W10.12; ruling 423): its own record beside the row (decisions/031),
/// never a rewrite of it, kept by the row's dataset and sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assessment {
    pub dataset: String,
    pub sequence: u64,
    pub row_key: String,
    pub version: u64,
    /// `QualityState`: suspicious or invalid.
    pub state: i32,
    /// `QualityReason`s, in the order given.
    pub reasons: Vec<i32>,
    /// The assessing instance, as its sidecar stamped it.
    pub by_instance: String,
    pub at_ns: i64,
}

/// The lake's control partition's kinds (step 3b; ruling 1062's carried
/// item): what is not a dataset's row, in the order it was committed, so a
/// follower's quality states, flags, priorities and aliases match the
/// writer's.
pub const CONTROL_ASSESSMENT: &str = "assessment";
pub const CONTROL_CLOSED_DAY: &str = "closed_day_amendment";
pub const CONTROL_PRIORITY: &str = "meridian.v1.SourcePriority";
pub const CONTROL_ALIAS: &str = "alias";

/// An assessment as its control change's body.
pub fn assessment_body(assessment: &Assessment) -> Vec<u8> {
    serde_json::json!({
        "dataset": assessment.dataset,
        "sequence": assessment.sequence,
        "row_key": assessment.row_key,
        "version": assessment.version,
        "state": assessment.state,
        "reasons": assessment.reasons,
        "by_instance": assessment.by_instance,
        "at_ns": assessment.at_ns,
    })
    .to_string()
    .into_bytes()
}

/// A closed-day amendment as its control change's body: the flag as
/// re-checked, encoded, where the day is still closed.
pub fn amendment_body(amendment: &ClosedDayAmendment) -> Vec<u8> {
    use base64::Engine as _;
    use prost::Message as _;
    serde_json::json!({
        "dataset": amendment.dataset,
        "sequence": amendment.sequence,
        "row_key": amendment.row_key,
        "closed_day": amendment.closed_day.as_ref().map(|check| {
            base64::engine::general_purpose::STANDARD.encode(check.encode_to_vec())
        }),
        "why": amendment.why,
        "at_ns": amendment.at_ns,
    })
    .to_string()
    .into_bytes()
}

/// An alias kept as its control change's body.
pub fn alias_body(replaced: &str, stays: &str, at_ns: i64) -> Vec<u8> {
    serde_json::json!({ "replaced": replaced, "stays": stays, "at_ns": at_ns })
        .to_string()
        .into_bytes()
}

/// A control change, as the log carries it.
pub fn control_change(
    sequence: u64,
    epoch: u64,
    at_ns: i64,
    kind: &str,
    body: Vec<u8>,
) -> meridian_changes::Change {
    meridian_changes::Change {
        partition: meridian_changes::CONTROL.to_string(),
        sequence,
        epoch,
        origin: meridian_changes::origin().to_string(),
        committed_at_ns: at_ns,
        kind: kind.to_string(),
        digest: meridian_changes::integrity::digest(&body),
        body,
    }
}

/// A state's place in the escalation: unspecified reads as valid.
pub fn rank(state: i32) -> i32 {
    if state == QualityState::Suspicious as i32 || state == QualityState::Invalid as i32 {
        state
    } else {
        QualityState::Valid as i32
    }
}

/// Whether a row's effective state is invalid: what a default or
/// side-by-side read leaves out (W10.6; rulings 421 and 422).
pub fn invalid(row: &Observation) -> bool {
    row.meta().quality == QualityState::Invalid as i32
}

/// [`Store::listing`] by reading whole rows, as any store can: what the
/// in-memory store answers, and what Postgres's index read is held to.
pub fn listing_read<S: Store + ?Sized>(
    store: &S,
    datasets: &[String],
    subjects: &[String],
    as_of_ns: i64,
) -> Result<Vec<Listed>> {
    let rows = store.read(&Query {
        datasets: datasets.to_vec(),
        subjects: subjects.to_vec(),
        data_type: DataType::Series,
        kinds: Vec::new(),
        interval_ns: 0,
        when: When::Latest { at_ns: 0 },
        as_of_ns,
        published_as_of_ns: 0,
        latest_only: false,
    })?;
    Ok(rows
        .iter()
        .filter(|row| !invalid(row) && subjects.iter().any(|s| s == row.subject()))
        .filter_map(listed_of)
        .collect())
}

/// A series row as the listing counts it ([`Listed`]); `None` for every
/// other row.
pub fn listed_of(row: &Observation) -> Option<Listed> {
    let (expires, listed_type) = row.listing()?;
    Some(Listed {
        dataset: row.dataset().to_string(),
        series: row.latest_key(),
        expires: expires.and_then(|date| Date::parse(&date).ok()),
        listed_type,
    })
}

/// Each row's effective quality as known at a recorded time (0 for now):
/// the highest of the state it was recorded with and every assessment of it
/// recorded by then, its reasons its own and then each assessment's, once
/// each (W10.4, W10.12). A row no assessment names reads as recorded.
pub fn as_assessed(rows: &mut [Observation], assessments: &[Assessment], as_of_ns: i64) {
    if assessments.is_empty() {
        return;
    }
    // By the row's dataset, sequence and key: two ranges split from one
    // number on from the same sequence (step 3d).
    let mut of: BTreeMap<(&str, u64, &str), Vec<&Assessment>> = BTreeMap::new();
    for assessment in assessments {
        if as_of_ns != 0 && assessment.at_ns > as_of_ns {
            continue;
        }
        of.entry((
            assessment.dataset.as_str(),
            assessment.sequence,
            assessment.row_key.as_str(),
        ))
        .or_default()
        .push(assessment);
    }
    for row in rows.iter_mut() {
        let dataset = row.dataset().to_string();
        let row_key = row.meta().row_key.clone();
        let Some(found) = of.get(&(dataset.as_str(), row.meta().sequence, row_key.as_str())) else {
            continue;
        };
        let meta = row.meta_mut();
        for assessment in found {
            if rank(assessment.state) > rank(meta.quality) {
                meta.quality = assessment.state;
            }
            for reason in &assessment.reasons {
                if !meta.quality_reasons.contains(reason) {
                    meta.quality_reasons.push(*reason);
                }
            }
        }
    }
}

/// Whether a flag counts as a closed day (a weekend or a holiday) or as
/// outside coverage, for the Data sources page (W10.9).
pub fn counted(reason: i16) -> (u64, u64) {
    match reason {
        r if r == DateCheckReason::Weekend as i16 || r == DateCheckReason::Holiday as i16 => (1, 0),
        r if r == DateCheckReason::OutsideCoverage as i16 => (0, 1),
        _ => (0, 0),
    }
}

/// A priority set against one read whose `updated_at_ns` has moved since:
/// the one standing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stale {
    pub standing_at_ns: i64,
}

/// One series of the lake's listing as an expirations read counts it
/// (contract v28, amended 2026-10-28; ruling 856): the dataset listing it,
/// the series as its latest is chosen per ([`Observation::latest_key`]), its
/// expiry where it states one, and its listed type as recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub dataset: String,
    pub series: String,
    pub expires: Option<Date>,
    pub listed_type: meridian_domain::v1::InstrumentType,
}

/// What the ranges' moves between databases say of the write-ahead stream,
/// as one read finds it ([`Store::least_point`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LeastPoint {
    /// The least point, or place of a group past the count that a range's
    /// row still names; none where there is neither.
    pub at: Option<u64>,
    /// Every range's group, state and token in each database: another where
    /// a range was let go or opened since.
    pub ranges: Vec<String>,
}

pub trait Store: Send + Sync {
    /// Record a batch of one dataset whole (W10.4, W10.5): each row a new
    /// row key, a restatement, or unchanged; recorded at `now_ns`.
    fn record(&self, dataset: &str, rows: Vec<Observation>, now_ns: i64) -> Result<Recorded>;

    /// Several batches of one dataset recorded as one (step 3d, group
    /// commit; the resilience spec's section 6.5): numbered in turn, each
    /// decided as [`Store::record`] decides a batch against what is held and
    /// what the parts before it numbered, and answered with what it did, in
    /// the parts' order. A store that commits them together tries each
    /// again alone after an unexpected database error.
    ///
    /// `shards` is each part's plugin shard and epoch, by its place (step
    /// 3d, checkpoint 5, item 32): checked in the parts' transaction, a part
    /// under an epoch lower than its shard's held refused alone
    /// ([`StoreError::ShardFenced`]), a higher one raising it.
    fn record_parts(
        &self,
        dataset: &str,
        parts: Vec<Vec<Observation>>,
        shards: &[Option<ShardStamp>],
        now_ns: i64,
    ) -> Vec<Result<Recorded>>;

    /// A batch of a dataset whose licence forbids keeping it: numbered from
    /// its partition's head as any batch is, each row version 1, its values
    /// kept nowhere; only that it was served, and to whom (W10.7).
    ///
    /// `shard` is the write's plugin shard and epoch (step 3d, checkpoint
    /// 5, item 32), checked in the same transaction as a kept part's is.
    fn serve_unkept(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        readers: &[String],
        shard: Option<&ShardStamp>,
        now_ns: i64,
    ) -> Result<Recorded>;

    /// The identity of the write-ahead stream the lake's writer takes from
    /// (the `ha` profile; item 191): a move's switch reads and takes back
    /// the places its writer groups keep in that stream, never in one made
    /// before it under the same name. Nothing in a store that keeps none.
    fn in_stream(&self, identity: i64) {
        let _ = identity;
    }

    /// The lake's position in its write-ahead stream `stream`, none before
    /// its first batch from it (the `ha` profile).
    fn write_ahead_position(&self, stream: &str) -> Result<Option<WriteAheadPosition>> {
        let _ = stream;
        Err(no_write_ahead())
    }

    /// Writes from the write-ahead stream recorded as one (the `ha`
    /// profile; the resilience spec's section 4): each dataset's parts
    /// numbered in turn, as one batch of it, decided as [`Store::record`]
    /// decides a batch, and the stream's position moved to `through` in the
    /// same transaction, so the rows and the position commit or roll back
    /// together. Answered with what each part did, in the parts' order.
    /// Each part's answer in the batch's order: a part refused alone (the
    /// lake's rule 5) is its own refusal, the batch and its position
    /// committed without it.
    fn record_write_ahead(
        &self,
        batch: WriteAheadBatch,
        now_ns: i64,
    ) -> Result<Vec<Result<Recorded>>> {
        let _ = (batch, now_ns);
        Err(no_write_ahead())
    }

    /// How many of the first of `datasets`, each a write's from the
    /// write-ahead stream in its order, one transaction records: every one,
    /// where the store bounds none.
    fn writes_a_transaction(&self, datasets: &[&str]) -> Result<usize> {
        Ok(datasets.len())
    }

    /// What the write-ahead stream dropped that the lake has found, and each
    /// dataset's latest valid time recorded from it (W10.14): what a writer
    /// that starts goes on with.
    fn write_ahead_found(&self, stream: &str) -> Result<(Vec<Dropped>, BTreeMap<String, i64>)> {
        let _ = stream;
        Err(no_write_ahead())
    }

    /// What a lake before item 191 kept of the write-ahead stream under
    /// `from`, its name alone -- the position, the runs it found dropped,
    /// each dataset's latest valid time and its parts of writes -- carried
    /// to `to`, the stream's key with its identity, in one transaction (the
    /// review of item 191's finding 1): where nothing is kept under `to` yet,
    /// and the position under `from` was taken in this stream, at or after
    /// `made_ns`, its making. A position taken before it was taken in a
    /// stream made before this one under the same name, and is never
    /// carried. Whether it carried them; nothing where nothing is kept.
    fn write_ahead_carried(&self, from: &str, to: &str, made_ns: i64) -> Result<bool> {
        let _ = (from, to, made_ns);
        Ok(false)
    }

    /// A plugin shard taken (step 3d, checkpoint 5, item 32): its epoch
    /// numbered max(the epoch held + 1, the Lease's transitions), at least
    /// 1, kept with the stream's place the control writer found (review
    /// c5a3 M1), and answered in `took`. Nothing is recorded yet:
    /// [`Store::record_shard_take`] records it once every writer group
    /// raised it (review c5a M4). Refused [`StoreError::ShardFenced`] where
    /// the transitions are below the highest a take of the shard was
    /// numbered with on the same Lease (M2, c5a2 N5). The control writer's
    /// (group 0's): its database holds the epoch takes are numbered by.
    fn take_shard(
        &self,
        took: meridian_domain::v1::ShardTookOver,
        taking: &meridian_changes::shard_fence::Taking,
    ) -> Result<meridian_domain::v1::ShardTookOver> {
        let _ = (took, taking);
        Err(StoreError::Unavailable(
            "this store keeps no shard epochs: the lake's control writer does".into(),
        ))
    }

    /// A take every writer group raised, recorded as its `ShardTookOver` in
    /// the `control` partition (decisions/031): the control writer's.
    fn record_shard_take(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<()> {
        let _ = took;
        Err(StoreError::Unavailable(
            "this store keeps no shard epochs: the lake's control writer does".into(),
        ))
    }

    /// A plugin shard's epoch raised to `epoch` where this group's
    /// database holds it lower -- a take its control writer asked it to
    /// raise -- and the epoch held after (step 3d, checkpoint 5, item 32).
    /// In every database the group writes. `admit` is the write-ahead
    /// stream's place as the raise found it (none with no stream): a write
    /// that stream held at or below it is admitted whatever its epoch
    /// (review c5a H2, c5a2 N4).
    fn raise_shard(
        &self,
        instance: &str,
        shard: u32,
        epoch: u64,
        admit: Option<meridian_changes::shard_fence::Admit>,
    ) -> Result<u64> {
        let _ = (instance, shard, epoch, admit);
        Err(StoreError::Unavailable(
            "this store keeps no shard epochs: a writer does".into(),
        ))
    }

    /// Every plugin shard database 0 numbers made, with its epoch and place,
    /// in every database this member writes that holds none of it: as a
    /// member starts, so a database added later holds it before it serves
    /// (review c5a L1). A row a database holds is never raised (c5a3 H1).
    /// Answers how many were made.
    fn reseat_shards(&self) -> Result<usize> {
        Ok(0)
    }

    /// A dataset gap's next state, its own record (W10.14; decisions/031),
    /// in the `control` partition.
    fn record_gap(&self, gap: &meridian_domain::v1::DatasetGap) -> Result<()> {
        let _ = gap;
        Err(no_write_ahead())
    }

    /// Every dataset gap's every state, in the order recorded (W10.14).
    fn dataset_gaps(&self) -> Result<Vec<meridian_domain::v1::DatasetGap>> {
        Ok(Vec::new())
    }

    /// Switches of the default reads' sources, and switches back, each its
    /// own record (W10.6; the resilience spec's section 8; decisions/031),
    /// in the `control` partition, in one transaction.
    fn record_switches(&self, switches: &[meridian_domain::v1::SourceSwitched]) -> Result<()> {
        let _ = switches;
        Err(StoreError::Unavailable(
            "this store keeps no source switches".into(),
        ))
    }

    /// Every switch recorded, in the order recorded (W10.6).
    /// Each dataset whose writer group under `groups` is not the one its
    /// assignments last recorded (none recorded: group 0) recorded in the
    /// `control` partition as its `PartitionOwner` (step 3d): its group and
    /// its epoch now. Answers how many it recorded. A store with no
    /// partitions records none.
    fn record_assignments(
        &self,
        groups: meridian_changes::groups::Groups,
        at_ns: i64,
    ) -> Result<usize> {
        let _ = (groups, at_ns);
        Ok(0)
    }

    fn source_switches(&self) -> Result<Vec<meridian_domain::v1::SourceSwitched>> {
        Ok(Vec::new())
    }

    /// Halve the open range `partition` at its midpoint (step 3d;
    /// `SplitPartition`, section 6.1): in one transaction of its writer, the
    /// parent closed at its head N and both children opened after it,
    /// numbering from N + 1 and staying with the parent's group, and the
    /// split's `PartitionSplit` recorded in the `control` partition. Copies
    /// nothing. Refused [`StoreError::Invalid`] naming `partition` for the
    /// control partition, a book partition, a range not open and a range of
    /// one hash value.
    fn split_partition(
        &self,
        partition: &str,
        split_by: &str,
        reason: &str,
        now_ns: i64,
    ) -> Result<meridian_domain::v1::PartitionSplit> {
        let _ = (split_by, reason, now_ns);
        Err(StoreError::Invalid {
            field: "partition",
            words: format!("{partition} is not a range this lake has open"),
        })
    }

    /// Every split recorded, in the order recorded (section 6.1).
    fn splits(&self) -> Result<Vec<meridian_domain::v1::PartitionSplit>> {
        Ok(Vec::new())
    }

    /// The rows a query names, each row key at its version as of the
    /// query's cut-off, with no choice among them made: which in force is
    /// [`crate::read`]'s.
    fn read(&self, query: &Query) -> Result<Vec<Observation>>;

    /// [`Store::read`]'s rows, each handed to `each` as it is read, so a
    /// reader that keeps less than every row never holds them all (found on
    /// dev 2026-11-09: a chain's statistics over its dates, 358,688 rows
    /// decoded at once to answer a page of 500, took the lake past its 1
    /// GiB). In no order a reader may count on.
    fn read_each(
        &self,
        query: &Query,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        for row in self.read(query)? {
            each(row)?;
        }
        Ok(())
    }

    /// The rows kept at these places, by dataset and sequence, each as
    /// [`Store::read`] answers it as of `as_of_ns` -- its closed-day flag
    /// and its effective quality as known then -- in the order given. A row
    /// no longer kept (retention removed it) is left out. What a held
    /// answer's later page reads, its rows held by their places alone
    /// (found on dev 2026-11-09: a chain's statistics, 49,412 rows, held
    /// whole or answered again whole at each page).
    /// The rows at `places`, each named by its dataset, sequence and its row
    /// key's hash ([`crate::range::key_hash`]; step 3d: two ranges split
    /// from one number on from the same sequence).
    fn rows_at(
        &self,
        data_type: DataType,
        places: &[(String, u64, u32)],
        as_of_ns: i64,
    ) -> Result<Vec<Observation>>;

    /// The lake's listing of `subjects` in `datasets` (contract v28, amended
    /// 2026-10-28; rulings 856 and 858): each series row key at its version
    /// in force at the recorded-time cut-off (0 for now), one whose
    /// effective state is invalid left out (ruling 619), as its dataset,
    /// series, expiry and listed type alone. A store may read whole rows, as
    /// this does; Postgres answers it from its listing index without reading
    /// a series row's body.
    fn listing(
        &self,
        datasets: &[String],
        subjects: &[String],
        as_of_ns: i64,
    ) -> Result<Vec<Listed>> {
        listing_read(self, datasets, subjects, as_of_ns)
    }

    /// Each partition's head.
    fn heads(&self) -> Result<BTreeMap<String, u64>>;

    /// The heads of `datasets`' partitions, each dataset's own and its
    /// ranges'. A store of several databases asks those the datasets are in
    /// and no other.
    fn heads_of(&self, datasets: &[String]) -> Result<BTreeMap<String, u64>> {
        let mut heads = self.heads()?;
        heads.retain(|partition, _| crate::range::is_of_any(partition, datasets));
        Ok(heads)
    }

    /// [`Store::heads_of`], and each dataset whose heads were not read, with
    /// why: a store of several databases answers for those that do.
    fn heads_apart(
        &self,
        datasets: &[String],
    ) -> (BTreeMap<String, u64>, BTreeMap<String, String>) {
        match self.heads_of(datasets) {
            Ok(heads) => (heads, BTreeMap::new()),
            Err(failed) => {
                let failed = failed.to_string();
                let unread = datasets.iter().map(|of| (of.clone(), failed.clone()));
                (BTreeMap::new(), unread.collect())
            }
        }
    }

    /// Rows kept per dataset, and of them those carrying a value as reported:
    /// every row kept is read to count it, in every month of every dataset,
    /// so never on a timer (v31a.17) -- [`Store::rows_in_force`] is.
    fn counts(&self) -> Result<BTreeMap<String, (u64, u64)>>;

    /// Per dataset holding any, its rows in force -- its row keys, each at
    /// its version in force -- as the catalogue keeps the figure
    /// (`lake_partition.in_force`): what the lake says of its size on a
    /// timer, reading no row (v31a.17, the lake's lock budget). The sum of
    /// [`Store::quality_counts`]' three, which reads the flagged rows too.
    fn rows_in_force(&self) -> Result<BTreeMap<String, u64>> {
        Ok(self
            .quality_counts()?
            .into_iter()
            .map(|(dataset, (valid, suspicious, invalid))| (dataset, valid + suspicious + invalid))
            .collect())
    }

    /// Per dataset holding any, the rows in force carrying a value as
    /// reported -- each row key at its version in force ([`force_order`];
    /// ruling 1006 (c)), so a key corrected by a converted value counts no
    /// more: what the datasets' listing answers (W10.9), read without
    /// counting every row (ruling 816).
    fn unconverted_counts(&self) -> Result<BTreeMap<String, u64>>;

    /// The lowest sequence a dataset's partition still keeps, where it keeps
    /// any (contract v19): a watermark below it asks for rows retention
    /// removed.
    fn lowest_kept(&self, dataset: &str) -> Result<Option<u64>>;

    /// A priority replaced whole, journalled, against the one read
    /// (contract v17's stale guard): refused when it has moved.
    fn set_priority(
        &self,
        priority: &SourcePriority,
        against_updated_at_ns: i64,
    ) -> Result<std::result::Result<SourcePriority, Stale>>;

    /// Each data type's and kind's latest priority.
    fn priorities(&self) -> Result<Vec<SourcePriority>>;

    /// Every priority change, in the order journalled.
    fn priority_changes(&self) -> Result<Vec<SourcePriority>>;

    fn record_want(&self, change: &WantChange) -> Result<()>;

    fn want_changes(&self) -> Result<Vec<WantChange>>;

    /// What has been served, not kept.
    fn served(&self) -> Result<Vec<Served>>;

    /// Remove the rows of a dataset its licence keeps no longer, and record
    /// the removal (decisions/031). `past` says which they are, asked once
    /// the removal has its place and holds the dataset, right before the
    /// rows go: a licence that changed as it waited keeps what it now keeps.
    /// None: nothing is removed. Asked again before the removal is committed:
    /// one that came to keep more takes it back, for the next round.
    fn remove_past(
        &self,
        dataset: &str,
        past: &dyn Fn() -> Option<Past>,
        now_ns: i64,
    ) -> Result<u64>;

    /// [`Self::remove_past`] of the rows recorded before a time.
    fn remove_before(
        &self,
        dataset: &str,
        recorded_before_ns: i64,
        why: &str,
        now_ns: i64,
    ) -> Result<u64> {
        let past = || {
            Some(Past {
                recorded_before_ns,
                why: why.to_string(),
            })
        };
        self.remove_past(dataset, &past, now_ns)
    }

    fn removals(&self) -> Result<Vec<Removal>>;

    /// One miss an instance reported (W3.2, W3.15), counted.
    fn count_miss(&self, instance: &str, at_ns: i64) -> Result<()>;

    fn miss_counts(&self) -> Result<BTreeMap<String, u64>>;

    /// A merged record followed (W3.8, W10.8): reads for `stays` answer the
    /// rows recorded under `replaced` too, never rewriting one.
    fn keep_alias(&self, replaced: &str, stays: &str, at_ns: i64) -> Result<()>;

    /// Each of `aliases` kept in turn, as [`Self::keep_alias`] keeps one: how
    /// many were, and why the next was not.
    fn keep_aliases(&self, aliases: &[(String, String, i64)]) -> (usize, Option<StoreError>) {
        for (kept, (replaced, stays, at_ns)) in aliases.iter().enumerate() {
            if let Err(failed) = self.keep_alias(replaced, stays, *at_ns) {
                return (kept, Some(failed));
            }
        }
        (aliases.len(), None)
    }

    /// Each replaced record and the record that stays.
    fn aliases(&self) -> Result<BTreeMap<String, String>>;

    /// The anchor each of `keys` (data type code, row key) of `dataset` is
    /// placed by -- its first version's first subject's hash -- where the
    /// lake holds one (step 3d; ruling 2 of 2026-11-14): what a write's
    /// router reads, in one look, for a key restated under the record that
    /// replaced its subject. None where the store keeps no ranges.
    fn anchors(
        &self,
        dataset: &str,
        keys: &[(i16, String)],
    ) -> Result<BTreeMap<(i16, String), u16>> {
        let _ = (dataset, keys);
        Ok(BTreeMap::new())
    }

    /// The ranges' writer groups read again into the member's view (step
    /// 3d): by a write-ahead writer whose position a move took back, before
    /// it takes the stream again. Nothing with one group. Every store says
    /// its own, a layer in front of another asking the one behind it: with
    /// a default here, the hot layer answered for the record and a member
    /// behind it never read a move (PR CI 43684440785).
    fn read_owners_again(&self) -> Result<()>;

    /// What this member answers a write addressed to an owner value about
    /// `range`, before any work on it (M5 5.3's table): served, or refused
    /// "not the owner" with the facts said ([`meridian_bus::routing::asked`]).
    /// `tried` is the group a try of this write was told the range is, this
    /// member's own where the range was held; none before the first. Every
    /// store says its own, as [`Store::read_owners_again`].
    fn answers_as_routed(&self, range: &str, tried: Option<u32>) -> Result<()>;

    /// The ownership record's row of `item`, read now: none where the record
    /// holds none, or none is wired. [`StoreError::RecordUnread`] where it
    /// was not read, never this member's own view. Every store says its own.
    fn row_of_owner(&self, item: &str) -> Result<Option<meridian_changes::assignment::Assigned>>;

    /// The facts of a routed write of `ranges` this store refused as
    /// fenced, said for its refusal (M5 5.3).
    fn says_owner(&self, ranges: &[String]);

    /// Writer group `group`'s position in the write-ahead stream, kept as
    /// `key` in the database it writes (step 3d): how far that group has
    /// committed its own rows of the stream's writes.
    fn group_position(&self, key: &str, group: u32) -> Result<Option<WriteAheadPosition>> {
        let _ = group;
        self.write_ahead_position(key)
    }

    /// The least place a take-back point holds in the write-ahead stream
    /// kept as `stream`, and how the ranges stand as it is read, over every range, writer group and database: where
    /// a move between databases takes its target back to at an open it may
    /// still owe (spec 6.1). None where none is kept; an error where a
    /// database does not answer, never less than all of them. Every store
    /// says its own, as [`Store::read_owners_again`].
    fn least_point(&self, stream: &str) -> Result<LeastPoint>;

    /// Whether a range of `dataset` is between two databases (step 3d;
    /// sections 6.4 and 6.8): a move's switch has let it go where it was,
    /// and its target has not opened it yet. Nobody commits its rows
    /// meanwhile, and its target's place in the stream is taken back only
    /// with the open. Never within one database, where a switch is one
    /// transaction.
    fn range_between(&self, dataset: &str) -> Result<bool> {
        let _ = dataset;
        Ok(false)
    }

    /// What writer group `group`'s rows of the stream's write `sequence`
    /// did, as it kept them under `key` with its position (step 3d; spec
    /// 6.7): none where it committed no row of the write.
    fn write_ahead_part(&self, key: &str, group: u32, sequence: u64) -> Result<Option<Counts>> {
        let _ = (key, group, sequence);
        Ok(None)
    }

    /// The refusal writer group `group` kept with its part of the stream's
    /// write `sequence` under `key`, as the write's plugin hears it (step
    /// 3d; spec 6.7; ruled 2026-11-15): rows of the write it refused by the
    /// lake's rule 5. None where it refused none. Every store says its
    /// own, a layer in front of another asking the one behind it.
    fn write_ahead_refused(&self, key: &str, group: u32, sequence: u64) -> Result<Option<String>>;

    /// The data configuration as last heard.
    fn keep_configuration(&self, event: &EntitlementsChangedEvent) -> Result<()>;

    // ── The closed-day flag (contract v23, W10.4, W10.9) ──

    /// The first and last business date a dataset's kept rows name.
    fn dated_range(&self, dataset: &str) -> Result<Option<(String, String)>>;

    /// A dataset's kept rows, every version, dated on one of `dates`, each
    /// with its flag as known now: at most `most` of them, those after
    /// sequence `after`, in sequence order. A calendar's re-check reads a
    /// dataset this way, [`READ_CHUNK`] at a time, never holding it whole
    /// (found 2026-11-09: a chain's dataset kept about 565,000 dated rows,
    /// about 216 MB of bodies, every one read and decoded at once).
    fn dated_on(
        &self,
        dataset: &str,
        dates: &[String],
        after: u64,
        most: usize,
    ) -> Result<Vec<Observation>>;

    /// Journal re-checks beside their rows.
    fn amend_closed_day(&self, amendments: &[ClosedDayAmendment]) -> Result<()>;

    /// Every re-check journalled, in order.
    fn closed_day_amendments(&self) -> Result<Vec<ClosedDayAmendment>>;

    /// Per dataset: the rows in force flagged on a closed day (a weekend or
    /// a holiday), and those flagged outside coverage, by the flag as known
    /// now -- each row key at its version in force ([`force_order`]; ruling
    /// 1006 (c)), as every count of a dataset's rows is.
    fn closed_day_counts(&self) -> Result<BTreeMap<String, (u64, u64)>>;

    /// Per dataset holding any (contract v29, W10.9; ruling 619 (2)): the
    /// rows in force -- each row key at its version in force, the one a
    /// default read serves ([`force_order`]; ruling 1006 (b)) -- whose
    /// effective state (the state recorded, raised by every assessment of
    /// that version since) is valid, suspicious and invalid. A version
    /// taking force moves its key from the last one's state to its own; a
    /// rate's late-arriving older publication moves nothing; a row served
    /// unkept is never in force; retention takes out a key it leaves no
    /// version of.
    fn quality_counts(&self) -> Result<BTreeMap<String, (u64, u64, u64)>>;

    fn configuration(&self) -> Result<Option<EntitlementsChangedEvent>>;

    /// Every row of one dataset and data type, each row key at its version
    /// as of a recorded time (0 for now), whatever its subject: how the
    /// account-scoped execution costs are read (contract v27, W10.11), their
    /// subject the execution's instrument, which a reader does not name.
    /// Given a published-time cut (0 for none), each row key at its version
    /// in force by then of those recorded by `as_of_ns`
    /// ([`crate::read::as_published`]), chosen as the store reads.
    fn read_dataset(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        published_as_of_ns: i64,
    ) -> Result<Vec<Observation>>;

    /// [`Store::read_dataset`], each row handed on as it is read, in
    /// sequence order (stage M; the store memory audit of 2026-11-09, item
    /// 6): a reader keeps what it answers -- one account's execution costs,
    /// the scenarios asked -- never the dataset. A store that reads a chunk
    /// at a time says so by overriding this.
    fn read_dataset_each(
        &self,
        dataset: &str,
        data_type: DataType,
        as_of_ns: i64,
        each: &mut dyn FnMut(Observation) -> Result<()>,
    ) -> Result<()> {
        for row in self.read_dataset(dataset, data_type, as_of_ns, 0)? {
            each(row)?;
        }
        Ok(())
    }

    /// Every version of every row of one dataset and data type, in sequence
    /// order: how a saved scenario is read at a version not its latest
    /// (contract v28, W10.6, W12.8).
    fn read_dataset_versions(&self, dataset: &str, data_type: DataType)
        -> Result<Vec<Observation>>;

    // ── Quality states (contract v28, W10.12; ruling 423) ──

    /// The kept rows of a dataset recorded under a row key at a version,
    /// whatever their data type, each at its effective state now: what an
    /// assessment names. Empty where the lake holds none.
    fn row_version(&self, dataset: &str, row_key: &str, version: u64) -> Result<Vec<Observation>>;

    /// Journal a batch of assessments whole, each its own record beside its
    /// row (decisions/031).
    fn assess(&self, assessments: &[Assessment]) -> Result<()>;

    /// Every assessment journalled, in order.
    fn assessments(&self) -> Result<Vec<Assessment>>;

    /// The writer's epoch, adopted from the `control` partition where none
    /// was yet (step 3a): what a starting lake does before its first batch;
    /// a store not started as a writer adopts its own at its first. At one
    /// writer group, a starting writer takes over every range held at
    /// another epoch, as several groups' does (ruled 2026-11-18): the count
    /// was lowered.
    fn adopt(&self) -> Result<u64>;

    /// The epoch this store's batches commit under; 0 before it adopted one.
    fn epoch(&self) -> u64;

    /// Take the lake over: raise the epoch of the `control` partition and
    /// of every dataset's head in one transaction, record who took it over
    /// and why (step 3b, `WriterTookOver`), and adopt it. Every batch
    /// another writer commits under the old one is refused.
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

    /// The token this store's batches commit under, both parts (M2 3.1);
    /// absent before it adopted one. A store whose heads carry no
    /// generation answers its epoch at generation 0.
    fn token(&self) -> meridian_changes::token::Token;

    /// Its writer group's head now, as its database says, compared with
    /// `held` in the statement that reads it: what M2 section 5 rule 5's
    /// bound reads past the bound to confirm the token held
    /// ([`meridian_changes::held::Bound`]). Read as [`Store::head_epoch`]
    /// is, at generation 0 where the heads carry none.
    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown>;

    /// The ranges of `dataset` not closed by a split, each with the store
    /// database holding its head: the open one's, else one a move let go.
    /// None where it was never written.
    fn standing_ranges(&self, dataset: &str) -> Result<Vec<(String, usize)>>;

    /// The token its commits in `range` go under in store database
    /// `database` (M2 2.3: a token per item); absent where it has none.
    fn range_token(&self, range: &str, database: usize) -> meridian_changes::token::Token;

    /// [`Store::head_shows`], of `range`'s own head in store database
    /// `database`: never `Held` where a move let it go
    /// ([`meridian_changes::held::items`]).
    fn range_shows(
        &self,
        range: &str,
        database: usize,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown>;

    /// Follow the database's timeline (contract v30, stage C; the
    /// resilience spec's section 3): on a new one the epoch raised as a
    /// takeover raises it and adopted, the takeover recorded with that
    /// cause. A store with no database never moves.
    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        Ok(meridian_changes::timeline::Timeline::Same)
    }

    /// A page of `partition`'s change log after `after` (step 3a): its rows
    /// in sequence, each range it served and did not keep as one change, at
    /// most `most_bytes`; the `control` partition's none yet.
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<ReadChangesReply, ReadError>;
}

/// How many rows a store reads from its database at once, decoded and
/// handed on before the next: a streamed read's chunk, and a re-check's.
pub const READ_CHUNK: usize = 1_000;

/// Whether a query answers every version it finds, not each row key's
/// latest: an outcome's catch-up after a watermark, since every version is
/// delivered and none conflated (contract v23, the lake plan's vL1c, item
/// 4), so a reader that lost some reads each stage it lost.
///
/// A read as published by a time (contract v27, W10.6) is never the
/// latest's: which version is in force by then is chosen from every one
/// the read would load, by the store as it reads
/// ([`Query::published_as_of_ns`]), never by a latest read's index.
///
/// From contract v28 a declared corporate action and a filing are caught up
/// the same way (the amendment of 2026-10-24: an unconflated row is caught
/// up after a watermark, as trades and outcomes are). From contract v29 a
/// factor too (W10.6).
pub fn every_version(query: &Query) -> bool {
    (matches!(
        query.data_type,
        DataType::Outcome | DataType::CorporateAction | DataType::Filing | DataType::Factor
    ) && matches!(query.when, When::After(_)))
        || query.published_as_of_ns != 0
}

/// The order a row key's versions take force in (ruling 1006 (b)): the
/// version in force is the one a default read serves, the greatest by this
/// order among those it would load, and every count of rows in force
/// follows it.
///
/// A rate's versions are ordered by published time, then by version
/// (contract v27, W10.4: a publisher's revision is the next version of the
/// row key, ordered by published time), so a late-arriving older
/// publication is kept as the next version but never takes force; every
/// other data type's by version alone. What `lake_row.published_at_ns`
/// keeps (migration 8).
pub fn force_order(row: &Observation) -> (i64, u64) {
    (published_order(row).unwrap_or(0), row.meta().version)
}

/// A rate's published time, by which its versions take force (ruling 1006
/// (b)); none for any other data type.
pub fn published_order(row: &Observation) -> Option<i64> {
    (row.data_type() == DataType::Rate).then(|| crate::read::published_at(row))
}

/// Each row recorded at or before a cut-off (0 for none), every version.
pub fn recorded_by(rows: Vec<Observation>, as_of_ns: i64) -> Vec<Observation> {
    let mut out: Vec<Observation> = rows
        .into_iter()
        .filter(|row| as_of_ns == 0 || row.meta().recorded_at_ns <= as_of_ns)
        .collect();
    out.sort_by_key(|row| (row.dataset().to_string(), row.meta().sequence));
    out
}

/// Whether a row answers a query's valid time and kind, before versions are
/// chosen.
pub fn matches(row: &Observation, query: &Query) -> bool {
    if row.data_type() != query.data_type {
        return false;
    }
    if !query.kinds.is_empty() && !query.kinds.contains(&row.kind()) {
        return false;
    }
    if query.interval_ns != 0 && row.interval_ns() != query.interval_ns {
        return false;
    }
    let meta = row.meta();
    match &query.when {
        When::Latest { at_ns } => *at_ns == 0 || meta.valid_from_ns <= *at_ns,
        When::BusinessDate(date) => meta.business_date == date.to_string(),
        When::Range { from_ns, until_ns } => {
            meta.valid_from_ns >= *from_ns && (*until_ns == 0 || meta.valid_from_ns < *until_ns)
        }
        When::After(watermark) => watermark
            .get(row.dataset())
            .is_some_and(|after| meta.sequence > *after),
    }
}

/// A row as its partition's change: its data type, its message encoded, the
/// epoch it was written under and the deployment it was made in.
pub fn row_change(dataset: &str, row: &Observation, epoch: u64, origin: &str) -> Change {
    Change {
        partition: dataset.to_string(),
        sequence: row.meta().sequence,
        epoch,
        origin: origin.to_string(),
        committed_at_ns: row.meta().recorded_at_ns,
        kind: row.data_type().name().to_string(),
        digest: meridian_changes::integrity::digest(&row.encode()),
        body: row.encode(),
    }
}

/// Rows served and not kept, as one change: the last sequence they took,
/// and the first, their subjects and fields and who they reached in its
/// body, as JSON.
pub fn served_change(served: &Served, epoch: u64, origin: &str) -> Change {
    let list = |items: &[String]| {
        items
            .iter()
            .map(|item| format!("{item:?}"))
            .collect::<Vec<_>>()
            .join(",")
    };
    Change {
        partition: served.dataset.clone(),
        sequence: served.last_sequence,
        epoch,
        origin: origin.to_string(),
        committed_at_ns: served.at_ns,
        kind: "served".to_string(),
        body: format!(
            "{{\"first_sequence\":{},\"last_sequence\":{},\"subjects\":[{}],\"fields\":[{}],\"readers\":[{}]}}",
            served.first_sequence,
            served.last_sequence,
            list(&served.subjects),
            list(&served.fields),
            list(&served.readers)
        )
        .into_bytes(),
        digest: Vec::new(),
    }
}
