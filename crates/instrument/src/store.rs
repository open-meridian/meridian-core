//! What the instrument store holds, and what any store of it must provide.
//!
//! The same shape the bus uses: a trait with one in-process implementation, and
//! Postgres behind it. Writing against the trait first is what keeps SQL out of
//! the domain logic rather than discovering it there later.
//!
//! # The deployment's records (contract v10, decisions/030)
//!
//! Every record is the deployment's own, under its own ID for life: one this
//! store minted (`LCL-`), or one applied from the platform before v10, which
//! keeps its `INS-` ID. Each value in force says where it came from, and the
//! person who set or accepted it; values a plugin or the platform states are
//! offers beside them, in force only once a person accepts one.
//!
//! # Why a version, and why it gates every write
//!
//! Every change makes a new version, numbered here, monotonic per record, and
//! kept: [`Store::write`] stores the next version only while the record is
//! still at the one the change was made against. That single rule makes a page
//! open while a plugin joined an identifier safe -- the completion made against
//! the old version is refused rather than writing over the join -- and gives
//! the book the version each entry carries (W9.8).

use std::collections::HashMap;

/// One identifier in a record's set, valid over a window.
///
/// Dated because identifiers are reused: a delisted instrument frees a ticker
/// and somebody else is given it. A lookup without an as-of is a bug waiting for
/// a reassignment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Identifier {
    pub scheme: String,
    pub value: String,

    /// The namespace a source-scoped identifier belongs to, e.g. `snaptrade`.
    /// Empty for a global scheme.
    pub source: String,

    pub valid_from_ns: i64,

    /// `None` while the mapping is still current.
    pub valid_to_ns: Option<i64>,

    /// For a listing identifier, the ISO 4217 currency that listing trades
    /// in, as the platform's master holds it (contract v25, W3.1); empty on
    /// every other identifier.
    pub trading_currency: String,
}

impl Identifier {
    /// Whether this mapping was true at `as_of_ns`.
    pub fn covers(&self, as_of_ns: i64) -> bool {
        self.valid_from_ns <= as_of_ns && self.valid_to_ns.is_none_or(|end| end > as_of_ns)
    }

    /// Whether it is on the record now: its window not closed.
    pub fn open(&self) -> bool {
        self.valid_to_ns.is_none()
    }

    /// The identifier without its dates.
    pub fn asked(&self) -> Asked {
        Asked {
            scheme: self.scheme.clone(),
            value: self.value.clone(),
            source: self.source.clone(),
        }
    }
}

/// Which value of a record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Field {
    AssetClass,
    Currency,
    Description,
    Identifier,
    /// Contract v11: the type within the asset class, and a money market
    /// fund's attributes.
    InstrumentType,
    MoneyMarketFund,
    /// Contract v19: a binary event contract's attributes.
    BinaryEventContract,
    /// A term of the record's template beyond its own fields -- a debt
    /// record's coupon, a call's row -- at its path ([`Offer::path`]),
    /// offered by a `reference` plugin (W3.23; W1.24's repeated groups by
    /// index). Offered only: a term in force is the record's terms'
    /// (`listed_terms`).
    Term,
}

impl Field {
    /// As the store writes it, and as a refusal names it.
    pub fn name(self) -> &'static str {
        match self {
            Field::AssetClass => "asset_class",
            Field::Currency => "currency",
            Field::Description => "description",
            Field::Identifier => "identifier",
            Field::InstrumentType => "instrument_type",
            Field::MoneyMarketFund => "money_market_fund",
            Field::BinaryEventContract => "binary_event_contract",
            Field::Term => "term",
        }
    }

    pub fn parse(name: &str) -> Option<Field> {
        match name {
            "asset_class" => Some(Field::AssetClass),
            "currency" => Some(Field::Currency),
            "description" => Some(Field::Description),
            "identifier" => Some(Field::Identifier),
            "instrument_type" => Some(Field::InstrumentType),
            "money_market_fund" => Some(Field::MoneyMarketFund),
            "binary_event_contract" => Some(Field::BinaryEventContract),
            "term" => Some(Field::Term),
            _ => None,
        }
    }
}

/// Where a value in force on a record came from (W3, requirement 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Source {
    pub field: Field,

    /// For [`Field::Identifier`]: which identifier.
    pub identifier: Option<Asked>,

    /// In words: a statement, "ISO 4217", "the platform, record version 3",
    /// "reported by custody-snaptrade-1".
    pub source: String,

    /// The person who set or accepted it, stamped by core; empty for a
    /// plugin's report, the platform's global ID and a value applied from the
    /// platform before v10.
    pub person: String,

    /// The delegation the person acted through, and its client's name, when
    /// they set the value through a client on the deployment's MCP surface
    /// (contract v12, Q9): stamped from the envelope; empty otherwise.
    pub acting_through_delegation: String,
    pub client_name: String,

    /// The prepared change the person made it from (W6.27, contract v20),
    /// stamped from the envelope; empty otherwise, and before v20.
    pub prepared_call_id: String,

    /// The plugin instance whose resolve joined an identifier.
    pub instance_id: String,

    pub recorded_at_ns: i64,

    /// Why a value held was changed, where given.
    pub note: String,
}

/// A value offered for a record, in force only when a person accepts it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    pub field: Field,

    /// As text: an asset class by its enum name, a currency, a description,
    /// an identifier's value.
    pub value: String,

    /// For [`Field::Identifier`]: the identifier offered.
    pub identifier: Option<Asked>,

    /// In words, as [`Source::source`].
    pub source: String,

    /// The plugin instance whose source stated it; empty for the platform.
    pub instance_id: String,

    pub offered_at_ns: i64,

    /// For [`Field::Identifier`], when the source says the identifier left
    /// the record (contract v19, W3.5): an offer to close its window there,
    /// in force once a person accepts it. 0 for an offer to add one, and for
    /// every other field.
    pub valid_until_ns: i64,

    /// Where a plugin's stated value came from, where the plugin closed it
    /// rather than read it from the security's own record (contract v23,
    /// W3.1): the resolve's Provenance entry for the field, encoded as the
    /// plugin sent it. Empty for a value the source stated, and for every
    /// offer of the platform's.
    pub provenance: Vec<u8>,

    /// For [`Field::Term`], the template path offered, a repeated group's
    /// row by its index (`calls[0].kind`); empty for every other field.
    pub path: String,
}

impl Offer {
    /// Two offers are one when they offer the same value from the same place,
    /// said to have come the same way.
    pub fn same_as(&self, other: &Offer) -> bool {
        self.field == other.field
            && self.value == other.value
            && self.identifier == other.identifier
            && self.instance_id == other.instance_id
            && self.valid_until_ns == other.valid_until_ns
            && self.provenance == other.provenance
            && self.path == other.path
    }
}

/// A record's one-ID state (contract v24; decisions/037; W3.7, W3.11):
/// whether it is the deployment's provisional record and why, the template
/// it is held to, what of that template it lacks, a decommission the
/// platform's feed said, and when the platform was last asked about it.
/// Kept whole beside the record.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Local {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provisional: bool,
    /// A `ProvisionalReason`; 0 where it is not provisional, or none fits.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reason: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub template_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub template_version: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub missing_fields: Vec<String>,
    /// The type the source stated where the catalogue has no template for
    /// it, kept as proposed (W3.1, requirement 16).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub proposed_type: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub decommissioned: bool,
    /// When the platform was last asked about it, its request key then
    /// (W3.4: a new ask is a new key).
    #[serde(default, skip_serializing_if = "is_zero_ns")]
    pub asked_at_ns: i64,
    /// The migration's line for it (W3.26): its section, and whether the
    /// deployment admin held it back.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub migration: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub migration_answer: String,
    /// The fields a person set or accepted on the record that the
    /// platform's answer contradicts (contract v25, W3.26), by their names:
    /// an uncertain line of its own, the person's value shown beside the
    /// platform's. Empty where none is.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contradicted_fields: Vec<String>,
}

fn is_zero(value: &i32) -> bool {
    *value == 0
}

fn is_zero_ns(value: &i64) -> bool {
    *value == 0
}

impl Local {
    /// As the column keeps it: empty for a record with nothing to say.
    pub fn to_text(&self) -> String {
        if *self == Local::default() {
            return String::new();
        }
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn from_text(text: &str) -> Local {
        if text.trim().is_empty() {
            return Local::default();
        }
        serde_json::from_str(text).unwrap_or_default()
    }
}

/// A replacement as the store keeps it (W3.8, W3.22; contract v24): why,
/// numbered in one sequence, and whether it was backfilled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplacementKept {
    pub replaced_id: String,
    pub replaced_by: String,
    pub replaced_at_ns: i64,
    /// A `ReplacementCause`.
    pub cause: i32,
    pub sequence: i64,
    pub backfilled: bool,
}

/// One of the deployment's records.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Instrument {
    /// The record's key for life, and the only thing a position or an order
    /// ever stores. Never reused: an identifier retired here is not later
    /// given to something else, so this field answers "which instrument" for
    /// all time and needs no as-of. Everything dated hangs off it as an
    /// attribute, tickers included.
    pub instrument_id: String,
    pub identifiers: Vec<Identifier>,

    /// The enum's name (`ASSET_CLASS_EQUITY`), or empty for none.
    pub asset_class: String,
    pub currency: String,
    pub exchange_mic: String,
    pub description: String,
    pub lifecycle_state: String,

    /// Numbered by this store, monotonic per record. A record applied from
    /// the platform before v10 kept the platform's number, and counts on from
    /// it.
    pub version: i64,

    pub valid_from_ns: i64,
    pub record_time_ns: i64,

    /// Its type within its asset class, the enum's name
    /// (`INSTRUMENT_TYPE_MONEY_MARKET_FUND`), or empty for none (contract v11).
    pub instrument_type: String,

    /// A money market fund's attributes, their enum names separated by a
    /// space -- category, investors, NAV, liquidity fee -- or empty until a
    /// person states them (contract v11).
    pub money_market_fund: String,

    /// A binary event contract's attributes, one line of text
    /// (`instrument_type::contract_to_text`), or empty until a person states
    /// them (contract v19).
    pub binary_event_contract: String,

    /// The venue it is listed on, the venue master's ID (contract v18), from
    /// the platform's answer to a person's ask; empty where none is known.
    pub listing_venue_id: String,

    /// A record's full terms, as the platform's record states them: a listed
    /// series' (contract v28; rulings 559 and 575), the listed option's or
    /// the future's message, and from contract v29 a debt record's (676),
    /// its bond's, pool's, TBA's, tranche's or CD's, its bytes in hex
    /// (`instrument_type::terms_to_text`); empty for any other record. The
    /// column keeps v28's name, `listed_terms`.
    pub listed_terms: String,

    /// Where each value in force came from.
    pub sources: Vec<Source>,

    /// What plugins and the platform offer beside them.
    pub offers: Vec<Offer>,

    /// Its one-ID state (contract v24).
    pub local: Local,
}

impl Instrument {
    /// Whether the record carries this identifier, whatever its dates.
    pub fn carries(&self, asked: &Asked) -> bool {
        self.identifiers.iter().any(|held| {
            held.scheme == asked.scheme && held.value == asked.value && held.source == asked.source
        })
    }

    /// Whether the identifier is on the record now, its window open
    /// (contract v19): one that left it is carried, closed, and not held.
    pub fn holds(&self, asked: &Asked) -> bool {
        self.identifiers.iter().any(|held| {
            held.open()
                && held.scheme == asked.scheme
                && held.value == asked.value
                && held.source == asked.source
        })
    }

    /// Whether the identifier named the record at `as_of_ns`, by its window.
    pub fn named_at(&self, asked: &Asked, as_of_ns: i64) -> bool {
        self.identifiers.iter().any(|held| {
            held.covers(as_of_ns)
                && held.scheme == asked.scheme
                && held.value == asked.value
                && held.source == asked.source
        })
    }

    /// Close the identifier's open window at `until_ns` (contract v19,
    /// W3.5): it left the record then, and is kept, never deleted, so a
    /// resolve as of a date before still answers this record. True when one
    /// was open.
    pub fn close(&mut self, asked: &Asked, until_ns: i64) -> bool {
        let mut closed = false;
        for held in self.identifiers.iter_mut().filter(|held| {
            held.open()
                && held.scheme == asked.scheme
                && held.value == asked.value
                && held.source == asked.source
        }) {
            // Never before it opened: a window is at least empty, not negative.
            held.valid_to_ns = Some(until_ns.max(held.valid_from_ns));
            closed = true;
        }
        closed
    }

    /// The identifiers on the record now.
    pub fn held_now(&self) -> impl Iterator<Item = &Identifier> {
        self.identifiers.iter().filter(|held| held.open())
    }

    /// The value in force for a field other than an identifier.
    pub fn value(&self, field: Field) -> &str {
        match field {
            Field::AssetClass => &self.asset_class,
            Field::Currency => &self.currency,
            Field::Description => &self.description,
            Field::Identifier | Field::Term => "",
            Field::InstrumentType => &self.instrument_type,
            Field::MoneyMarketFund => &self.money_market_fund,
            Field::BinaryEventContract => &self.binary_event_contract,
        }
    }

    pub fn set_value(&mut self, field: Field, value: String) {
        match field {
            Field::AssetClass => self.asset_class = value,
            Field::Currency => self.currency = value,
            Field::Description => self.description = value,
            Field::Identifier | Field::Term => {}
            Field::InstrumentType => self.instrument_type = value,
            Field::MoneyMarketFund => self.money_market_fund = value,
            Field::BinaryEventContract => self.binary_event_contract = value,
        }
    }

    /// The source entry for a field other than an identifier, or for one
    /// identifier.
    pub fn source_of(&self, field: Field, identifier: Option<&Asked>) -> Option<&Source> {
        self.sources
            .iter()
            .find(|source| source.field == field && source.identifier.as_ref() == identifier)
    }

    /// Record where a value came from, in place of what was said before.
    pub fn set_source(&mut self, source: Source) {
        self.sources
            .retain(|held| !(held.field == source.field && held.identifier == source.identifier));
        self.sources.push(source);
    }
}

/// An identifier as a resolve asked it: undated, because the set is what one
/// holding was said to be on one date, and the date travels beside it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Asked {
    pub scheme: String,
    pub value: String,

    /// Empty for a global scheme.
    pub source: String,
}

/// The identifiers a resolve carried, in one order whatever order they came
/// in, each once.
///
/// A record minted for a set is minted once: the same set asked twice, in any
/// order and by two resolves racing, meets one record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct IdentifierSet {
    members: Vec<Asked>,
}

impl IdentifierSet {
    /// Sorted by scheme, then source, then value, and deduplicated.
    pub fn new(members: impl IntoIterator<Item = Asked>) -> Self {
        let mut members: Vec<Asked> = members.into_iter().collect();
        members.sort_by(|left, right| {
            (&left.scheme, &left.source, &left.value).cmp(&(
                &right.scheme,
                &right.source,
                &right.value,
            ))
        });
        members.dedup();
        Self { members }
    }

    pub fn members(&self) -> &[Asked] {
        &self.members
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// One string per set, and a different string for a different set.
    ///
    /// Each field is written with its length in bytes ahead of it, so no value
    /// can be read as a separator: a symbol with a colon in it, or a source
    /// that happens to end the way a scheme begins, cannot make two sets
    /// collide. A store holds this under a unique index, which is what makes
    /// minting one record per set a property of the table rather than of
    /// whichever caller got there first.
    pub fn key(&self) -> String {
        let mut key = String::new();
        for member in &self.members {
            for field in [&member.scheme, &member.source, &member.value] {
                key.push_str(&field.len().to_string());
                key.push(':');
                key.push_str(field);
            }
        }
        key
    }
}

/// One change a version made, for the history (W3.12).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Change {
    /// [`Field::name`].
    pub field: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub scheme: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub namespace: String,
    #[serde(default)]
    pub before: String,
    #[serde(default)]
    pub after: String,
    #[serde(default)]
    pub source: String,
}

/// One version of a record, append-only (W3.12).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version {
    pub instrument_id: String,
    pub version: i64,

    /// mint, join, offer, complete, platform, merge, merged-into, migrate.
    pub operation: String,
    pub changes: Vec<Change>,
    pub person: String,
    /// The delegation and client the person acted through (contract v12);
    /// empty otherwise.
    pub acting_through_delegation: String,
    pub client_name: String,
    /// The prepared change the person made it from (contract v20).
    pub prepared_call_id: String,
    pub instance_id: String,
    pub note: String,

    /// For a merge, the other record.
    pub merged_instrument_id: String,
    pub record_time_ns: i64,
}

/// Identifiers that met more than one record, listed until a merge settles
/// them (W3.1, W3.2, W3.10).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub identifiers: Vec<Asked>,
    pub instrument_ids: Vec<String>,
    pub reported_by: String,
    pub first_seen_ns: i64,
    pub last_seen_ns: i64,

    /// Where it came from (contract v19, W3.11; the plan's Q35): a
    /// `MissReason`, ambiguous where a resolve met several records, flagged
    /// for a person's curation and never escalated; unspecified where a join
    /// or a completion met another record's identifier. Once ambiguous, it
    /// stays so.
    pub reason: i32,
}

impl Conflict {
    /// One per set of identifiers that disagree.
    pub fn key(&self) -> String {
        IdentifierSet::new(self.identifiers.clone()).key()
    }
}

/// What asking for a set's record did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stood {
    /// None was held for the set, so this one was, and it wants announcing.
    Minted,

    /// The set already had one, which is the answer. The candidate is
    /// discarded, never stored.
    AlreadyHeld,
}

/// What writing a record's next version did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Written {
    Stored,

    /// The record moved past the version the change was made against: the
    /// version it is at now. Nothing was written.
    Stale {
        held: i64,
    },

    /// No such record.
    Missing,
}

/// What recording a replacement did. W3.8.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replaced {
    /// New, and so announced once.
    Recorded,

    /// Recorded before, by this ID or another. Nothing changes: the first
    /// pairing stands.
    AlreadyRecorded { replaced_by: String },
}

/// A person's merge, written whole (W3.13, W3.8): the record that stays and
/// the record merged into it, each as its next version with its history
/// entry, and the merged record's replacement by the one that stays.
#[derive(Debug, Clone)]
pub struct MergeWrite {
    pub stays: Instrument,
    pub stays_expected: i64,
    pub stays_entry: Version,
    pub merged: Instrument,
    pub merged_expected: i64,
    pub merged_entry: Version,
    pub replaced_at_ns: i64,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("the instrument store is unavailable: {0}")]
    Unavailable(String),

    /// The database was migrated by a newer release than this binary. Its own
    /// variant because it is the one refusal at start that waiting never
    /// fixes: a starting component waits out every other one.
    #[error("{0}")]
    SchemaAhead(String),
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Where the instrument store keeps what it has been told.
pub trait Store: Send + Sync {
    /// The record, if it is held, with its sources and offers.
    fn by_id(&self, instrument_id: &str) -> Result<Option<Instrument>>;

    /// Every window this identifier has had on any record, with the record
    /// it was on (contract v19): what a joining identifier's window opens
    /// after, so no date answers two records.
    fn windows(&self, scheme: &str, value: &str, source: &str)
        -> Result<Vec<(String, Identifier)>>;

    /// Every record this identifier mapped to at `as_of_ns`.
    ///
    /// Dated, always. Resolving without a moment is how a reused ticker
    /// resolves to whoever holds it now rather than whoever held it then.
    ///
    /// All of them rather than one of them, because "more than one matched" is
    /// an answer the caller has to act on. Ordered by ID so a repeated query
    /// is a repeated answer.
    fn matching(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
        as_of_ns: i64,
    ) -> Result<Vec<Instrument>>;

    /// Every record held, ordered by ID: what the Instruments page lists
    /// (W3.11). A deployment holds what its accounts hold, so a read of all of
    /// them is a page's worth.
    fn all(&self) -> Result<Vec<Instrument>>;

    /// Every record held, ordered by ID, handed on a chunk at a time (stage
    /// M; the store memory audit of 2026-11-09, item 3): a reader keeps what
    /// it answers -- a page, its counts -- never every record. `every`
    /// answers whether to go on. A store that reads a chunk at a time says
    /// so by overriding this.
    fn each(&self, every: &mut dyn FnMut(Instrument) -> Result<bool>) -> Result<()> {
        for record in self.all()? {
            if !every(record)? {
                break;
            }
        }
        Ok(())
    }

    /// How many records are held. For a dashboard and for tests.
    fn count(&self) -> Result<usize>;

    /// The record minted for this identifier set, holding the candidate if
    /// the set has none (W3.7), with its first version.
    ///
    /// The candidate arrives already minted, because an ID is the caller's to
    /// make and whether it is kept is the store's to decide. One decision, so
    /// two resolves of one set racing each other meet one record.
    fn mint(
        &self,
        candidate: Instrument,
        set_key: &str,
        first: Version,
    ) -> Result<(Instrument, Stood)>;

    /// Write `record` as its next version -- its identifiers, sources and
    /// offers whole -- and `entry` into its history, unless it has moved past
    /// `expected`.
    fn write(&self, record: Instrument, expected: i64, entry: Version) -> Result<Written>;

    /// A record's versions, newest first.
    fn history(&self, instrument_id: &str) -> Result<Vec<Version>>;

    /// List a conflict, or bring one listed up to date.
    fn note_conflict(&self, conflict: Conflict) -> Result<()>;

    /// Every conflict listed, ordered by when it was first seen.
    fn conflicts(&self) -> Result<Vec<Conflict>>;

    /// Record that `replaced_id` is now `replaced_by`, a person's merge. W3.8.
    fn replace(&self, replaced_id: &str, replaced_by: &str, now_ns: i64) -> Result<Replaced> {
        self.replace_because(
            replaced_id,
            replaced_by,
            meridian_domain::v1::ReplacementCause::Merged as i32,
            now_ns,
        )
    }

    /// Record that `replaced_id` is now `replaced_by`, with why, numbered in
    /// the store's sequence (contract v24, W3.8, W3.22).
    fn replace_because(
        &self,
        replaced_id: &str,
        replaced_by: &str,
        cause: i32,
        now_ns: i64,
    ) -> Result<Replaced>;

    /// Write a merge whole, in one transaction (review-f6-writes 4): both
    /// records and the replacement, or nothing where either record has moved
    /// past its expected version or is not held, or either is replaced
    /// already. True when it was written.
    fn write_merge(&self, merge: MergeWrite) -> Result<bool>;

    /// The replacement of `replaced_id`, as kept, where there is one.
    fn replacement_record(&self, replaced_id: &str) -> Result<Option<ReplacementKept>>;

    /// The replacements numbered after `sequence`, in sequence, at most
    /// `limit` (W3.22).
    fn replacements_after(&self, sequence: i64, limit: usize) -> Result<Vec<ReplacementKept>>;

    /// Keep a template version the platform published (W3.24), unless held
    /// as it is: true when it was not. A published version never changes,
    /// so a held copy that differs -- decoded by an older build, which drops
    /// the fields it does not know -- is replaced by this one.
    fn keep_template(
        &self,
        template: &meridian_domain::v1::SecurityTemplate,
        now_ns: i64,
    ) -> Result<bool>;

    /// Every template version held, ordered by ID and version.
    fn templates(&self) -> Result<Vec<meridian_domain::v1::SecurityTemplate>>;

    /// Keep a licence list read (W3.25), each version its own record: true
    /// when it was not held.
    fn keep_licence_list(
        &self,
        list: &meridian_domain::v1::LicenceList,
        now_ns: i64,
    ) -> Result<bool>;

    /// The licence list read last, by its version: `None` before any.
    fn licence_list(&self) -> Result<Option<meridian_domain::v1::LicenceList>>;

    /// What the store keeps of its own runs, by key (W3.26, W3.27).
    fn state(&self, key: &str) -> Result<Option<String>>;
    fn set_state(&self, key: &str, value: &str) -> Result<()>;

    /// What `instrument_id` was replaced by, if it was.
    fn replacement_of(&self, instrument_id: &str) -> Result<Option<String>>;

    /// Keep a venue the platform's answer carried (W3.5, contract v18),
    /// unless one at its version or later is kept: true when it was.
    fn keep_venue(&self, venue: &meridian_domain::v1::VenueRecord, now_ns: i64) -> Result<bool>;

    /// Every venue kept, ordered by ID.
    fn venues(&self) -> Result<Vec<meridian_domain::v1::VenueRecord>>;

    /// Keep a calendar version the platform answered (W3.17, contract v22),
    /// every version kept and the earlier ones readable: true when it was
    /// not held already.
    fn keep_calendar(
        &self,
        record: &meridian_domain::v1::CalendarRecord,
        now_ns: i64,
    ) -> Result<bool>;

    /// Keep a date rule version likewise (W3.17).
    fn keep_date_rule(
        &self,
        rule: &meridian_domain::v1::DateRuleVersion,
        now_ns: i64,
    ) -> Result<bool>;

    /// Every calendar version kept, with when it was kept, ordered by ID and
    /// version.
    fn calendar_versions(&self) -> Result<Vec<KeptCalendar>>;

    /// Every date rule version kept, with when it was kept, ordered by kind,
    /// subject and version.
    fn date_rule_versions(&self) -> Result<Vec<KeptDateRule>>;

    /// Keep an event group's version (contract v26, W3.29), unless one with
    /// its ID and version is held: the version kept, its record time now and
    /// its place in the store's sequence of event groups stamped, or `None`
    /// where it was held.
    fn keep_event_group(
        &self,
        group: &meridian_domain::v1::EventGroup,
        now_ns: i64,
    ) -> Result<Option<meridian_domain::v1::EventGroup>>;

    /// Every event group version kept, in sequence (W3.30).
    fn event_groups(&self) -> Result<Vec<meridian_domain::v1::EventGroup>>;

    /// Keep a company record's version as the platform answered it
    /// (contract v28, W3.32): true where kept, false where that version was
    /// held. Every version stays, each its own record, and each identifier it
    /// carries finds it.
    fn keep_company(
        &self,
        company: &meridian_domain::v1::CompanyRecord,
        now_ns: i64,
    ) -> Result<bool>;

    /// A company record by its `ENT-` ID, at the latest version held.
    fn company(&self, company_id: &str) -> Result<Option<meridian_domain::v1::CompanyRecord>>;

    /// Every company any version of which carried this identifier, each at
    /// its latest version, ordered by ID; whether it holds it at a date is
    /// the record's window to say (W3.32).
    fn companies_with(
        &self,
        scheme: &str,
        value: &str,
    ) -> Result<Vec<meridian_domain::v1::CompanyRecord>>;
}

/// A calendar version as the deployment keeps it (W3.17, contract v22): the
/// platform's record, and when this deployment kept it, which a read as of a
/// recorded time is held to.
#[derive(Debug, Clone, PartialEq)]
pub struct KeptCalendar {
    pub record: meridian_domain::v1::CalendarRecord,
    pub kept_at_ns: i64,
}

/// A date rule version as the deployment keeps it (W3.17, contract v22).
#[derive(Debug, Clone, PartialEq)]
pub struct KeptDateRule {
    pub rule: meridian_domain::v1::DateRuleVersion,
    pub kept_at_ns: i64,
}

/// A store's contents, for an implementation to reuse.
#[derive(Debug, Default)]
pub(crate) struct Held {
    pub(crate) by_id: HashMap<String, Instrument>,

    /// A set's key to the record minted for it. The in-memory unique index.
    pub(crate) minted_for: HashMap<String, String>,

    pub(crate) history: HashMap<String, Vec<Version>>,

    pub(crate) conflicts: HashMap<String, Conflict>,

    /// Replaced ID to what replaced it, and when.
    pub(crate) replacements: HashMap<String, (String, i64)>,

    /// Contract v24: each replacement's cause and sequence.
    pub(crate) replacement_log: Vec<ReplacementKept>,
    pub(crate) templates:
        std::collections::BTreeMap<(String, String), meridian_domain::v1::SecurityTemplate>,
    pub(crate) licence_lists: std::collections::BTreeMap<i64, meridian_domain::v1::LicenceList>,
    pub(crate) state: std::collections::BTreeMap<String, String>,

    /// The venues kept, by ID (contract v18).
    pub(crate) venues: std::collections::BTreeMap<String, meridian_domain::v1::VenueRecord>,

    /// Every calendar and date rule version kept (contract v22), by ID or
    /// kind and subject, and version.
    pub(crate) calendars: std::collections::BTreeMap<(String, i64), KeptCalendar>,
    pub(crate) date_rules: std::collections::BTreeMap<(i32, String, i64), KeptDateRule>,

    /// Every event group version kept (contract v26), in sequence.
    pub(crate) event_groups: Vec<meridian_domain::v1::EventGroup>,

    /// Every company record version kept (contract v28), by ID and version.
    pub(crate) companies:
        std::collections::BTreeMap<(String, i64), meridian_domain::v1::CompanyRecord>,
}

impl Held {
    pub(crate) fn matching(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
        as_of_ns: i64,
    ) -> Vec<Instrument> {
        let mut found: Vec<Instrument> = self
            .by_id
            .values()
            .filter(|instrument| {
                instrument.identifiers.iter().any(|identifier| {
                    identifier.scheme == scheme
                        && identifier.value == value
                        && identifier.source == source
                        && identifier.covers(as_of_ns)
                })
            })
            .cloned()
            .collect();

        // A HashMap iterates in whatever order it likes, and an ambiguous
        // resolution that reports a different pair of candidates each time is
        // an incident nobody can reproduce.
        found.sort_by(|left, right| left.instrument_id.cmp(&right.instrument_id));
        found
    }

    pub(crate) fn windows(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
    ) -> Vec<(String, Identifier)> {
        let mut found: Vec<(String, Identifier)> = self
            .by_id
            .values()
            .flat_map(|instrument| {
                instrument
                    .identifiers
                    .iter()
                    .filter(|identifier| {
                        identifier.scheme == scheme
                            && identifier.value == value
                            && identifier.source == source
                    })
                    .map(|identifier| (instrument.instrument_id.clone(), identifier.clone()))
            })
            .collect();
        found.sort_by(|left, right| {
            (&left.0, left.1.valid_from_ns).cmp(&(&right.0, right.1.valid_from_ns))
        });
        found
    }

    pub(crate) fn all(&self) -> Vec<Instrument> {
        let mut all: Vec<Instrument> = self.by_id.values().cloned().collect();
        all.sort_by(|left, right| left.instrument_id.cmp(&right.instrument_id));
        all
    }

    pub(crate) fn mint(
        &mut self,
        candidate: Instrument,
        set_key: &str,
        first: Version,
    ) -> (Instrument, Stood) {
        if let Some(held) = self
            .minted_for
            .get(set_key)
            .and_then(|instrument_id| self.by_id.get(instrument_id))
        {
            return (held.clone(), Stood::AlreadyHeld);
        }
        self.minted_for
            .insert(set_key.to_string(), candidate.instrument_id.clone());
        self.history
            .entry(candidate.instrument_id.clone())
            .or_default()
            .push(first);
        self.by_id
            .insert(candidate.instrument_id.clone(), candidate.clone());
        (candidate, Stood::Minted)
    }

    pub(crate) fn write(&mut self, record: Instrument, expected: i64, entry: Version) -> Written {
        let Some(held) = self.by_id.get(&record.instrument_id) else {
            return Written::Missing;
        };
        if held.version != expected {
            return Written::Stale { held: held.version };
        }
        self.history
            .entry(record.instrument_id.clone())
            .or_default()
            .push(entry);
        self.by_id.insert(record.instrument_id.clone(), record);
        Written::Stored
    }

    pub(crate) fn history(&self, instrument_id: &str) -> Vec<Version> {
        let mut versions = self.history.get(instrument_id).cloned().unwrap_or_default();
        versions.sort_by(|left, right| right.version.cmp(&left.version));
        versions
    }

    pub(crate) fn note_conflict(&mut self, conflict: Conflict) {
        let key = conflict.key();
        match self.conflicts.get_mut(&key) {
            Some(held) => {
                held.instrument_ids = conflict.instrument_ids;
                held.last_seen_ns = conflict.last_seen_ns;
                if held.reported_by.is_empty() {
                    held.reported_by = conflict.reported_by;
                }
                if held.reason == 0 {
                    held.reason = conflict.reason;
                }
            }
            None => {
                self.conflicts.insert(key, conflict);
            }
        }
    }

    pub(crate) fn conflicts(&self) -> Vec<Conflict> {
        let mut all: Vec<Conflict> = self.conflicts.values().cloned().collect();
        all.sort_by(|left, right| {
            (left.first_seen_ns, left.key()).cmp(&(right.first_seen_ns, right.key()))
        });
        all
    }

    pub(crate) fn replace(
        &mut self,
        replaced_id: &str,
        replaced_by: &str,
        cause: i32,
        now_ns: i64,
    ) -> Replaced {
        if let Some((held, _)) = self.replacements.get(replaced_id) {
            return Replaced::AlreadyRecorded {
                replaced_by: held.clone(),
            };
        }
        self.replacements
            .insert(replaced_id.to_string(), (replaced_by.to_string(), now_ns));
        let sequence = self.replacement_log.len() as i64 + 1;
        self.replacement_log.push(ReplacementKept {
            replaced_id: replaced_id.to_string(),
            replaced_by: replaced_by.to_string(),
            replaced_at_ns: now_ns,
            cause,
            sequence,
            backfilled: false,
        });
        Replaced::Recorded
    }

    pub(crate) fn write_merge(&mut self, merge: MergeWrite) -> bool {
        let (stays_id, merged_id) = (
            merge.stays.instrument_id.clone(),
            merge.merged.instrument_id.clone(),
        );
        let at = |id: &str| self.by_id.get(id).map(|held| held.version);
        if stays_id == merged_id
            || at(&stays_id) != Some(merge.stays_expected)
            || at(&merged_id) != Some(merge.merged_expected)
            || self.replacements.contains_key(&stays_id)
            || self.replacements.contains_key(&merged_id)
        {
            return false;
        }
        // Both checked under the one lock, so both are stored.
        self.write(merge.stays, merge.stays_expected, merge.stays_entry);
        self.write(merge.merged, merge.merged_expected, merge.merged_entry);
        self.replace(
            &merged_id,
            &stays_id,
            meridian_domain::v1::ReplacementCause::Merged as i32,
            merge.replaced_at_ns,
        );
        true
    }
}
