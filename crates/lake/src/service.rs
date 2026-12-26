//! Where the lake meets the bus (W10).
//!
//! Five commands and six queries in; three events heard and one more kept
//! from; three queries asked; six events out. A data plugin records prices, bars,
//! and from contract v19 trades and quotes, in batches, and declines what it
//! cannot serve of a want; the reading roles read prices, bars and the
//! datasets, and `signal` and `ems` trades and quotes; the dashboard sets and
//! lists the priority and lists the datasets.
//!
//! Trades are published unconflated, every one, and a reader that lost some
//! reads those recorded after the watermark it last saw (W10.5, W10.6; the
//! plan's Q33); quotes are conflated per subject, dataset, venue and asset,
//! as prices are per subject, dataset, kind, venue and asset. The conductor's data configuration is
//! heard and kept; a merged record (W3.8) is followed by alias; the misses a
//! plugin reports (W3.2, W3.15) are counted. The instrument store is asked
//! whether a row's subjects are held (W3.6) and what cash instrument a
//! currency's code names (W3.1), and the conductor which version each
//! instance was launched at (W8.2).
//!
//! # Who asked
//!
//! A query's envelope says whose read it is: a plugin's, its scope marked
//! as applying, answered within the plugin's entitlements and named by the
//! instance its sidecar stamped; or a core component's -- the dashboard's --
//! answered whole. A batch is the instance's its sidecar stamped as the
//! publisher, and every row's `Source.instance` must be that one.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

pub use meridian_bus::owners::{
    is_record_write, RECORD_LIVENESS, RECORD_QUALITY_ASSESSMENTS, SPLIT_PARTITION, TAKE_SHARD,
};
use meridian_bus::{refusal_with_status, Bus, Envelope, RefusalStatus, ASK_AGAIN_NS};
pub use meridian_bus::{REDELIVER_STANDING_NS, SWEEP_EVERY};
use meridian_domain::date::Date;
use meridian_domain::lake;
use meridian_domain::money::{asset_of, Asset, CashInstruments, ISO4217};
use meridian_domain::v1::PartitionSequence;
use meridian_domain::v1::{
    AssetClass, Compounding, InstrumentType, ListRatesReply, ListRatesRequest, RateKind,
    RecordRatesRequest, TenorUnit, ValueUnit,
};
use meridian_domain::v1::{
    BarsRecordedEvent, DatasetRef, DeclineWantReply, DeclineWantRequest, EntitlementsChangedEvent,
    ExecutionCost, Identifier, InstrumentReplacedEvent, ListBarsReply, ListBarsRequest,
    ListDatasetsReply, ListDatasetsRequest, ListExecutionCostsReply, ListExecutionCostsRequest,
    ListOutcomesReply, ListOutcomesRequest, ListPricesReply, ListPricesRequest, ListQuotesReply,
    ListQuotesRequest, ListSourcePrioritiesReply, ListSourcePrioritiesRequest, ListTradesReply,
    ListTradesRequest, MissingInstrumentDetectedEvent, MissingVenueDetectedEvent,
    ObservationsWantedEvent, OutcomesRecordedEvent, PluginCatalogue, PluginLaunchState, PriceBasis,
    PriceKind, PricesRecordedEvent, QuoteCharacteristic, QuotesRecordedEvent, RatesRecordedEvent,
    ReadPluginCatalogueRequest, RecordBarsRequest, RecordExecutionCostsRequest,
    RecordObservationsReply, RecordOutcomesRequest, RecordPricesRequest, RecordQuotesRequest,
    RecordTradesRequest, ResolveIdentifierReply, ResolveIdentifierRequest, ResolveInstrumentReply,
    ResolveInstrumentRequest, SetSourcePriorityRequest, SourceChoice, SourcePriority,
    SourceTimeKind, SubjectRef, TcaBenchmark, TradeCharacteristic, TradesRecordedEvent, Unanswered,
    UnansweredReason, WantWithdrawnEvent, Watermark,
};
use meridian_domain::v1::{
    CorporateActionKind, CorporateActionsRecordedEvent, ListCorporateActionsReply,
    ListCorporateActionsRequest, RecordCorporateActionsRequest, ResolveCompanyRequest,
};
use meridian_domain::v1::{
    Expiration, ListExpirationsReply, ListExpirationsRequest, ListSeriesReply, ListSeriesRequest,
    ListStatisticsReply, ListStatisticsRequest, RecordSeriesRequest, RecordStatisticsRequest,
    RenewWantsReply, RenewWantsRequest, SeriesRecordedEvent, StatisticKind,
    StatisticsRecordedEvent, SubjectRole,
};
use meridian_domain::v1::{
    QualityReason, QualityState, RecordQualityAssessmentsReply, RecordQualityAssessmentsRequest,
};
use meridian_pb::bounds;
use prost::Message;

pub use meridian_clock::Clock;

mod as_routed;
mod filings;

use crate::config::{DataConfig, Reader};
use crate::read::{self, Against, Read};
use crate::row::{DataType, Observation};
use crate::store::{rank, Assessment, Query, Store, WantChange, WantChangeKind, When};

pub const RECORD_PRICES: &str = "platform.lake.command.record-prices";
pub const RECORD_BARS: &str = "platform.lake.command.record-bars";
pub const RECORD_TRADES: &str = "platform.lake.command.record-trades";
pub const RECORD_QUOTES: &str = "platform.lake.command.record-quotes";
pub const RECORD_OUTCOMES: &str = "platform.lake.command.record-outcomes";
/// Contract v27, the rates slice (W10.4, W10.6).
pub const RECORD_RATES: &str = "platform.lake.command.record-rates";
pub const LIST_RATES: &str = "platform.lake.query.list-rates";
/// Contract v28, listed options and futures (W10.4, W10.6; ruling 561).
pub const RECORD_SERIES: &str = "platform.lake.command.record-series";
pub const LIST_SERIES: &str = "platform.lake.query.list-series";
/// Contract v28, amended 2026-10-28 (W10.6; rulings 856, 858 and 859).
pub const LIST_EXPIRATIONS: &str = "platform.lake.query.list-expirations";
pub const RECORD_STATISTICS: &str = "platform.lake.command.record-statistics";
pub const LIST_STATISTICS: &str = "platform.lake.query.list-statistics";
/// Contract v28, track B (W10.4, W10.6, W12.8): a signal plugin's derived
/// series and saved scenarios.
pub const RECORD_DERIVED_SERIES: &str = "platform.lake.command.record-derived-series";
pub const LIST_DERIVED_SERIES: &str = "platform.lake.query.list-derived-series";
pub const RECORD_SCENARIOS: &str = "platform.lake.command.record-scenarios";
pub const LIST_SCENARIOS: &str = "platform.lake.query.list-scenarios";
/// Contract v28, the filings slice (W10.4, W10.6): declared corporate
/// actions, a cash dividend in v28.
pub const RECORD_CORPORATE_ACTIONS: &str = "platform.lake.command.record-corporate-actions";
pub const LIST_CORPORATE_ACTIONS: &str = "platform.lake.query.list-corporate-actions";
/// Contract v28, the filings slice (W10.4 to W10.6): filings, reported
/// facts and rating actions; and, the guardrail's second move-out, holdings
/// reports and their holdings ([`filings`]).
pub const RECORD_FILINGS: &str = "platform.lake.command.record-filings";
pub const LIST_FILINGS: &str = "platform.lake.query.list-filings";
pub const RECORD_REPORTED_FACTS: &str = "platform.lake.command.record-reported-facts";
pub const LIST_REPORTED_FACTS: &str = "platform.lake.query.list-reported-facts";
pub const RECORD_RATING_ACTIONS: &str = "platform.lake.command.record-rating-actions";
pub const LIST_RATING_ACTIONS: &str = "platform.lake.query.list-rating-actions";
pub const RECORD_HOLDINGS_REPORTS: &str = "platform.lake.command.record-holdings-reports";
pub const RECORD_HOLDINGS: &str = "platform.lake.command.record-holdings";
pub const LIST_HOLDINGS: &str = "platform.lake.query.list-holdings";
/// A company subject's record (contract v28, W3.32): asked by its `ENT-` ID.
pub const RESOLVE_COMPANY: &str = "platform.reference.query.resolve-company";
/// Contract v29 (ruling 680; W10.4 to W10.6): a pool's or a class's factor.
pub const RECORD_FACTORS: &str = "platform.lake.command.record-factors";
pub const LIST_FACTORS: &str = "platform.lake.query.list-factors";
pub const DECLINE_WANT: &str = "platform.lake.command.decline-want";
/// Contract v28, amended 2026-10-30 (W10.7; rulings 834 and 885): a
/// sidecar's open subscriptions' wants, renewed once per lease.
pub const RENEW_WANTS: &str = "platform.lake.command.renew-wants";
/// Contract 31's lake operations whose build is v32's (F-P6): the wants rows
/// (v32 item 6) and kept state (item 7), each answered `UNIMPLEMENTED` by a
/// handler of its own until then. Contract 32's subjects read (row 16)
/// joins them until it is built after the lake lane.
pub const NOT_SERVED: [&str; 9] = [
    "RegisterWants",
    "CancelWants",
    "ListWants",
    "AnswerWant",
    "ReadKeptState",
    "WriteKeptState",
    "DeleteKeptState",
    "ListKeptState",
    "ListDatasetSubjects",
];
/// A sidecar's lease on the wants it renews (ruling 885): renewed every
/// lease, a want no renewal named for two is withdrawn, or after its
/// dataset's cadence where that is longer.
pub use meridian_bus::constants::WANT_LEASE_SECONDS;
pub const SET_SOURCE_PRIORITY: &str = "platform.lake.command.set-source-priority";
pub const LIST_PRICES: &str = "platform.lake.query.list-prices";
/// W10.10 (contract v26): one bounded, read-only query over a kind.
pub const QUERY_LAKE: &str = "platform.lake.query.query-lake";
pub const LIST_BARS: &str = "platform.lake.query.list-bars";
pub const LIST_TRADES: &str = "platform.lake.query.list-trades";
pub const LIST_QUOTES: &str = "platform.lake.query.list-quotes";
pub const LIST_OUTCOMES: &str = "platform.lake.query.list-outcomes";
pub const LIST_DATASETS: &str = "platform.lake.query.list-datasets";
// Contract v27 (W10.11): execution costs, the analytics component's rows.
pub const RECORD_EXECUTION_COSTS: &str = "platform.lake.command.record-execution-costs";
pub const LIST_EXECUTION_COSTS: &str = "platform.lake.query.list-execution-costs";
pub const LIST_SOURCE_PRIORITIES: &str = "platform.lake.query.list-source-priorities";
/// Contract v30 (W10.14): a deployment admin reads the dataset gaps.
pub const LIST_DATASET_GAPS: &str = "platform.lake.query.list-dataset-gaps";
/// Contract v30 (W10.6; the resilience spec's section 8): a deployment admin
/// reads the switches of the default reads' sources.
pub const LIST_SOURCE_SWITCHES: &str = "platform.lake.query.list-source-switches";
pub const OBSERVATIONS_WANTED: &str = "platform.lake.event.observations-wanted";
/// A lake read handed on, unchanged, by a reader member to the writer, which
/// alone serves it, and the writer's reply (contract v30, stage B; topics.md,
/// "Component topics"; approved 2026-11-10): a read whose answer depends on
/// the writer's own acts or memory -- one that raises a want, which is the
/// writer's recorded act, or whose answer says what a source declined or a
/// dataset's liveness, which only the writer's commands set. The answer
/// never depends on which member takes the read.
/// INTERIM(v32): removed by contract 31's row 24 (F-P7); v32 item 3 deletes the hand-on.
pub const READ_FROM_WRITER: &str = "platform.lake.internal.read-from-writer";
/// A write handed to the writer group owning its datasets (step 3d; the
/// resilience spec's section 6.7): the public write, unchanged.
/// INTERIM(v32): removed by contract 31's row 24 (F-P7); v32 item 3 deletes the hand-on.
pub const INTERNAL_RECORD: &str = "platform.lake.internal.record";

/// The writer group a lake write is its owner's by, read from its request
/// before its handler checks any row (step 3d; the ownership pre-check
/// decided 2026-11-13): a write answering a want is group 0's, which holds
/// the wants; one whose rows are every one of one other group's datasets is
/// that group's; a split is its range's dataset's group's. None where the
/// write spans groups or is this group's own, which its handler takes.
pub fn owner_of_write(
    groups: meridian_changes::groups::Groups,
    topic: &str,
    envelope: &Envelope,
) -> Option<u32> {
    if topic == SPLIT_PARTITION {
        let request =
            meridian_domain::v1::SplitPartitionRequest::decode(envelope.payload.as_slice()).ok()?;
        return Some(groups.owner_by(
            &request.partition,
            crate::range::dataset_of(&request.partition),
        ));
    }
    let (_, rows, want_id) = rows_of(topic, envelope).ok()?;
    if !want_id.is_empty() {
        return Some(0);
    }
    // A dataset whose open ranges span groups is the handler's to split.
    let mut owners = rows.iter().map(|row| whole_owner(groups, row.dataset()));
    let first = owners.next()??;
    owners.all(|group| group == Some(first)).then_some(first)
}

/// The group owning each of `rows` of `dataset` (step 3d; ruling 2 of
/// 2026-11-14): the group of the open range holding the row's anchor, as
/// `groups` last read the ranges. The anchor is the hash of the row's first
/// subject, except for a key sent under one record of a replacement and held
/// under the other: its anchor is read from `store`, in one look for the
/// batch, and only where the dataset's open ranges span groups.
/// Refused where [`anchors_of_rows`] is.
pub fn owners_of_rows(
    groups: meridian_changes::groups::Groups,
    store: &dyn Store,
    dataset: &str,
    rows: &[Observation],
) -> crate::store::Result<Vec<u32>> {
    if let Some(group) = whole_owner(groups, dataset) {
        return Ok(vec![group; rows.len()]);
    }
    Ok(ranges_of_rows(groups, store, dataset, rows)?
        .iter()
        .map(|range| groups.owner_by(range, dataset))
        .collect())
}

/// The open range each of `rows` of `dataset` goes to, as this member last
/// read its ranges (step 3d; ruling 2 of 2026-11-14): its anchor's
/// ([`anchors_of_rows`]), the dataset itself where it has none. Refused
/// where that is.
pub fn ranges_of_rows(
    groups: meridian_changes::groups::Groups,
    store: &dyn Store,
    dataset: &str,
    rows: &[Observation],
) -> crate::store::Result<Vec<String>> {
    let open = crate::range::leaves(&groups.ranges_of(dataset));
    Ok(anchors_of_rows(groups, store, dataset, rows)?
        .into_iter()
        .map(|anchor| holding(&open, dataset, anchor))
        .collect())
}

/// The anchor each of `rows` of `dataset`, one write's, goes by: the hash of
/// its key's first subject in the write, or, for a subject an alias names,
/// the anchor its key was first recorded under. The one rule for the group a
/// row is routed to, the database it is written in and the range it is
/// served in, whether or not the lake keeps it (the ruling of 2026-12-24): a
/// key can hold an anchor from when its dataset was kept, and by two rules
/// one group takes a row the store then finds another's.
///
/// A row recorded is placed by the anchor its key is held under, whichever
/// subject it names, and a key held under another subject than its row's is
/// one an alias names both of, or, where the key's held version is in the
/// database the row is written in, the row is refused (rule 5); held in
/// another database, it is not found. So the replaced one counts as the one
/// that stays does, and no anchor is read for a subject no alias names.
///
/// Nothing is read of a dataset this member knows no ranges of. The aliases
/// or the anchors unread, the rows' ranges are not known, and the write is
/// refused, UNAVAILABLE, to be asked again: never taken for no alias or no
/// anchor (M2 section 5 rule 8; the ruling of 2026-12-23). By its new
/// subject alone a restated row's own group passed it over, and one group
/// writing both ranges began it again in the wrong one.
pub(crate) fn anchors_of_rows(
    groups: meridian_changes::groups::Groups,
    store: &dyn Store,
    dataset: &str,
    rows: &[Observation],
) -> crate::store::Result<Vec<u16>> {
    let key = |row: &Observation| (row.data_type().code(), row.meta().row_key.clone());
    // INTERIM(v32): with one writer group a member knows no ranges of a dataset split into several, so a row served and not kept whose key was first recorded under another record of a replacement goes by its own subject and not by that anchor, and can be served in another range than its key's; so can one by a member of several groups that has not read the split yet, where its own group writes that range; ended by rows PR 1c
    let mut anchors = if groups.ranges_of(dataset).is_empty() {
        BTreeMap::new()
    } else {
        let unread = |failed| crate::store::StoreError::range_unread(dataset, &failed);
        let named: BTreeSet<String> = (store.aliases().map_err(unread)?.into_iter())
            .flat_map(|(replaced, stays)| [replaced, stays])
            .collect();
        // INTERIM(v32): a key held in one database, sent under a subject no alias joins to its own whose range is in another database, one group's or another's, is recorded there as a new key and answered a success, where the spec refuses it INVALID_ARGUMENT (scale-out 6.1); nothing recorded is lost; the proposal that prices a probe of every key is decided with A2's direct-write cost, and this line ends by its outcome
        let renamed: Vec<(i16, String)> = rows
            .iter()
            .filter(|row| named.contains(row.subject()))
            .map(key)
            .collect();
        if renamed.is_empty() {
            BTreeMap::new()
        } else {
            store.anchors(dataset, &renamed).map_err(unread)?
        }
    };
    Ok(rows
        .iter()
        .map(|row| {
            *anchors
                .entry(key(row))
                .or_insert_with(|| crate::range::hash(row.subject()))
        })
        .collect())
}

/// The range of `open`, `dataset`'s open ones, holding `anchor`; the dataset
/// itself where none does.
fn holding(open: &[(crate::range::Open, u32)], dataset: &str, anchor: u16) -> String {
    open.iter()
        .find(|(range, _)| range.holds(anchor))
        .map_or_else(|| dataset.to_string(), |(range, _)| range.partition.clone())
}

/// The group owning every open range of `dataset`, as this member last read
/// them (step 3d; ruling 2 of 2026-11-14); none where its ranges span
/// groups.
pub fn whole_owner(groups: meridian_changes::groups::Groups, dataset: &str) -> Option<u32> {
    let named = groups.ranges_of(dataset);
    if named.is_empty() {
        return Some(groups.owner(dataset));
    }
    let open = crate::range::leaves(&named);
    let first = open.first().map(|(_, group)| *group)?;
    open.iter()
        .all(|(_, group)| *group == first)
        .then_some(first)
}

pub const WANT_WITHDRAWN: &str = "platform.lake.event.want-withdrawn";
pub const ENTITLEMENTS_CHANGED: &str = "platform.config.event.entitlements-changed";
pub const INSTRUMENT_REPLACED: &str = "platform.reference.event.instrument-replaced";
pub const INSTRUMENT_MISSING: &str = "platform.reference.event.missing-instrument-detected";
pub const VENUE_MISSING: &str = "platform.reference.event.missing-venue-detected";
pub const RESOLVE_INSTRUMENT: &str = "platform.reference.query.resolve-instrument";
pub const RESOLVE_IDENTIFIER: &str = "platform.reference.query.resolve-identifier";
pub const PLUGIN_CATALOGUE: &str = "platform.config.query.read-plugin-catalogue";

/// Every launch in the catalogue, read a page at a time with
/// `launches_only` (contract v28's amendment, ruling 696), `ask` putting
/// each request to the conductor.
pub(crate) fn launches_in_pages(
    ask: impl Fn(ReadPluginCatalogueRequest) -> Result<PluginCatalogue, String>,
) -> Result<PluginCatalogue, String> {
    let mut asked = ReadPluginCatalogueRequest {
        launches_only: true,
        ..Default::default()
    };
    let mut held = PluginCatalogue::default();
    // More pages than any catalogue's launches fill.
    for _ in 0..1000 {
        let page = ask(asked.clone())?;
        held.launches.extend(page.launches);
        if page.next_cursor.is_empty() || page.next_cursor == asked.cursor {
            return Ok(held);
        }
        asked.cursor = page.next_cursor;
    }
    Err("the catalogue's launches ran past 1000 pages".to_string())
}
/// A dataset's calendar, read for the closed-day flag (W3.19, W10.4).
pub const READ_CALENDAR: &str = "platform.reference.query.read-calendar";
/// A calendar's new version, heard to re-check the flag (W3.17, W10.4).
pub const CALENDAR_APPLIED: &str = "platform.reference.event.calendar-applied";

/// A company's platform ID begins with this (contract v28, ruling 594).
const COMPANY_PREFIX: &str = "ENT-";

/// A dataset's subject for a data type's recorded rows.
pub fn recorded_topic(dataset: &str, data_type: DataType) -> String {
    match data_type {
        DataType::Price => format!("platform.lake.{dataset}.event.prices-recorded"),
        DataType::Bar => format!("platform.lake.{dataset}.event.bars-recorded"),
        DataType::Trade => format!("platform.lake.{dataset}.event.trades-recorded"),
        DataType::Quote => format!("platform.lake.{dataset}.event.quotes-recorded"),
        DataType::Outcome => format!("platform.lake.{dataset}.event.outcomes-recorded"),
        DataType::Rate => format!("platform.lake.{dataset}.event.rates-recorded"),
        // Contract v28 (W10.5): conflated per subject, series key, kind and
        // business date.
        DataType::Statistic => format!("platform.lake.{dataset}.event.statistics-recorded"),
        // Contract v28, the filings slice (W10.5): never conflated.
        DataType::CorporateAction => {
            format!("platform.lake.{dataset}.event.corporate-actions-recorded")
        }
        DataType::Filing => format!("platform.lake.{dataset}.event.filings-recorded"),
        // Contract v29 (W10.5): every version, never conflated.
        DataType::Factor => format!("platform.lake.{dataset}.event.factors-recorded"),
        // Contract v28, amended 2026-10-30 (W10.5; rulings 847 and 886): a
        // listed series, conflated per subject, dataset and series key.
        DataType::Series => format!("platform.lake.{dataset}.event.series-recorded"),
        // Read, not heard (contract v28, W10.5): facts, holdings and rating
        // actions arrive in bulk and lag their periods by weeks.
        DataType::ReportedFact
        | DataType::RatingAction
        | DataType::HoldingsReport
        | DataType::Holding => String::new(),
        // Never published: read within each reader's account scope (W10.11).
        // A signal plugin's derived values and saved scenarios are read,
        // never published (contract v28, W10.5).
        DataType::ExecutionCost | DataType::Derived | DataType::Scenario => String::new(),
    }
}

/// How long the lake waits on the instrument store or the conductor: a
/// batch the store does not answer in it is refused to be tried again.
const ASKING: Duration = Duration::from_secs(3);

pub const RETENTION_EVERY: Duration = Duration::from_secs(3600);

/// How often the trades recorded are logged, per second over the minute:
/// what the `lake_trades_recorded_per_second` band reads (contract v19, Q40).
pub const TRADES_LOGGED_EVERY: Duration = Duration::from_secs(60);

/// How long the catalogue's launched versions are read again after.
const VERSIONS_FOR_NS: i64 = 300 * 1_000_000_000;

/// A record's class and type the instrument store answered while it was
/// still to be completed, and when.
type Unsettled = ((i32, i32), i64);

/// How long the lake keeps a record's class and type the instrument store
/// answered while the record was still to be completed -- provisional, or
/// its class not yet in force -- before asking again: a person
/// completing it later (W3.10) is heard within this, never only after a
/// restart. A complete record's is kept for good, a replacement's from its
/// announcement.
const UNSETTLED_FOR_NS: i64 = 15 * 1_000_000_000;

/// How long a read that asked a source for a dataset served, not kept,
/// waits for the served answer (W10.7, "the lake answers the waiting
/// reader"; ruling 734): within every reader's own read timeout.
pub use meridian_bus::constants::SERVED_WAIT_SECONDS;

/// How many series' records a ListSeries asks the instrument store at once.
const SERIES_ASKED_AT_ONCE: usize = 32;

/// A ListSeries page's rows end within this many bytes (rulings 816 and 823:
/// filled to the broker's half, as the catalogue's and a job's answer's
/// pages are), less room for the rest of the reply.
pub const SERIES_PAGE_BUDGET: usize = 512 * 1024 - 4 * 1024;

/// What a series adds to a page beside its own bytes: its tag and length,
/// and the record's ID the instrument store fills after the page is cut.
const SERIES_ROW_OVERHEAD: usize = 48;

/// The most series records remembered; past it they are forgotten and
/// asked again.
const SERIES_RECORDS_KEPT: usize = 200_000;

/// What a read waiting on a want of a dataset served, not kept, hears
/// (ruling 734): the rows served for it, or the subjects declined.
#[derive(Debug, Clone)]
enum Heard {
    Served(Vec<Observation>),
    Declined(Vec<String>),
}

/// A read waiting on a want of a dataset served, not kept: its dataset,
/// the subjects it asked, and what it hears.
struct Waiting {
    dataset: String,
    subjects: BTreeSet<String>,
    heard: std::sync::mpsc::Receiver<Heard>,
}

/// A want open, coalescing readers' identical asks.
#[derive(Debug, Clone)]
struct OpenWant {
    event: ObservationsWantedEvent,
    asked_by: BTreeSet<String>,
    asked_at_ns: i64,
    published_at_ns: i64,
    cadence_ns: i64,
    settled: BTreeSet<String>,
    /// When a sidecar's renewal last asked it (ruling 885); 0 for a want
    /// only reads asked. Equal to `asked_at_ns` while a renewal is the last
    /// ask, and then the want lapses after two leases, not two cadences.
    renewed_at_ns: i64,
}

/// A want's key: its dataset, data type, kinds, length, date, range,
/// standing, subjects, and from contract v28 (amended 2026-10-28; ruling 821)
/// its series named by key and whether it is of every series. A window is no
/// part of it: readers' windows on one key are one want, its window their
/// union.
type WantKey = (
    String,
    String,
    Vec<i32>,
    i64,
    String,
    i64,
    i64,
    bool,
    Vec<String>,
    Vec<String>,
    bool,
);

#[derive(Default)]
struct Wants {
    by_key: BTreeMap<WantKey, String>,
    open: BTreeMap<String, OpenWant>,
}

/// The lake, serving.
pub struct Lake {
    bus: Arc<Bus>,
    /// A reader member (contract v30, stage B): it serves reads alone, and
    /// does none of the writer's acts -- no want asked or kept, nothing heard
    /// kept, no sweep or retention -- holding what it hears in memory only.
    reads_only: bool,
    hands_reads_on: std::sync::atomic::AtomicBool,
    store: Arc<dyn Store>,
    pub(crate) clock: Arc<dyn Clock>,
    config: RwLock<DataConfig>,
    wants: Mutex<Wants>,
    /// The reads waiting on each want of a dataset served, not kept (W10.7;
    /// ruling 734), by want ID: what is served for the want is handed to
    /// them, since the lake keeps none of it to read again.
    waiting: Mutex<BTreeMap<String, Vec<std::sync::mpsc::Sender<Heard>>>>,
    /// What a source declined, by dataset, subject and the date or range its
    /// want asked (contract v19): its reason and when. Shared, so a read
    /// takes it without copying it, and replaced whole by a decline, which
    /// lets go of every one that no longer stands (stage M; the store
    /// memory audit of 2026-11-09, item 11).
    declined: Mutex<Arc<read::Declined>>,
    /// Trades recorded since the band last read them.
    trades_recorded: std::sync::atomic::AtomicU64,
    /// Each record the instrument store said it holds, with its asset class
    /// and type: a rate's subject is a referential record (contract v27).
    held: Mutex<BTreeMap<String, (i32, i32)>>,
    /// Each record the instrument store answered still to be completed,
    /// with what it answered and when: asked again after
    /// [`UNSETTLED_FOR_NS`].
    unsettled: Mutex<BTreeMap<String, Unsettled>>,
    cash: Mutex<CashInstruments>,
    versions: Mutex<(BTreeMap<String, String>, i64)>,
    /// Contract v27 (W10.4; ruling 418): the latest liveness per dataset
    /// and venue. Not a row, never kept as one: measurement a data plugin
    /// sends again within seconds, so a restart loses nothing it needs.
    liveness: Mutex<BTreeMap<(String, String), meridian_domain::v1::DatasetLiveness>>,
    /// A read's answer held for its next pages (rulings 798, 808).
    pages: Mutex<crate::pages::Held>,
    /// Whole answers built at once, at most so many (rulings 957, 958).
    building: crate::pages::Building,
    /// Whole answers built since the lake started.
    built: std::sync::atomic::AtomicU64,
    /// Moved by every change a held answer was answered under -- the
    /// entitlements, the licences, a priority -- so none is served after it.
    generation: std::sync::atomic::AtomicU64,
    /// Each series key's record the instrument store holds, once it holds
    /// one (W3.1): a record's ID is never another's.
    series_records: Mutex<BTreeMap<String, String>>,
    /// The `control` partition's sequence its tail has published to (step
    /// 3b): what an assessment, an amendment, a priority or an alias
    /// committed after it is published from.
    control_published: Mutex<u64>,
    /// Each public read's handler by its topic: what a read handed on by a
    /// reader member ([`READ_FROM_WRITER`]) is answered by on the writer.
    read_handlers: RwLock<BTreeMap<&'static str, meridian_bus::Handler>>,
    /// Each gap asked again of its data plugin (W10.14), by its ID: the gap
    /// as recorded, the wants still open for it, and when it was asked.
    refetching: Mutex<BTreeMap<String, Refetching>>,
    /// The sources the default reads pass over now, as the lake last
    /// recorded their switches (contract v30, W10.6; the resilience spec's
    /// section 8): rebuilt from the records at start.
    switches: Mutex<crate::switches::Switches>,
    /// Each dataset's lane (step 3d, group commit; the resilience spec's
    /// section 6.5): the batches waiting for its transaction in flight.
    /// The book's count of writer groups ([`Lake::with_book_groups`]).
    book_groups: std::sync::atomic::AtomicU32,
    /// The broker holding the write-ahead stream, in `ha`
    /// ([`Lake::with_write_ahead`]): where a shard's raise reads the
    /// stream's place (review c5a H2).
    write_ahead: std::sync::OnceLock<async_nats::Client>,
    /// The write-ahead stream's identity, its creation time (ns), as the
    /// writer last read it: stamped with each write's place (c5a2 N4).
    stream: std::sync::atomic::AtomicI64,
    lanes: meridian_changes::group_commit::Lanes<
        LanePart,
        Result<crate::store::Recorded, crate::store::StoreError>,
    >,
    /// Its writer group and the lake's count (step 3d; section 6.1): the
    /// datasets it writes, and those it hands to their owners.
    groups: meridian_changes::groups::Groups,
    /// Called before each standing want a take delivers again is published.
    #[cfg(test)]
    pub(crate) resending: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

/// A gap asked again of its data plugin (W10.14): recovered once every want
/// asked for it is answered, unrecovered at a decline or past
/// [`GAP_REFETCH_NS`].
struct Refetching {
    gap: meridian_domain::v1::DatasetGap,
    wants: BTreeSet<String>,
    asked_at_ns: i64,
}

/// How long a gap's want waits for its rows before the gap is marked
/// unrecovered: ten minutes, a vendor's history read and recorded at least.
pub const GAP_REFETCH_NS: i64 = 10 * 60 * 1_000_000_000;

/// What a batch did, as its parts are published: what its reply counts,
/// the datasets it wrote and the subjects it named.
#[derive(Default)]
struct Said {
    reply: RecordObservationsReply,
    /// Each with where the commit of its rows left it
    /// ([`crate::store::Recorded::left_at`]).
    datasets: BTreeMap<String, Option<u64>>,
    subjects: Vec<String>,
    /// Whether a group took some rows of a part handed to it and not all:
    /// recorded, and counted nowhere above, since the part is routed again.
    taken_short: bool,
}

impl Said {
    /// `dataset` written, left at `at`: a part of it left at no one place,
    /// a range's, leaves it at none.
    fn wrote(&mut self, dataset: String, at: Option<u64>) {
        self.datasets
            .entry(dataset)
            .and_modify(|held| *held = held.zip(at).map(|(held, at)| held.max(at)))
            .or_insert(at);
    }
}

/// A move's hold of one request (section 6.8): from its beginning,
/// [`meridian_changes::moves::hold_now`].
struct Hold(std::time::Instant);

impl Hold {
    fn begun() -> Self {
        Self(std::time::Instant::now() + meridian_changes::moves::hold_now())
    }

    fn lasts(&self) -> bool {
        std::time::Instant::now() < meridian_changes::moves::held_until(self.0)
    }

    /// The wait before what is held is tried again.
    fn wait(&self) {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

/// The lake's change log, read from its store.
struct LakeLog(Arc<dyn Store>);

impl meridian_changes::ChangeLog for LakeLog {
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        self.0.read_changes(partition, after, most_bytes)
    }
}

/// The analytics component's instance where nothing names another (W12.2).
pub const ANALYTICS: &str = "analytics";

/// Ruling 957 (b): glibc's free memory handed back to the system, as every
/// component's sweep does (stage M; meridian_budget::sweep).
fn release_to_system() {
    meridian_budget::sweep::release_to_system();
}

static ANALYTICS_INSTANCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// Name the analytics component's instance, every copy of it: the one
/// publisher whose `on_behalf_of_instance_id` the lake reads. Set once, by
/// the lake's process at start, from what the chart says; [`ANALYTICS`]
/// otherwise.
pub fn reads_for_analytics(instance: &str) {
    let _ = ANALYTICS_INSTANCE.set(instance.to_string());
}

fn analytics_instance() -> &'static str {
    ANALYTICS_INSTANCE
        .get()
        .map(String::as_str)
        .unwrap_or(ANALYTICS)
}

pub(crate) fn reader_of(envelope: &Envelope) -> Reader {
    match envelope.meta.as_ref() {
        // A job's read (contract v26, W12.2): within the client's
        // entitlements and its role's kinds, never the component's own.
        Some(meta)
            if meta.account_scope_applies
                && meta.publisher_instance_id == analytics_instance()
                && !meta.on_behalf_of_instance_id.is_empty() =>
        {
            Reader::Plugin(meta.on_behalf_of_instance_id.clone())
        }
        // A sidecar never sets the field, and from anyone else it is
        // ignored: the reader is the publisher.
        Some(meta) if meta.account_scope_applies => {
            Reader::Plugin(meta.publisher_instance_id.clone())
        }
        _ => Reader::Core,
    }
}

/// The rows of one recorded batch that a later row of the same batch
/// supersedes under its conflation key (decisions/024; spec/one-data-access-
/// model, "Subscriptions": batched, latest value wins): by their place in
/// the batch, which is the lake's order. Each is recorded and answers a read
/// as before; only its publication is left out, since every reader's sidecar
/// would drop it for the later one anyway. A row every version of which is
/// delivered -- a trade, an outcome, a filing -- is never superseded.
/// A member's heads as `read_after` holds a read to them (step 3d; section
/// 6.1): a range split, whose children this member holds, meets any
/// sequence named of it -- "a `read_after` naming the parent is met by a
/// child once that child is open" -- since a delivery of a child's row names
/// its dataset and a sequence past the parent's close.
pub(crate) fn met_by_children(mut heads: BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    let mut parents: BTreeSet<String> = BTreeSet::new();
    for child in heads.keys() {
        let (dataset, lo, hi) = crate::range::parse(child);
        if (lo, hi) == (0, crate::range::TOP) {
            continue;
        }
        // Its dataset's full range, and every wider range of it held.
        parents.insert(dataset.to_string());
        for wider in heads.keys() {
            let (of, from, to) = crate::range::parse(wider);
            if of == dataset && from <= lo && hi <= to && (from, to) != (lo, hi) {
                parents.insert(wider.clone());
            }
        }
    }
    for parent in parents {
        heads.insert(parent, u64::MAX);
    }
    heads
}

/// The way back of a take's answer to its sidecar, inside its wait (review
/// c5a2 L1).
const TAKE_ANSWER_BACK: Duration = Duration::from_millis(250);

/// When a take received at `now` (`now_ns` on the lake's clock) must be
/// answered by: its sidecar's wait counted from `sent_at_ns`, the take's
/// `published_at_ns`, less the way back (review c5a3 L1); from `now` where
/// it says none. A sender's clock ahead of the lake's never stretches it
/// past the wait counted from receipt; one behind only brings it earlier,
/// and the sidecar asks again.
pub(crate) fn take_deadline(
    now: std::time::Instant,
    now_ns: i64,
    sent_at_ns: i64,
) -> std::time::Instant {
    let wait = meridian_changes::shard_fence::TAKE_WITHIN.saturating_sub(TAKE_ANSWER_BACK);
    let age = if sent_at_ns > 0 {
        Duration::from_nanos(now_ns.saturating_sub(sent_at_ns).max(0) as u64)
    } else {
        Duration::ZERO
    };
    now + wait.saturating_sub(age)
}

/// A take past its sidecar's wait: refused, recorded nowhere.
fn late_take() -> String {
    refusal_with_status(
        RefusalStatus::Unavailable,
        &[],
        "the take was answered after its sidecar stopped waiting: not recorded; its next take \
         asks again",
    )
}

/// One part waiting in a dataset's lane: its rows, its time, and its
/// plugin shard's stamp (step 3d, checkpoint 5, item 32).
type LanePart = (Vec<Observation>, i64, Option<crate::store::ShardStamp>);

/// A write's plugin shard and epoch as its sidecar stamped the envelope
/// (step 3d, checkpoint 5, item 32): none where it stamped no epoch.
pub(crate) fn shard_of(envelope: &Envelope) -> Option<crate::store::ShardStamp> {
    let meta = envelope.meta.as_ref()?;
    crate::store::ShardStamp::of(&meta.publisher_instance_id, meta.shard, meta.shard_epoch)
}

/// Each row's data type and row key, in the request's order: where a
/// refusal naming one row finds its place (`<field>[i]`).
fn row_keys(rows: &[Observation]) -> Vec<(i16, String)> {
    rows.iter()
        .map(|row| (row.data_type().code(), row.meta().row_key.clone()))
        .collect()
}

/// `rows` of `dataset` refused as the stream's place moves past them, or
/// never tried behind what `failed` says of their write, said:
/// their caller may hear nothing of it.
fn passed_over(dataset: &str, rows: usize, failed: &dyn std::fmt::Display) {
    tracing::warn!(
        dataset,
        rows,
        %failed,
        "a write in the stream is passed over, its rows here not all recorded or served"
    );
}

/// A store's refusal of a write as its plugin hears it: a restatement the
/// lake's rule 5 refuses is INVALID_ARGUMENT naming the field at the first
/// row of the write under that key (`series[3].meta.valid_from_ns`); every
/// other failure as the bus carries it ([`StoreError::on_the_bus`]).
///
/// [`StoreError::on_the_bus`]: crate::store::StoreError::on_the_bus
fn refusal_of(failed: crate::store::StoreError, field: &str, keys: &[(i16, String)]) -> String {
    if let Some(refused) = crate::store::key_fixed_refusal(&failed, field, keys) {
        return refused;
    }
    failed.on_the_bus()
}

/// One of the listing's counts refused: for load with its retry-after where
/// one read of it was under way and this request's wait for it ended, or
/// that read failed (the hot layer's `Count`), counted as a refusal for
/// load; as the store said it otherwise.
fn count_refused(failed: crate::store::StoreError) -> String {
    if matches!(failed, crate::store::StoreError::Overloaded(_)) {
        meridian_budget::count_refusal();
    }
    failed.on_the_bus()
}

pub(crate) fn superseded_in_batch(rows: &[Observation]) -> BTreeSet<usize> {
    let mut last: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    let mut superseded = BTreeSet::new();
    for (at, row) in rows.iter().enumerate() {
        if let Some(key) = row.conflation_key() {
            if let Some(earlier) = last.insert(key, at) {
                superseded.insert(earlier);
            }
        }
    }
    superseded
}

/// Whether `answer`, a write's `RecordObservationsReply`, counts no row:
/// none recorded, restated or found unchanged.
pub fn counts_nothing(answer: &[u8]) -> bool {
    RecordObservationsReply::decode(answer).is_ok() && counted(answer) == 0
}

/// The rows `answer`, a write's `RecordObservationsReply`, counts.
pub fn counted(answer: &[u8]) -> u32 {
    RecordObservationsReply::decode(answer)
        .map_or(0, |reply| reply.recorded + reply.restated + reply.unchanged)
}

/// A write's rows as the lake records them, by the topic it was asked on
/// (W10.4): the field its request names them by, each row as a row of its
/// kind, and the want it answers. Every topic of
/// [`meridian_bus::write_ahead::TOPICS`], each decoded as the lake's own
/// handler for it decodes it; any other refused.
pub fn rows_of(
    topic: &str,
    envelope: &Envelope,
) -> Result<(&'static str, Vec<Observation>, String), String> {
    use meridian_domain::v1;
    fn rows<R: Message + Default, T>(
        envelope: &Envelope,
        request_type: &str,
        field: &'static str,
        take: impl FnOnce(R) -> (Vec<T>, String),
        each: impl Fn(T) -> Observation,
    ) -> Result<(&'static str, Vec<Observation>, String), String> {
        let (rows, want_id) = take(decode(envelope, request_type)?);
        Ok((field, rows.into_iter().map(each).collect(), want_id))
    }
    match topic {
        RECORD_PRICES => rows(
            envelope,
            "meridian.v1.RecordPricesRequest",
            "prices",
            |r: RecordPricesRequest| (r.prices, r.want_id),
            |row| Observation::Price(Box::new(row)),
        ),
        RECORD_BARS => rows(
            envelope,
            "meridian.v1.RecordBarsRequest",
            "bars",
            |r: RecordBarsRequest| (r.bars, r.want_id),
            |row| Observation::Bar(Box::new(row)),
        ),
        RECORD_TRADES => rows(
            envelope,
            "meridian.v1.RecordTradesRequest",
            "trades",
            |r: RecordTradesRequest| (r.trades, r.want_id),
            |row| Observation::Trade(Box::new(row)),
        ),
        RECORD_QUOTES => rows(
            envelope,
            "meridian.v1.RecordQuotesRequest",
            "quotes",
            |r: RecordQuotesRequest| (r.quotes, r.want_id),
            |row| Observation::Quote(Box::new(row)),
        ),
        RECORD_OUTCOMES => rows(
            envelope,
            "meridian.v1.RecordOutcomesRequest",
            "outcomes",
            |r: RecordOutcomesRequest| (r.outcomes, String::new()),
            |row| Observation::Outcome(Box::new(row)),
        ),
        RECORD_RATES => rows(
            envelope,
            "meridian.v1.RecordRatesRequest",
            "rates",
            |r: RecordRatesRequest| (r.rates, r.want_id),
            |row| Observation::Rate(Box::new(row)),
        ),
        RECORD_STATISTICS => rows(
            envelope,
            "meridian.v1.RecordStatisticsRequest",
            "statistics",
            |r: RecordStatisticsRequest| (r.statistics, r.want_id),
            Observation::Statistic,
        ),
        RECORD_SERIES => rows(
            envelope,
            "meridian.v1.RecordSeriesRequest",
            "series",
            |r: RecordSeriesRequest| (r.series, r.want_id),
            Observation::Series,
        ),
        RECORD_DERIVED_SERIES => rows(
            envelope,
            "meridian.v1.RecordDerivedSeriesRequest",
            "values",
            |r: v1::RecordDerivedSeriesRequest| (r.values, String::new()),
            |row| Observation::Derived(Box::new(row)),
        ),
        RECORD_SCENARIOS => rows(
            envelope,
            "meridian.v1.RecordScenariosRequest",
            "scenarios",
            |r: v1::RecordScenariosRequest| (r.scenarios, String::new()),
            Observation::Scenario,
        ),
        RECORD_CORPORATE_ACTIONS => rows(
            envelope,
            "meridian.v1.RecordCorporateActionsRequest",
            "actions",
            |r: RecordCorporateActionsRequest| (r.actions, r.want_id),
            |row| Observation::CorporateAction(Box::new(row)),
        ),
        RECORD_FILINGS => rows(
            envelope,
            "meridian.v1.RecordFilingsRequest",
            "filings",
            |r: v1::RecordFilingsRequest| (r.filings, r.want_id),
            Observation::Filing,
        ),
        RECORD_REPORTED_FACTS => rows(
            envelope,
            "meridian.v1.RecordReportedFactsRequest",
            "facts",
            |r: v1::RecordReportedFactsRequest| (r.facts, r.want_id),
            |row| Observation::ReportedFact(Box::new(row)),
        ),
        RECORD_RATING_ACTIONS => rows(
            envelope,
            "meridian.v1.RecordRatingActionsRequest",
            "actions",
            |r: v1::RecordRatingActionsRequest| (r.actions, r.want_id),
            Observation::RatingAction,
        ),
        RECORD_HOLDINGS_REPORTS => rows(
            envelope,
            "meridian.v1.RecordHoldingsReportsRequest",
            "reports",
            |r: v1::RecordHoldingsReportsRequest| (r.reports, r.want_id),
            Observation::HoldingsReport,
        ),
        RECORD_HOLDINGS => rows(
            envelope,
            "meridian.v1.RecordHoldingsRequest",
            "holdings",
            |r: v1::RecordHoldingsRequest| (r.holdings, r.want_id),
            |row| Observation::Holding(Box::new(row)),
        ),
        RECORD_FACTORS => rows(
            envelope,
            "meridian.v1.RecordFactorsRequest",
            "factors",
            |r: v1::RecordFactorsRequest| (r.factors, r.want_id),
            |row| Observation::Factor(Box::new(row)),
        ),
        other => Err(format!(
            "{other} is no write the lake takes from its write-ahead stream"
        )),
    }
}

/// A ListDatasetGaps page's rows by default, and at most (W10.14).
const GAPS_PAGE: usize = 100;
const GAPS_MOST: usize = 500;

/// Each gap in its latest state, from every state recorded in order.
fn latest_gaps(
    every: Vec<meridian_domain::v1::DatasetGap>,
) -> Vec<meridian_domain::v1::DatasetGap> {
    let mut latest: BTreeMap<String, meridian_domain::v1::DatasetGap> = BTreeMap::new();
    for gap in every {
        latest.insert(gap.gap_id.clone(), gap);
    }
    latest.into_values().collect()
}

/// A gap's ID: `GAP-` and a ULID at the lake's time (W10.14), its
/// randomness a v4 UUID's.
fn gap_id(now_ns: i64) -> String {
    const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let ms = (now_ns.max(0) / 1_000_000) as u128;
    let random = uuid::Uuid::new_v4().as_u128() & ((1u128 << 80) - 1);
    let value = (ms << 80) | random;
    let ulid: String = (0..26)
        .rev()
        .map(|i| CROCKFORD[((value >> (i * 5)) & 31) as usize] as char)
        .collect();
    format!("GAP-{ulid}")
}

/// The gap recorded the moment the write-ahead stream is found to have
/// skipped `run` (approved 2026-11-11; the resilience spec's section 4): its
/// datasets not yet known (`dataset` empty), over the stream's times either
/// side of the run, unrecovered -- nothing can be asked again of no dataset --
/// so it is shown at once, and stays shown for a dataset that never writes
/// again. Each dataset's own gap names it as that dataset's next write
/// arrives.
fn unattributed_gap(run: &crate::store::Dropped, now: i64) -> meridian_domain::v1::DatasetGap {
    use meridian_domain::v1::{GapCause, GapState};
    let valid_until_ns = if run.until_at_ns > 0 {
        run.until_at_ns
    } else {
        now
    };
    let valid_from_ns = if run.after_at_ns > 0 {
        run.after_at_ns.min(valid_until_ns)
    } else {
        valid_until_ns
    };
    meridian_domain::v1::DatasetGap {
        gap_id: run.gap_id.clone(),
        dataset: String::new(),
        subjects: Vec::new(),
        valid_from_ns,
        valid_until_ns,
        cause: GapCause::WriteAheadBound as i32,
        state: GapState::Unrecovered as i32,
        recorded_at_ns: now,
        found_in_gap_id: String::new(),
    }
}

fn publisher(envelope: &Envelope) -> String {
    envelope
        .meta
        .as_ref()
        .map(|meta| meta.publisher_instance_id.clone())
        .unwrap_or_default()
}

fn decode<M: Message + Default>(envelope: &Envelope, wanted: &str) -> Result<M, String> {
    if envelope.payload_type != wanted {
        return Err(format!("expected {wanted}, got {}", envelope.payload_type));
    }
    M::decode(&envelope.payload[..]).map_err(|failed| format!("undecodable {wanted}: {failed}"))
}

fn watermark(heads: &BTreeMap<String, u64>, datasets: &BTreeSet<String>) -> Watermark {
    // Each dataset's own partition, and every range split from it (step 3d;
    // section 6.1), each at its head: a reader's catch-up reads each range
    // after its own sequence.
    let mut partitions: Vec<PartitionSequence> = Vec::new();
    for dataset in datasets {
        partitions.push(PartitionSequence {
            partition: dataset.clone(),
            sequence: heads.get(dataset).copied().unwrap_or(0),
            epoch: 0,
            generation: 0,
        });
        let ranges = heads
            .range::<str, _>((
                std::ops::Bound::Excluded(format!("{dataset}/").as_str()),
                std::ops::Bound::Unbounded,
            ))
            .take_while(|(partition, _)| partition.starts_with(&format!("{dataset}/")));
        for (partition, sequence) in ranges {
            if crate::range::is_of(partition, dataset) {
                partitions.push(PartitionSequence {
                    partition: partition.clone(),
                    sequence: *sequence,
                    epoch: 0,
                    generation: 0,
                });
            }
        }
    }
    Watermark { partitions }
}

fn subject_ref(subject: &str) -> Option<SubjectRef> {
    (!subject.is_empty()).then(|| SubjectRef {
        entity_id: subject.to_string(),
        ..Default::default()
    })
}

impl Lake {
    pub fn new(bus: Arc<Bus>, store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Arc<Lake> {
        let config = store
            .configuration()
            .ok()
            .flatten()
            .map(|event| DataConfig::from_event(&event))
            .unwrap_or_default();
        let reads_only = bus.reads_only();
        // The switches recorded so far (W10.6): what a writer taking over
        // holds as passed over, so it records none of them again.
        let mut switches = crate::switches::Switches::default();
        if !reads_only {
            match store.source_switches() {
                Ok(recorded) => switches.replay(&recorded),
                Err(failed) => {
                    tracing::warn!(%failed, "the source switches recorded could not be read; held as none")
                }
            }
        }
        Arc::new(Lake {
            bus,
            reads_only,
            hands_reads_on: Default::default(),
            clock,
            config: RwLock::new(config),
            wants: Mutex::new(Wants::default()),
            waiting: Mutex::new(BTreeMap::new()),
            declined: Mutex::new(Arc::new(BTreeMap::new())),
            trades_recorded: std::sync::atomic::AtomicU64::new(0),
            held: Mutex::new(BTreeMap::new()),
            unsettled: Mutex::new(BTreeMap::new()),
            cash: Mutex::new(CashInstruments::default()),
            versions: Mutex::new((BTreeMap::new(), 0)),
            liveness: Mutex::new(BTreeMap::new()),
            pages: Mutex::new(crate::pages::Held::default()),
            building: crate::pages::Building::default(),
            built: std::sync::atomic::AtomicU64::new(0),
            generation: std::sync::atomic::AtomicU64::new(0),
            series_records: Mutex::new(BTreeMap::new()),
            control_published: Mutex::new(
                store
                    .read_changes(meridian_changes::CONTROL, i64::MAX as u64, 1)
                    .map_or(0, |at| at.head),
            ),
            read_handlers: RwLock::new(BTreeMap::new()),
            refetching: Mutex::new(BTreeMap::new()),
            switches: Mutex::new(switches),
            lanes: Default::default(),
            groups: meridian_changes::groups::Groups::one(),
            book_groups: std::sync::atomic::AtomicU32::new(1),
            write_ahead: std::sync::OnceLock::new(),
            stream: std::sync::atomic::AtomicI64::new(0),
            store,
            #[cfg(test)]
            resending: Mutex::default(),
        })
    }

    /// The book's count of writer groups (`bor.writerGroups`; step 3d,
    /// checkpoint 5, item 32): each is asked to raise a shard's epoch before
    /// a take is answered. 1 unless told; 0 where no book runs.
    pub fn with_book_groups(&self, count: u32) {
        self.book_groups
            .store(count, std::sync::atomic::Ordering::SeqCst);
    }

    /// The broker holding the write-ahead stream (`ha`): a shard's raise
    /// keeps the stream's last sequence with the epoch, and a write the
    /// stream held at or below it is admitted whatever its epoch (review c5a
    /// H2). None in `tolerant`, where no write comes from a stream.
    pub fn with_write_ahead(&self, client: async_nats::Client) {
        let _ = self.write_ahead.set(client);
    }

    /// The write-ahead stream's identity as its writer read it (c5a2 N4).
    pub fn with_stream(&self, identity: i64) {
        self.stream
            .store(identity, std::sync::atomic::Ordering::SeqCst);
        // A move's switch keeps its places in this stream (item 191).
        self.store.in_stream(identity);
    }

    fn stream_identity(&self) -> i64 {
        self.stream.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A write's stamp, with its place in the write-ahead stream where this
    /// member knows the stream's identity; checked as a write from no
    /// stream where it does not, so a place is never stamped in stream 0
    /// (review c5a3 L2).
    pub(crate) fn in_stream(
        &self,
        stamp: crate::store::ShardStamp,
        sequence: u64,
    ) -> crate::store::ShardStamp {
        match self.stream_identity() {
            0 => stamp,
            identity => stamp.in_stream(sequence, identity),
        }
    }

    /// Its writer group and the lake's count (step 3d).
    pub fn groups(&self) -> meridian_changes::groups::Groups {
        self.groups
    }

    /// The same lake, writing for writer group `groups` (step 3d).
    pub(crate) fn grouped(
        bus: Arc<Bus>,
        store: Arc<dyn Store>,
        clock: Arc<dyn Clock>,
        groups: meridian_changes::groups::Groups,
    ) -> Arc<Lake> {
        let mut lake = Lake::new(bus, store, clock);
        if let Some(only) = Arc::get_mut(&mut lake) {
            only.groups = groups;
            // A writer of a group past the first serves its writes alone,
            // and is no reader: it keeps what it writes.
            if !groups.holds_control() {
                only.reads_only = false;
            }
        }
        lake
    }

    /// Each dataset's writer group recorded where it changed (step 3d;
    /// section 6.1): its `PartitionOwner`, in the control partition, and
    /// told on its tail. Group 0's: at its start, and with several groups at
    /// each sweep, a dataset begun since recorded at the next.
    pub fn assign(&self) {
        match self
            .store
            .record_assignments(self.groups, self.clock.now_ns())
        {
            Ok(0) => {}
            Ok(recorded) => {
                tracing::info!(
                    recorded,
                    groups = self.groups.count(),
                    "the datasets' writer groups recorded where they changed"
                );
                self.publish_control();
            }
            Err(failed) => tracing::warn!(%failed, "the datasets' writer groups were not recorded"),
        }
    }

    /// Whether this member does the lake's own work -- its control records,
    /// its wants and its sweeps -- as a writer of the group holding the
    /// control partition does; a reader member and a writer of another
    /// group do none of it (step 3d).
    fn keeps(&self) -> bool {
        !self.reads_only && self.groups.holds_control()
    }

    /// Each dataset's latest sign of life, its liveness over every venue
    /// (W10.4; ruling 418), by which a default read's stalled source is
    /// judged (the resilience spec's section 8).
    fn alive(&self) -> BTreeMap<String, i64> {
        let mut alive: BTreeMap<String, i64> = BTreeMap::new();
        for ((dataset, _), liveness) in self.liveness.lock().expect("liveness poisoned").iter() {
            let at = alive.entry(dataset.clone()).or_insert(liveness.alive_at_ns);
            *at = (*at).max(liveness.alive_at_ns);
        }
        alive
    }

    /// A default read's switches (W10.6; the resilience spec's section 8):
    /// each source it passed over that was not already, and each it served
    /// from again, recorded in the `control` partition and published. The
    /// writer's alone; a record that did not commit is made again by the
    /// next such read.
    fn note_switches(&self, data_type: DataType, switching: &[read::Switching]) {
        if self.reads_only || switching.is_empty() {
            return;
        }
        let mut held = self.switches.lock().expect("switches poisoned");
        let made = held.observe(data_type, switching, self.clock.now_ns());
        if held.over_bound() {
            tracing::warn!(
                most = crate::switches::HELD_MOST,
                "the lake holds as many passed-over sources as it may: a switch is recorded, and its switch back is not"
            );
        }
        if made.is_empty() {
            return;
        }
        match self.store.record_switches(&made) {
            Ok(()) => {
                drop(held);
                for switch in &made {
                    tracing::warn!(
                        data_type = switch.data_type,
                        from = switch.from_dataset,
                        to = switch.to_dataset,
                        reason = switch.reason,
                        subjects = switch.subjects.len(),
                        "a default read's source switched"
                    );
                }
                self.publish_control();
            }
            Err(failed) => {
                held.forget(&made);
                tracing::warn!(%failed, "a source switch was not recorded; the next default read records it");
            }
        }
    }

    /// W10.6 (contract v30; the resilience spec's section 8): a deployment
    /// admin reads the switches of the default reads' sources, and the
    /// switches back, newest first, by data type and dataset, a page at a
    /// time. Changes nothing.
    /// The deployment's source priorities (W10.2): every one, whole, to
    /// the dashboard; from contract v30 to the eight roles that read the
    /// lake too (ruling 454; step 3c's question 7), each answered with the
    /// datasets the asker is entitled to read, one it may not left out of
    /// each priority's list and a priority with none left not answered.
    pub(crate) fn list_priorities(
        &self,
        envelope: &Envelope,
    ) -> Result<ListSourcePrioritiesReply, String> {
        let priorities = self
            .store
            .priorities()
            .map_err(|failed| failed.to_string())?;
        let reader = reader_of(envelope);
        if reader == Reader::Core {
            return Ok(ListSourcePrioritiesReply { priorities });
        }
        let config = self.config();
        Ok(ListSourcePrioritiesReply {
            priorities: priorities
                .into_iter()
                .filter_map(|mut priority| {
                    priority
                        .datasets
                        .retain(|dataset| config.fields_for(dataset, &reader).is_some());
                    (!priority.datasets.is_empty()).then_some(priority)
                })
                .collect(),
        })
    }

    pub(crate) fn list_source_switches(
        &self,
        request: meridian_domain::v1::ListSourceSwitchesRequest,
    ) -> Result<meridian_domain::v1::ListSourceSwitchesReply, String> {
        let mut switches: Vec<meridian_domain::v1::SourceSwitched> = self
            .store
            .source_switches()
            .map_err(|failed| failed.to_string())?
            .into_iter()
            .filter(|s| request.data_type.is_empty() || s.data_type == request.data_type)
            .filter(|s| {
                request.dataset.is_empty()
                    || s.from_dataset == request.dataset
                    || s.to_dataset == request.dataset
            })
            .collect();
        // Newest first: the records are in the order recorded.
        switches.reverse();
        let page = match request.page_size {
            0 => GAPS_PAGE,
            asked => (asked as usize).min(GAPS_MOST),
        };
        let skip: usize = if request.cursor.is_empty() {
            0
        } else {
            request
                .cursor
                .parse()
                .map_err(|_| format!("cursor {:?} is no cursor this read gave", request.cursor))?
        };
        let next = skip + page;
        let next_cursor = if next < switches.len() {
            next.to_string()
        } else {
            String::new()
        };
        Ok(meridian_domain::v1::ListSourceSwitchesReply {
            switches: switches.into_iter().skip(skip).take(page).collect(),
            next_cursor,
        })
    }

    /// Publish what the `control` partition committed since it was last
    /// published, after commit (step 3b; ruling 1062's carried item): read
    /// back from the log, so a follower's quality states, flags, priorities
    /// and aliases match the writer's whichever act wrote them.
    fn publish_control(&self) {
        let mut published = self.control_published.lock().expect("control poisoned");
        loop {
            let page = match self.store.read_changes(
                meridian_changes::CONTROL,
                *published,
                meridian_changes::PAGE_MOST,
            ) {
                Ok(page) => page,
                Err(failed) => {
                    tracing::warn!(%failed, "the control partition's changes were not published");
                    return;
                }
            };
            let Some(last) = page.changes.last().map(|change| change.sequence) else {
                return;
            };
            meridian_changes::publish(&self.bus, "lake", *published, &page.changes);
            *published = last;
            if last >= page.head {
                return;
            }
        }
    }

    /// How many reads' answers are held for their next pages.
    pub fn held_pages(&self) -> usize {
        self.pages.lock().expect("pages poisoned").len()
    }

    /// What the answers held for their next pages hold, in bytes.
    pub fn held_bytes(&self) -> usize {
        self.pages.lock().expect("pages poisoned").bytes()
    }

    /// Build at most this many whole answers at once (the chart's
    /// `lake.maxConcurrentAnswers`; rulings 957, 958).
    pub fn build_at_most(&self, most: usize) {
        self.building.build_at_most(most);
    }

    /// Hold answers within so many bytes, not [`crate::pages::MOST_BYTES`].
    #[cfg(test)]
    pub(crate) fn hold_within(&self, most: usize) {
        *self.pages.lock().expect("pages poisoned") = crate::pages::Held::within(most);
    }

    /// The whole answers being built, to hold one's place from a test.
    #[cfg(test)]
    pub(crate) fn building(&self) -> &crate::pages::Building {
        &self.building
    }

    /// The most whole answers built at once since the lake started.
    pub fn most_built_at_once(&self) -> usize {
        self.building.peak()
    }

    /// How many whole answers the lake has built since it started.
    pub fn answers_built(&self) -> u64 {
        self.built.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Ruling 957 (b): what the allocator holds free, returned to the
    /// system, while no whole answer is being built. glibc keeps what a
    /// burst of whole answers freed: on dev the lake's live heap fell to 3
    /// to 12 MiB after one while it stayed resident at its peak, and the
    /// next burst took it past its limit. Run from the sweep, every
    /// [`SWEEP_EVERY`]; true where it ran.
    pub fn return_freed(&self) -> bool {
        self.building.when_idle(release_to_system).is_some()
    }

    pub fn config(&self) -> DataConfig {
        self.config.read().expect("config poisoned").clone()
    }

    fn ask<Q: Message, R: Message + Default>(
        &self,
        topic: &str,
        kind: &str,
        request: Q,
    ) -> Result<R, String> {
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| "the lake has no runtime to ask on".to_string())?;
        let (payload_type, payload) = handle
            .block_on(
                self.bus
                    .call(topic, kind, request.encode_to_vec(), None, Some(ASKING)),
            )
            .map_err(|failed| failed.to_string())?;
        R::decode(&payload[..]).map_err(|failed| format!("{payload_type} did not read: {failed}"))
    }

    /// Whether the instrument store holds a record by this ID (W3.6),
    /// remembered once it does: a record held stays held, whatever is
    /// still to be completed on it.
    fn subject_held(&self, entity: &str) -> Result<bool, String> {
        if self
            .unsettled
            .lock()
            .expect("unsettled poisoned")
            .contains_key(entity)
        {
            return Ok(true);
        }
        Ok(self.subject_record(entity)?.is_some())
    }

    /// Whether the instrument store holds a company by its `ENT-` ID
    /// (contract v28, W3.32), remembered once it does: its refusal is a
    /// company it does not hold; no answer in time records nothing.
    fn company_held(&self, entity: &str) -> Result<bool, String> {
        if self
            .held
            .lock()
            .expect("held poisoned")
            .contains_key(entity)
        {
            return Ok(true);
        }
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| "the lake has no runtime to ask on".to_string())?;
        let asked = handle.block_on(
            self.bus.call(
                RESOLVE_COMPANY,
                "meridian.v1.ResolveCompanyRequest",
                ResolveCompanyRequest {
                    company_id: entity.to_string(),
                    ..Default::default()
                }
                .encode_to_vec(),
                None,
                Some(ASKING),
            ),
        );
        match asked {
            Ok(_) => {
                self.held
                    .lock()
                    .expect("held poisoned")
                    .insert(entity.to_string(), (0, 0));
                Ok(true)
            }
            Err(meridian_bus::BusError::HandlerFailed { .. }) => Ok(false),
            Err(failed) => Err(format!(
                "the instrument store did not say whether it holds {entity}, and nothing was \
                 recorded: {failed}"
            )),
        }
    }

    /// The asset class and type of the record the instrument store holds
    /// by this ID, remembered once it does; `None` where it holds none. A
    /// record still to be completed -- provisional, or its class not in
    /// force -- is remembered only for [`UNSETTLED_FOR_NS`], so a
    /// person's completion reaches the lake without a restart (a pool's
    /// type accepted after its factors were first refused).
    fn subject_record(&self, entity: &str) -> Result<Option<(i32, i32)>, String> {
        if let Some(held) = self.held.lock().expect("held poisoned").get(entity) {
            return Ok(Some(*held));
        }
        let now = self.clock.now_ns();
        if let Some((said, at)) = self
            .unsettled
            .lock()
            .expect("unsettled poisoned")
            .get(entity)
        {
            if now - at < UNSETTLED_FOR_NS {
                return Ok(Some(*said));
            }
        }
        let reply: ResolveInstrumentReply = self
            .ask(
                RESOLVE_INSTRUMENT,
                "meridian.v1.ResolveInstrumentRequest",
                ResolveInstrumentRequest {
                    instrument_id: entity.to_string(),
                    as_of_ns: self.clock.now_ns(),
                },
            )
            .map_err(|failed| format!("the instrument store did not say whether it holds {entity}, and nothing was recorded: {failed}"))?;
        let Some(record) = reply.instrument.filter(|_| reply.found) else {
            return Ok(None);
        };
        let said = (record.asset_class, record.instrument_type);
        // A type is no type's absence to wait for: an equity's or a
        // crypto asset's record has none. A provisional record, or one
        // with no class in force, has its values still to come.
        let settled = !record.provisional && record.asset_class != AssetClass::Unspecified as i32;
        let mut unsettled = self.unsettled.lock().expect("unsettled poisoned");
        if settled {
            unsettled.remove(entity);
            self.held
                .lock()
                .expect("held poisoned")
                .insert(entity.to_string(), said);
        } else {
            unsettled.insert(entity.to_string(), (said, now));
        }
        Ok(Some(said))
    }

    /// The cash instrument a currency's ISO 4217 code names (W3.1, W10.5),
    /// resolved for a valid time and remembered.
    fn cash_instrument(&self, code: &str, as_of_ns: i64) -> Result<String, String> {
        if let Some(held) = self.cash.lock().expect("cash poisoned").instrument(code) {
            return Ok(held.to_string());
        }
        let reply: ResolveIdentifierReply = self
            .ask(
                RESOLVE_IDENTIFIER,
                "meridian.v1.ResolveIdentifierRequest",
                ResolveIdentifierRequest {
                    identifiers: vec![Identifier {
                        scheme: ISO4217.into(),
                        value: code.to_string(),
                        source: String::new(),
                        ..Default::default()
                    }],
                    as_of_ns,
                    ..Default::default()
                },
            )
            .map_err(|failed| format!("the instrument store did not resolve {code}, and nothing was recorded: {failed}"))?;
        if !reply.found || reply.instrument_id.is_empty() {
            return Err(format!(
                "{code} names no one cash instrument the deployment holds ({})",
                meridian_domain::v1::MissReason::try_from(reply.miss_reason)
                    .map(|r| r.as_str_name())
                    .unwrap_or("not said")
            ));
        }
        self.cash
            .lock()
            .expect("cash poisoned")
            .insert(code, reply.instrument_id.clone());
        Ok(reply.instrument_id)
    }

    /// The version each instance was launched at, from the catalogue
    /// (W8.2), read again every five minutes or for an instance not seen.
    fn plugin_version(&self, instance: &str) -> String {
        let now = self.clock.now_ns();
        {
            let held = self.versions.lock().expect("versions poisoned");
            let known = held.0.contains_key(instance);
            let fresh = now - held.1 < VERSIONS_FOR_NS;
            // An instance not seen is read again after half a minute.
            if fresh && (known || now - held.1 < 30 * 1_000_000_000) {
                return held.0.get(instance).cloned().unwrap_or_default();
            }
        }
        // The launches alone, page by page (contract v28's amendment,
        // ruling 696): no version's declaration is needed here.
        let read = launches_in_pages(|asked| {
            self.ask(
                PLUGIN_CATALOGUE,
                "meridian.v1.ReadPluginCatalogueRequest",
                asked,
            )
        });
        let mut held = self.versions.lock().expect("versions poisoned");
        match read {
            Ok(catalogue) => {
                held.0 = catalogue
                    .launches
                    .into_iter()
                    .filter(|l| l.state == PluginLaunchState::Launched as i32)
                    .map(|l| (l.instance_id, l.version))
                    .collect();
                held.1 = now;
            }
            Err(failed) => {
                tracing::debug!(%failed, "the catalogue could not be read for launched versions");
                held.1 = now;
            }
        }
        held.0.get(instance).cloned().unwrap_or_default()
    }

    /// A row's series key held to W10.4 (contract v28, ruling 561): one
    /// identifier, an option's `occ_osi` symbol or a future's or future
    /// option's `ticker` carrying its venue's MIC in `source`; on a quote, a trade, a
    /// price, a bar or a statistic whose subject is the underlying, never on
    /// an option's own record, which is the series; required on a listed
    /// series.
    fn series_key_refused(&self, at: &str, row: &Observation) -> Result<(), String> {
        let meta = row.meta();
        let key = &meta.series_key;
        let data_type = row.data_type();
        if key.is_empty() {
            if data_type == DataType::Series {
                return Err(format!(
                    "{at}.meta.series_key is required: a listed series names its key"
                ));
            }
            return Ok(());
        }
        if matches!(
            data_type,
            DataType::Outcome | DataType::Rate | DataType::ExecutionCost
        ) || data_type.filings()
        {
            return Err(format!(
                "{at}.meta.series_key: {} is keyed by no series",
                data_type.name()
            ));
        }
        if let Some((path, why)) = lake::series_key_problem(key) {
            return Err(format!("{at}.meta.series_key{path}: {why}"));
        }
        // A key names a series under its subject: a row about a held
        // option is keyed by its record and names no key.
        for (j, subject) in meta.subjects.iter().enumerate() {
            if let Some((_, kind)) = self.subject_record(&subject.entity_id)? {
                if kind == InstrumentType::ListedOption as i32
                    || kind == InstrumentType::FutureOption as i32
                {
                    return Err(format!(
                        "{at}.meta.series_key: the subject {:?} (meta.subjects[{j}]) is the \
                         series' own record; a row about it names no key",
                        subject.entity_id
                    ));
                }
            }
        }
        Ok(())
    }

    /// A saved scenario held to W12.8 (contract v28; rulings 566, 581 to
    /// 584): one scenario or one scenario set, named; each shock its object,
    /// a target held or every object of its kind, and a form and unit its
    /// object takes; a set's axes and their steps within bounds.
    fn scenario_refused(
        &self,
        at: &str,
        saved: &meridian_domain::v1::SavedScenario,
    ) -> Result<(), String> {
        if saved.description.chars().count() > 2_000 {
            return Err(format!("{at}.description is at most 2,000 characters"));
        }
        match (&saved.scenario, &saved.scenario_set) {
            (Some(scenario), None) => self.one_scenario(&format!("{at}.scenario"), scenario),
            (None, Some(set)) => {
                let path = format!("{at}.scenario_set");
                if !bounds::SCENARIO_SET_NAME_LENGTH.admits(set.name.chars().count()) {
                    return Err(format!("{path}.name is 1 to 200 characters"));
                }
                if !bounds::SCENARIO_SET_AXES_COUNT.admits(set.axes.len()) {
                    return Err(format!("{path}.axes names {}; 1 to 4", set.axes.len()));
                }
                for (a, axis) in set.axes.iter().enumerate() {
                    let path = format!("{path}.axes[{a}]");
                    if !bounds::SCENARIO_AXIS_NAME_LENGTH.admits(axis.name.chars().count()) {
                        return Err(format!("{path}.name is 1 to 64 characters"));
                    }
                    if !bounds::SCENARIO_AXIS_STEPS_COUNT.admits(axis.steps.len()) {
                        return Err(format!("{path}.steps names {}; 1 to 32", axis.steps.len()));
                    }
                    for (s, step) in axis.steps.iter().enumerate() {
                        self.one_scenario(&format!("{path}.steps[{s}]"), step)?;
                    }
                }
                Ok(())
            }
            _ => Err(format!(
                "{at}: a saved scenario is one scenario or one scenario set, exactly one"
            )),
        }
    }

    fn one_scenario(
        &self,
        at: &str,
        scenario: &meridian_domain::v1::Scenario,
    ) -> Result<(), String> {
        use meridian_domain::v1::{ShockForm, ShockObject, ShockUnit};
        if !bounds::SCENARIO_NAME_LENGTH.admits(scenario.name.chars().count()) {
            return Err(format!("{at}.name is 1 to 200 characters"));
        }
        if !bounds::SCENARIO_SHOCKS_COUNT.admits(scenario.shocks.len()) {
            return Err(format!(
                "{at}.shocks names {}; at most 64",
                scenario.shocks.len()
            ));
        }
        for (i, shock) in scenario.shocks.iter().enumerate() {
            let path = format!("{at}.shocks[{i}]");
            let object = ShockObject::try_from(shock.object).unwrap_or(ShockObject::Unspecified);
            let form = ShockForm::try_from(shock.form).unwrap_or(ShockForm::Unspecified);
            let unit = ShockUnit::try_from(shock.unit).unwrap_or(ShockUnit::Unspecified);
            if object == ShockObject::Unspecified {
                return Err(format!("{path}.object is unspecified"));
            }
            // Each object's forms and units (581, 584).
            let fits = match object {
                ShockObject::Spot => matches!(
                    (form, unit),
                    (ShockForm::Relative, ShockUnit::Percent)
                        | (ShockForm::Absolute, ShockUnit::Price)
                ),
                ShockObject::VolSurface => matches!(
                    (form, unit),
                    (
                        ShockForm::Parallel | ShockForm::Bucketed,
                        ShockUnit::VolPoints
                    )
                ),
                ShockObject::Rate => matches!(
                    (form, unit),
                    (
                        ShockForm::Parallel | ShockForm::Bucketed,
                        ShockUnit::BasisPoints
                    )
                ),
                ShockObject::Time => matches!(
                    (form, unit),
                    (ShockForm::Absolute, ShockUnit::Days | ShockUnit::Minutes)
                        | (ShockForm::ToSettlement, _)
                ),
                ShockObject::Unspecified => false,
            };
            if !fits {
                return Err(format!(
                    "{path}.form and unit: a {} shock takes {}",
                    object
                        .as_str_name()
                        .trim_start_matches("SHOCK_OBJECT_")
                        .to_lowercase(),
                    match object {
                        ShockObject::Spot => "relative in percent, or absolute in price",
                        ShockObject::VolSurface => "vol points, parallel or per expiry bucket",
                        ShockObject::Rate => "basis points, parallel or per tenor",
                        _ => "days or minutes, or to settlement",
                    }
                ));
            }
            if form == ShockForm::Bucketed {
                if shock.buckets.is_empty() {
                    return Err(format!(
                        "{path}.buckets: a bucketed shock names its buckets"
                    ));
                }
            } else if form != ShockForm::ToSettlement && shock.value.is_none() {
                return Err(format!("{path}.value is required"));
            }
            let target = shock.target.clone().unwrap_or_default();
            match (target.every, target.subject_id.is_empty()) {
                (true, true) => {}
                (false, false) => {
                    if !self.subject_held(&target.subject_id)? {
                        return Err(format!(
                            "{path}.target.subject_id {:?} is no record the deployment holds",
                            target.subject_id
                        ));
                    }
                }
                _ => {
                    return Err(format!(
                        "{path}.target: an object by its subject ID, or every object of its kind, \
                         exactly one"
                    ))
                }
            }
        }
        Ok(())
    }

    /// W10.6, contract v28 (track B): a signal plugin's derived values for
    /// 1 to 64 subjects, by series and a range of business dates, every
    /// readable derived dataset side by side, each value's latest version.
    pub(crate) fn list_derived_series(
        &self,
        request: meridian_domain::v1::ListDerivedSeriesRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::ListDerivedSeriesReply, String> {
        if !bounds::LIST_DERIVED_SERIES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 64",
                request.subjects.len()
            ));
        }
        let from = meridian_domain::date::optional("from_date", &request.from_date)?
            .unwrap_or(Date::of_utc_instant(0));
        let to = meridian_domain::date::optional("to_date", &request.to_date)?
            .unwrap_or(Date::of_utc_instant(self.clock.now_ns()));
        let answer = self.read(
            ReadRequest {
                data_type: DataType::Derived,
                subjects: request.subjects,
                kinds: Vec::new(),
                interval_ns: 0,
                sources: Some(SourceChoice {
                    side_by_side: true,
                    ..Default::default()
                }),
                at_ns: 0,
                business_date: String::new(),
                valid_from_ns: 1,
                valid_until_ns: 0,
                as_of_ns: 0,
                page_size: 500,
                cursor: String::new(),
                after: None,
                tenors: Vec::new(),
                published_as_of_ns: 0,
                series_keys: Vec::new(),
                all_series: false,
                dates: Some((from, to)),
                window: Default::default(),
                fields: Vec::new(),
            },
            envelope,
        )?;
        Ok(meridian_domain::v1::ListDerivedSeriesReply {
            values: answer
                .rows
                .into_iter()
                .filter_map(|row| match row {
                    Observation::Derived(value)
                        if request.series.is_empty() || request.series.contains(&value.series) =>
                    {
                        Some(*value)
                    }
                    _ => None,
                })
                .collect(),
        })
    }

    /// W12.8, contract v28: the saved scenarios of every dataset the reader
    /// may read, by row key, each at its latest version, or at the version
    /// asked of one row key, whichever version that is (each edit is the
    /// next version of its key, and a job names any).
    pub(crate) fn list_scenarios(
        &self,
        request: meridian_domain::v1::ListScenariosRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::ListScenariosReply, String> {
        if request.version != 0 && request.row_keys.len() != 1 {
            return Err("version: with one row key".into());
        }
        let reader = reader_of(envelope);
        let config = self.config();
        let mut scenarios = Vec::new();
        for dataset in config.readable(&reader, DataType::Scenario) {
            // Each row as it is read, kept only where the read asks for it
            // (stage M; the store memory audit of 2026-11-09, item 6). A
            // saved scenario whose effective state is invalid is left out,
            // as every default read leaves one out (W10.6; ruling 421).
            let mut keep = |row: Observation| {
                if crate::store::invalid(&row) {
                    return;
                }
                let Observation::Scenario(saved) = row else {
                    return;
                };
                let meta = saved.meta.clone().unwrap_or_default();
                if !request.row_keys.is_empty() && !request.row_keys.contains(&meta.row_key) {
                    return;
                }
                if request.version != 0 && meta.version != request.version {
                    return;
                }
                scenarios.push(saved);
            };
            if request.version == 0 {
                self.store
                    .read_dataset_each(&dataset, DataType::Scenario, 0, &mut |row| {
                        keep(row);
                        Ok(())
                    })
            } else {
                self.store
                    .read_dataset_versions(&dataset, DataType::Scenario)
                    .map(|rows| rows.into_iter().for_each(&mut keep))
            }
            .map_err(|failed| failed.to_string())?;
        }
        Ok(meridian_domain::v1::ListScenariosReply { scenarios })
    }

    /// A batch checked as W10.4 says, each Money's instrument resolved, its
    /// envelope's stamps decided: the rows to record by dataset, or the
    /// refusal naming the item and field.
    fn checked(
        &self,
        field: &str,
        rows: Vec<Observation>,
        envelope: &Envelope,
    ) -> Result<BTreeMap<String, Vec<Observation>>, String> {
        let instance = publisher(envelope);
        let config = self.config();
        let sent_at = envelope.meta.as_ref().map_or(0, |m| m.published_at_ns);
        let version = self.plugin_version(&instance);
        let mut by_dataset: BTreeMap<String, Vec<Observation>> = BTreeMap::new();
        for (i, mut row) in rows.into_iter().enumerate() {
            let at = format!("{field}[{i}]");
            let data_type = row.data_type();
            let meta = row.meta().clone();
            let source = meta.source.clone().unwrap_or_default();
            if source.instance_id != instance {
                return Err(meridian_bus::refusal_naming(
                    meridian_pb::v1::RefusalReason::SenderMismatch as i32,
                    &[format!("{at}.meta.source.instance_id")],
                    format!("{at}.meta.source.instance_id is not the instance recording it"),
                ));
            }
            if !(1..=128).contains(&meta.row_key.chars().count()) {
                return Err(format!("{at}.meta.row_key is 1 to 128 characters"));
            }
            if !config.declared_by(&source.dataset, &instance) {
                return Err(format!(
                    "{at}.meta.source.dataset {:?} is no dataset this instance's catalogue declares",
                    source.dataset
                ));
            }
            if !config.serves(&source.dataset, data_type) {
                return Err(format!(
                    "{at}: {} does not serve {}",
                    source.dataset,
                    data_type.name()
                ));
            }
            if !source.venue_id.is_empty() && !source.venue_id.starts_with("VEN-") {
                return Err(format!(
                    "{at}.meta.source.venue_id {:?} is not a venue master ID; a venue not held travels as reported in unconverted",
                    source.venue_id
                ));
            }
            // A saved scenario names its objects in its shocks, and no
            // subject (contract v28, W12.8).
            if data_type == DataType::Scenario {
                if !meta.subjects.is_empty() {
                    return Err(format!(
                        "{at}.meta.subjects: a saved scenario names no subject; its shocks name \
                         their objects"
                    ));
                }
            } else if !(1..=8).contains(&meta.subjects.len()) {
                return Err(format!(
                    "{at}.meta.subjects names {}; 1 to 8",
                    meta.subjects.len()
                ));
            }
            // The filings slice's subjects in their roles (contract v28,
            // W10.4): a company by its platform record, in a role its kind
            // gives a company; and what each kind must name.
            if data_type.filings() {
                self.filings_subjects_refused(&at, data_type, &meta.subjects)?;
                if meta.valid_from_ns <= 0 {
                    return Err(format!(
                        "{at}.meta.valid_from_ns is required: when it became true, never 0"
                    ));
                }
            }
            for (j, subject) in meta.subjects.iter().enumerate() {
                if !(1..=64).contains(&subject.entity_id.chars().count()) {
                    return Err(format!(
                        "{at}.meta.subjects[{j}].entity_id is 1 to 64 characters"
                    ));
                }
                if data_type.filings() {
                    continue;
                }
                if subject.entity_id.starts_with(COMPANY_PREFIX) {
                    return Err(format!(
                        "{at}.meta.subjects[{j}].entity_id {:?}: a company is no subject of {}",
                        subject.entity_id,
                        data_type.name()
                    ));
                }
                let Some((class, kind)) = self.subject_record(&subject.entity_id)? else {
                    return Err(format!(
                        "{at}.meta.subjects[{j}].entity_id {:?} is no record the deployment holds",
                        subject.entity_id
                    ));
                };
                // A factor's subject is a pool or a REMIC class (contract
                // v29, W10.4): the record the deployment holds, never one a
                // factor mints.
                if data_type == DataType::Factor
                    && kind != InstrumentType::MbsPool as i32
                    && kind != InstrumentType::CmoTranche as i32
                {
                    return Err(format!(
                        "{at}.meta.subjects[{j}].entity_id {:?} is no pool or REMIC class; a \
                         factor's subject is the pool's or the class's record",
                        subject.entity_id
                    ));
                }
                // A rate's subject is a referential record (contract v27,
                // W1.1, W10.4): an interest rate, a rate curve or an index.
                if data_type == DataType::Rate {
                    if class != AssetClass::Referential as i32 {
                        return Err(format!(
                            "{at}.meta.subjects[{j}].entity_id {:?} is no referential record; a \
                             rate's subject is an interest rate, a rate curve or an index",
                            subject.entity_id
                        ));
                    }
                    if kind == InstrumentType::RateCurve as i32 {
                        if let Observation::Rate(rate) = &row {
                            if rate.tenor.is_none() && rate.maturity_date.is_empty() {
                                return Err(format!(
                                    "{at}.tenor: a point of the rate curve {:?} names its \
                                     tenor or its maturity_date",
                                    subject.entity_id
                                ));
                            }
                        }
                    }
                }
            }
            // Contract v28 (ruling 561, W10.4): the series key on the
            // envelope, the underlying the row's subject.
            self.series_key_refused(&at, &row)?;
            meridian_domain::date::optional(
                &format!("{at}.meta.business_date"),
                &meta.business_date,
            )?;
            // A statistic is a value per trading date (contract v28, W10.4).
            if data_type == DataType::Derived && meta.business_date.is_empty() {
                return Err(format!(
                    "{at}.meta.business_date is required: a derived value's business date"
                ));
            }
            if data_type == DataType::Statistic && meta.business_date.is_empty() {
                return Err(format!(
                    "{at}.meta.business_date is required: a statistic's trading date"
                ));
            }
            // Real-time data is keyed by UTC instants, with no business date
            // (contract v19; ruling 3 of 2026-10-09); nor is an outcome a
            // daily value (contract v23, the lake plan's vL1c, item 3).
            if !data_type.dated() && !meta.business_date.is_empty() {
                return Err(format!(
                    "{at}.meta.business_date: {} names no business date; it is keyed by its \
                     valid time",
                    match data_type {
                        DataType::Trade => "a trade",
                        DataType::Quote => "a quote",
                        DataType::CorporateAction => "a corporate action, dated by its own fields,",
                        kind if kind.filings() =>
                            "a row of the filings slice, dated by its own fields,",
                        _ => "an outcome",
                    }
                ));
            }
            if meta.source_times.len() > 6 {
                return Err(format!(
                    "{at}.meta.source_times names {}; at most 6",
                    meta.source_times.len()
                ));
            }
            let mut kinds = BTreeSet::new();
            for (j, time) in meta.source_times.iter().enumerate() {
                if SourceTimeKind::try_from(time.kind).unwrap_or(SourceTimeKind::Unspecified)
                    == SourceTimeKind::Unspecified
                {
                    return Err(format!("{at}.meta.source_times[{j}].kind is unspecified"));
                }
                if !kinds.insert(time.kind) {
                    return Err(format!("{at}.meta.source_times[{j}].kind is named twice"));
                }
            }
            if meta.unconverted.len() > 16 {
                return Err(format!(
                    "{at}.meta.unconverted names {}; at most 16",
                    meta.unconverted.len()
                ));
            }
            // The edge's judgment (contract v28, W10.4): a row not valid
            // says why, each reason one the dictionary names.
            if rank(meta.quality) != QualityState::Valid as i32 {
                for (j, reason) in meta.quality_reasons.iter().enumerate() {
                    if QualityReason::try_from(*reason).unwrap_or(QualityReason::Unspecified)
                        == QualityReason::Unspecified
                    {
                        return Err(refusal_with_status(
                            RefusalStatus::InvalidArgument,
                            &[format!("{at}.meta.quality_reasons[{j}]")],
                            format!(
                                "{at}.meta.quality_reasons[{j}] is unspecified on a row whose \
                                 state is not valid"
                            ),
                        ));
                    }
                }
            }
            if let Observation::Price(price) = &row {
                if PriceKind::try_from(price.kind).unwrap_or(PriceKind::Unspecified)
                    == PriceKind::Unspecified
                {
                    return Err(format!("{at}.kind is unspecified"));
                }
                if PriceBasis::try_from(price.basis).unwrap_or(PriceBasis::Unspecified)
                    == PriceBasis::Unspecified
                {
                    return Err(format!("{at}.basis is unspecified"));
                }
                // Contract v29 (ruling 685; W10.4): a yield or a spread is
                // the price where the source states no money price.
                let priced_otherwise = match PriceBasis::try_from(price.basis) {
                    Ok(PriceBasis::Yield) => price.r#yield.is_some(),
                    Ok(PriceBasis::Spread) => price.spread_bps.is_some(),
                    _ => false,
                };
                if price.price.is_none() && meta.unconverted.is_empty() && !priced_otherwise {
                    return Err(format!(
                        "{at}.price is required, or its value as reported in unconverted"
                    ));
                }
                // Contract 28, amended 2026-10-31 (W10.4; ruling 895): the
                // source's interval around the price, plus or minus.
                if let Some(confidence) = &price.confidence {
                    let exact = meridian_domain::exact::Exact::from_wire(confidence)
                        .map_err(|out| format!("{at}.confidence {out}"))?;
                    if exact < meridian_domain::exact::Exact::ZERO {
                        return Err(format!(
                            "{at}.confidence is below zero: the source's interval around the \
                             price, plus or minus, is never negative"
                        ));
                    }
                }
            }
            // Each Money names its cash instrument (decisions/023 as amended).
            let mut instruments = BTreeSet::new();
            for (name, money) in row.moneys_mut() {
                let path = format!("{at}.{name}");
                let instrument = match asset_of(&path, money)? {
                    Asset::Code(code) => self.cash_instrument(&code, meta.valid_from_ns)?,
                    Asset::Instrument(instrument) => {
                        if !self.subject_held(&instrument)? {
                            return Err(format!(
                                "{path}.instrument_id {instrument:?} is no record the deployment holds"
                            ));
                        }
                        instrument
                    }
                    Asset::Both { code, instrument } => {
                        let named = self.cash_instrument(&code, meta.valid_from_ns)?;
                        if named != instrument {
                            return Err(format!(
                                "{path}: currency_code {code} names {named}, and instrument_id names {instrument}; both set name the same asset"
                            ));
                        }
                        instrument
                    }
                };
                money.instrument_id = instrument.clone();
                instruments.insert(instrument);
            }
            if data_type == DataType::Bar && instruments.len() > 1 {
                return Err(format!(
                    "{at}: a bar's prices are in one asset, and these are in {}",
                    instruments.len()
                ));
            }
            if data_type == DataType::Quote && instruments.len() > 1 {
                return Err(format!(
                    "{at}: a quote's two sides are in one asset, and these are in {}",
                    instruments.len()
                ));
            }
            // Contract v29 (ruling 685; W10.4): a price, a trade or a quote
            // stated by its basis, its yields and spreads as the dictionary
            // says; a spread's benchmark a record the deployment holds.
            fixed_income_refused(&at, &row)?;
            let benchmark = match &row {
                Observation::Price(price) => price.benchmark_instrument_id.as_str(),
                Observation::Trade(trade) => trade.benchmark_instrument_id.as_str(),
                Observation::Quote(quote) => quote.benchmark_instrument_id.as_str(),
                _ => "",
            };
            if !benchmark.is_empty() && !self.subject_held(benchmark)? {
                return Err(format!(
                    "{at}.benchmark_instrument_id {benchmark:?} is no record the deployment holds"
                ));
            }
            match &row {
                Observation::Trade(trade) => trade_refused(&at, trade)?,
                Observation::Quote(quote) => quote_refused(&at, quote)?,
                Observation::Outcome(outcome) => outcome_refused(&at, outcome)?,
                Observation::Rate(rate) => rate_refused(&at, rate)?,
                Observation::Statistic(statistic) => statistic_refused(&at, statistic)?,
                Observation::Series(series) => series_refused(&at, series)?,
                Observation::Derived(value) => derived_refused(&at, value)?,
                Observation::Scenario(saved) => self.scenario_refused(&at, saved)?,
                Observation::CorporateAction(action) => corporate_action_refused(&at, action)?,
                Observation::Filing(filing) => filings::filing_refused(&at, filing)?,
                Observation::ReportedFact(fact) => filings::reported_fact_refused(&at, fact)?,
                Observation::RatingAction(action) => filings::rating_action_refused(&at, action)?,
                Observation::HoldingsReport(report) => {
                    filings::holdings_report_refused(&at, report)?
                }
                Observation::Holding(holding) => filings::holding_refused(&at, holding)?,
                Observation::Factor(factor) => factor_refused(&at, factor)?,
                _ => {}
            }
            if let Observation::Bar(bar) = &row {
                if let Some(volume) = &bar.volume {
                    let exact = meridian_domain::exact::Exact::from_wire(volume)
                        .map_err(|out| format!("{at}.volume {out}"))?;
                    if exact < meridian_domain::exact::Exact::ZERO {
                        return Err(format!("{at}.volume is never negative"));
                    }
                }
            }
            // What the lake decides, never a plugin's word.
            let meta = row.meta_mut();
            let source = meta.source.get_or_insert_with(Default::default);
            source.plugin_version = version.clone();
            meta.sent_at_ns = sent_at;
            meta.version = 0;
            meta.sequence = 0;
            meta.previous_sequence = 0;
            meta.recorded_at_ns = 0;
            meta.closed_day = None;
            by_dataset
                .entry(source.dataset.clone())
                .or_default()
                .push(row);
        }
        Ok(by_dataset)
    }

    /// Record a checked batch, publish each row recorded, settle the want it
    /// answers, and answer.
    pub(crate) fn record(
        &self,
        field: &str,
        rows: Vec<Observation>,
        want_id: &str,
        envelope: &Envelope,
    ) -> Result<RecordObservationsReply, String> {
        let keys = row_keys(&rows);
        // Addressed to this member's owner value (M5 5.3): written here
        // whole, never split between the groups nor handed on.
        let addressed = meridian_bus::routing::asked::now().is_some();
        if !addressed && meridian_bus::routing::asked::delivered() {
            return as_routed::unrouted(|| self.record(field, rows, want_id, envelope));
        }
        let first = addressed.then(|| as_routed::first_rows(&rows));
        let mut pending = self.prepared(field, rows, envelope)?;
        let now = self.clock.now_ns();
        let shard = shard_of(envelope);
        let mut said = Said::default();
        if let Some(first) = first {
            let (whole, keys) = (std::mem::take(&mut pending), &keys[..]);
            let sent = as_routed::AsSent {
                field,
                keys,
                first,
                envelope,
            };
            self.record_as_routed(whole, want_id, shard.as_ref(), now, &mut said, &sent)?;
        }
        // A range a move is switching holds its rows -- its siblings'
        // commit -- until the switch ends, at most `moves.holdSeconds`;
        // they are then routed again, to the group it moved to (step 3d;
        // section 6.8, the hold) -- and never past the caller's deadline:
        // answered OVERLOADED with a retry-after while the caller still
        // waits, as the book's held write is.
        let hold = Hold::begun();
        let mut again = false;
        loop {
            let mine = if addressed {
                BTreeMap::new()
            } else if self.groups.several() {
                let routed = self.routed(pending, want_id, envelope, &mut said, again);
                match routed.map_err(|refused| as_routed::in_part(refused, &said))? {
                    Some(mine) => mine,
                    None => return Err("handed to the lake's writer group 0".into()),
                }
            } else {
                pending
            };
            let mut held = BTreeMap::new();
            for (dataset, rows) in mine {
                let kept = self.groups.several().then(|| rows.clone());
                let every_row = rows.len() == keys.len();
                let wrote = self.write_one(&dataset, rows, want_id, shard.as_ref(), now);
                let held_on = hold.lasts();
                // "Another group's" as the store says it is of a part, and
                // marks the request to be handed on whole (section 6.7). A
                // part routed again below spends the mark, and so does any
                // other answer: left standing, a refusal of another part is
                // replaced by that group's success, which counts its own
                // rows alone. It stands where this answer is the write's
                // own, every row of it is that group's, and it was not
                // handed here, whose answer is the member's that handed it.
                let handed_on = !held_on
                    && !meridian_bus::owners::handed()
                    && matches!(
                        &wrote,
                        Err(crate::store::StoreError::NotOwned { partition, .. })
                            if every_row && *partition == dataset
                    );
                if !handed_on {
                    meridian_bus::owners::answered_here();
                }
                match wrote {
                    Ok(done) => self.published(&dataset, &done, &mut said),
                    Err(
                        failed @ (crate::store::StoreError::Held(_)
                        | crate::store::StoreError::Overloaded(_)
                        | crate::store::StoreError::NotOwned { .. }),
                    ) if held_on => {
                        tracing::debug!(dataset, %failed, "a write's rows held: routed again");
                        held.insert(dataset, kept.unwrap_or_default());
                    }
                    // Past the hold, and handed to nobody: OVERLOADED with a
                    // retry-after, as every write whose rows are not all
                    // accounted for (ruled 2026-11-15), so it is sent again.
                    // INTERIM(v32): removed by contract 31's row 24; v32 item 3 deletes the hand-off.
                    Err(failed @ crate::store::StoreError::NotOwned { .. }) => {
                        return Err(meridian_bus::refusal_retrying(
                            meridian_pb::v1::RefusalReason::Overloaded as i32,
                            meridian_changes::moves::HELD_RETRY_SECONDS,
                            failed,
                        ));
                    }
                    Err(failed) => {
                        return Err(as_routed::in_part(refusal_of(failed, field, &keys), &said))
                    }
                }
            }
            if held.is_empty() {
                break;
            }
            hold.wait();
            pending = held;
            again = true;
        }
        // A write with rows answered with none of them counted: never
        // meant, and seen right after a range's move between databases (PR
        // CI 43680214054). Said here with how it was routed, so the member
        // that answered it names the path.
        //
        // And never answered a success (ruled 2026-11-15): a write whose
        // counts do not account for every row it sent is refused OVERLOADED
        // with a retry-after, and its plugin sends it again -- a row is
        // recorded once by its key. Every row is counted here: one kept,
        // one served and not kept, one a group it was handed to took. A
        // write handed here is held to it by the member that handed it,
        // which this group's part alone answers.
        let counted = said.reply.recorded + said.reply.restated + said.reply.unchanged;
        let handed = self.groups.several() && meridian_bus::owners::handed();
        if (counted as usize) < keys.len() && (!handed || again) {
            tracing::warn!(
                rows = keys.len(),
                counted,
                group = self.groups.mine(),
                handed,
                routed_again = again,
                datasets = ?said.datasets,
                "a write is refused: its answer does not account for every row it sent"
            );
            // INTERIM(v32): removed by contract 31's row 24 where a part handed to another group came back short; v32 item 3 deletes the hand-off.
            // With no hand-off (one group, or nothing handed) the short count
            // is the scale-out spec's 6.7, "an answer accounts for every row",
            // not row 24's.
            return Err(crate::write_ahead::unaccounted(counted, keys.len() as u32));
        }
        if counted == 0 && !keys.is_empty() {
            tracing::warn!(
                rows = keys.len(),
                group = self.groups.mine(),
                handed,
                routed_again = again,
                datasets = ?said.datasets,
                "a write's rows were answered with none of them counted"
            );
        }
        self.answered(said, want_id, envelope, now)
    }

    /// A write's datasets with several writer groups (step 3d; the
    /// resilience spec's section 6.7): this group's own answered here, and
    /// each other group's handed to it -- the public write unchanged,
    /// addressed to its writer group, which takes its own datasets of it --
    /// and counted in `said` once it committed. A write handed here is this
    /// group's part alone. A write answering a want is group 0's to answer,
    /// since its reads and their wants are held there: handed to it whole
    /// (`None`), and its parts handed on from there.
    fn routed(
        &self,
        by_dataset: BTreeMap<String, Vec<Observation>>,
        want_id: &str,
        envelope: &Envelope,
        said: &mut Said,
        again: bool,
    ) -> Result<Option<BTreeMap<String, Vec<Observation>>>, String> {
        self.routed_by(by_dataset, want_id, envelope, said, again, false)
    }

    /// [`Self::routed`]; `stale` once the ranges' owners were read again
    /// for this write, handed here with none of its rows this group's.
    fn routed_by(
        &self,
        by_dataset: BTreeMap<String, Vec<Observation>>,
        want_id: &str,
        envelope: &Envelope,
        said: &mut Said,
        again: bool,
        stale: bool,
    ) -> Result<Option<BTreeMap<String, Vec<Observation>>>, String> {
        let handed = meridian_bus::owners::handed();
        if !again && !handed && !want_id.is_empty() && !self.groups.holds_control() {
            meridian_bus::owners::hand_to(0);
            return Ok(None);
        }
        // Rows held by a switch and routed again are handed on wherever
        // they now belong: their range moved since this member took them.
        let coordinates = again || !handed || (!want_id.is_empty() && self.groups.holds_control());
        let mut mine: BTreeMap<String, Vec<Observation>> = BTreeMap::new();
        let mut theirs: BTreeMap<u32, Vec<(String, Vec<Observation>)>> = BTreeMap::new();
        let config = self.config();
        for (dataset, rows) in by_dataset {
            // Each row by its range's group (ruling 2 of 2026-11-14): a
            // dataset split across groups is split by them.
            let owners = owners_of_rows(self.groups, self.store.as_ref(), &dataset, &rows)
                .map_err(crate::store::StoreError::on_the_bus)?;
            let mut split: BTreeMap<u32, Vec<Observation>> = BTreeMap::new();
            for (row, group) in rows.into_iter().zip(owners) {
                split.entry(group).or_default().push(row);
            }
            for (group, rows) in split {
                if group == self.groups.mine() {
                    mine.entry(dataset.clone()).or_default().extend(rows);
                } else {
                    theirs
                        .entry(group)
                        .or_default()
                        .push((dataset.clone(), rows));
                }
            }
        }
        if !coordinates {
            // Handed here, and by this member's view none of it is this
            // group's: the member that handed it read the ranges' owners
            // after a move this one has not seen (PR CI 43680214054,
            // tolerant: two prices answered recorded 0, restated 0,
            // unchanged 0 in the half second after their range moved to
            // group 1 in another database). Never answered as though it
            // had no rows: the owners are read again and the write routed
            // by them -- this group's taken here; another's, as the record
            // names it now, handed on to it.
            if handed && mine.is_empty() && !theirs.is_empty() {
                if stale {
                    let named: BTreeSet<u32> = theirs.keys().copied().collect();
                    return match (named.len(), named.first()) {
                        (1, Some(group)) => {
                            meridian_bus::owners::hand_to_named(*group);
                            Err(format!("handed to the lake's writer group {group}"))
                        }
                        _ => Err(meridian_bus::refusal_with_status(
                            RefusalStatus::Unavailable,
                            &[],
                            "none of this write's rows are this writer group's: their ranges' \
                             route has changed; ask again"
                                .to_string(),
                        )),
                    };
                }
                if let Err(failed) = self.read_owners_again() {
                    tracing::debug!(%failed, "the ranges' owners were not read again");
                }
                let again: BTreeMap<String, Vec<Observation>> = theirs
                    .into_values()
                    .flatten()
                    .fold(BTreeMap::new(), |mut all, (dataset, rows)| {
                        all.entry(dataset).or_default().extend(rows);
                        all
                    });
                return self.routed_by(again, want_id, envelope, said, false, true);
            }
            return Ok(Some(mine));
        }
        // A part a group did not take whole -- its view of the ranges
        // differs from this member's: a range moved between -- is routed
        // again by the owners read again, within the hold, never refused
        // inside it (CI 43636763392; section 6.8, the hold), which ends
        // before the caller's deadline.
        let until = std::time::Instant::now() + meridian_changes::moves::hold_now();
        let mut queue: Vec<(u32, Parts)> = theirs.into_iter().collect();
        while let Some((group, parts)) = queue.pop() {
            let topic = envelope
                .meta
                .as_ref()
                .map(|meta| meta.topic.clone())
                .unwrap_or_default();
            let (_, answer) = self.bus.hand_to_owner(group, &topic, envelope.clone())?;
            let reply = RecordObservationsReply::decode(answer.as_slice()).map_err(|failed| {
                format!("writer group {group}'s answer did not read: {failed}")
            })?;
            // Every row handed was taken: a group whose view of the ranges
            // differs from this member's may have left some (step 3d).
            let handed_rows: usize = parts.iter().map(|(_, rows)| rows.len()).sum();
            // INTERIM(v32): the answer of a group handed rows is a count of its own rows of the whole write, by its own view of the ranges, compared with the count handed and never row by row, so where its view differs from this member's the two can match and the write is answered a success with a row recorded nowhere: two ranges moved in opposite directions, or one moved, the group handed it naming another whose own rows of the write are counted instead; ended by v32 item 3, which deletes the hand-off
            let taken = (reply.recorded + reply.restated + reply.unchanged) as usize;
            if taken < handed_rows
                && std::time::Instant::now() < meridian_changes::moves::held_until(until)
            {
                said.taken_short |= taken > 0;
                if let Err(failed) = self.read_owners_again() {
                    tracing::debug!(%failed, "the ranges' owners were not read again");
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
                let mut again: BTreeMap<u32, Parts> = BTreeMap::new();
                for (dataset, rows) in parts {
                    let owners = owners_of_rows(self.groups, self.store.as_ref(), &dataset, &rows)
                        .map_err(crate::store::StoreError::on_the_bus)?;
                    let mut split: BTreeMap<u32, Vec<Observation>> = BTreeMap::new();
                    for (row, owner) in rows.into_iter().zip(owners) {
                        split.entry(owner).or_default().push(row);
                    }
                    for (owner, rows) in split {
                        if owner == self.groups.mine() {
                            mine.entry(dataset.clone()).or_default().extend(rows);
                        } else {
                            again
                                .entry(owner)
                                .or_default()
                                .push((dataset.clone(), rows));
                        }
                    }
                }
                queue.extend(again);
                continue;
            }
            // Past the hold: OVERLOADED with a retry-after, as every
            // write whose rows are not all accounted for (ruled
            // 2026-11-15), so its plugin sends it again.
            // INTERIM(v32): removed by contract 31's row 24; v32 item 3 deletes the hand-off.
            if taken < handed_rows {
                return Err(meridian_bus::refusal_retrying(
                    meridian_pb::v1::RefusalReason::Overloaded as i32,
                    meridian_changes::moves::HELD_RETRY_SECONDS,
                    format!(
                        "writer group {group} took {taken} of the {handed_rows} rows handed to \
                         it: their ranges' route has changed; ask again"
                    ),
                ));
            }
            let named: BTreeSet<&str> = reply
                .watermark
                .iter()
                .flat_map(|watermark| watermark.partitions.iter())
                .map(|at| at.partition.as_str())
                .collect();
            for (dataset, rows) in parts {
                if !named.contains(dataset.as_str()) {
                    return Err(meridian_bus::refusal_with_status(
                        RefusalStatus::Unavailable,
                        &[],
                        format!(
                            "writer group {group} did not take dataset {dataset}'s rows: its \
                             route has changed; ask again"
                        ),
                    ));
                }
                said.subjects
                    .extend(rows.iter().flat_map(|row| row.subjects()));
                // What another group served of a dataset kept nowhere, to
                // the reads here waiting on the want it answers (W10.7).
                if !config.licence(&dataset).kept {
                    self.hand_to_waiting(want_id, Heard::Served(rows));
                }
                // Named alone, it is whole, and left there by its owner.
                let ranges: Vec<_> = (reply.watermark.iter())
                    .flat_map(|watermark| watermark.partitions.iter())
                    .filter(|at| crate::range::is_of(&at.partition, &dataset))
                    .collect();
                let at = match ranges[..] {
                    [at] if at.partition == dataset && at.sequence > 0 => Some(at.sequence),
                    _ => None,
                };
                said.wrote(dataset, at);
            }
            said.reply.recorded += reply.recorded;
            said.reply.restated += reply.restated;
            said.reply.unchanged += reply.unchanged;
        }
        Ok(Some(mine))
    }

    /// A batch's bound and every row checked, as [`Lake::checked`] checks
    /// them, by dataset, each row on a closed day flagged: what is written.
    fn prepared(
        &self,
        field: &str,
        rows: Vec<Observation>,
        envelope: &Envelope,
    ) -> Result<BTreeMap<String, Vec<Observation>>, String> {
        let bound = match field {
            "prices" => bounds::RECORD_PRICES_REQUEST_PRICES_COUNT,
            "trades" => bounds::RECORD_TRADES_REQUEST_TRADES_COUNT,
            "quotes" => bounds::RECORD_QUOTES_REQUEST_QUOTES_COUNT,
            "outcomes" => bounds::RECORD_OUTCOMES_REQUEST_OUTCOMES_COUNT,
            "rates" => bounds::RECORD_RATES_REQUEST_RATES_COUNT,
            "statistics" => bounds::RECORD_STATISTICS_REQUEST_STATISTICS_COUNT,
            "series" => bounds::RECORD_SERIES_REQUEST_SERIES_COUNT,
            "values" => bounds::RECORD_DERIVED_SERIES_REQUEST_VALUES_COUNT,
            "scenarios" => bounds::RECORD_SCENARIOS_REQUEST_SCENARIOS_COUNT,
            // Two requests name their rows `actions` (contract v28).
            "actions"
                if rows
                    .first()
                    .is_some_and(|row| row.data_type() == DataType::RatingAction) =>
            {
                bounds::RECORD_RATING_ACTIONS_REQUEST_ACTIONS_COUNT
            }
            "actions" => bounds::RECORD_CORPORATE_ACTIONS_REQUEST_ACTIONS_COUNT,
            "filings" => bounds::RECORD_FILINGS_REQUEST_FILINGS_COUNT,
            "facts" => bounds::RECORD_REPORTED_FACTS_REQUEST_FACTS_COUNT,
            "reports" => bounds::RECORD_HOLDINGS_REPORTS_REQUEST_REPORTS_COUNT,
            "holdings" => bounds::RECORD_HOLDINGS_REQUEST_HOLDINGS_COUNT,
            "factors" => bounds::RECORD_FACTORS_REQUEST_FACTORS_COUNT,
            _ => bounds::RECORD_BARS_REQUEST_BARS_COUNT,
        };
        if !bound.admits(rows.len()) {
            return Err(format!(
                "{field} holds {} rows; a batch is {} to {}",
                rows.len(),
                bound.least,
                bound.most
            ));
        }
        let mut by_dataset = self.checked(field, rows, envelope)?;
        for (dataset, rows) in by_dataset.iter_mut() {
            self.flag_closed_days(dataset, rows);
        }
        Ok(by_dataset)
    }

    /// One dataset's rows of a batch written: kept, with its change log's
    /// page published; or, where its licence keeps none of it, served to
    /// the reads waiting on the want it answers (W10.7; ruling 734).
    fn write_one(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        want_id: &str,
        shard: Option<&crate::store::ShardStamp>,
        now: i64,
    ) -> Result<crate::store::Recorded, crate::store::StoreError> {
        let config = self.config();
        if config.licence(dataset).kept {
            return self.recorded_together(dataset, rows, shard, now);
        }
        let readers: Vec<String> = self
            .wants
            .lock()
            .expect("wants poisoned")
            .open
            .get(want_id)
            .map(|w| w.asked_by.iter().cloned().collect())
            .unwrap_or_else(|| config.entitled(dataset));
        let served = self
            .store
            .serve_unkept(dataset, rows, &readers, shard, now)?;
        // The reads waiting on the want hear what was served (W10.7; ruling
        // 734): the lake keeps none of it.
        self.publish_changes(dataset, &served, Some(&readers), now);
        self.hand_to_waiting(want_id, Heard::Served(served.rows.clone()));
        Ok(served)
    }

    /// One dataset's rows of a batch kept through its lane (step 3d, group
    /// commit; the resilience spec's section 6.5): at once where no
    /// transaction of the dataset is in flight, else with the batches that
    /// arrived meanwhile, in one transaction of at most 512 KiB. Its change
    /// log's page is published by the batch, every part's in order, before
    /// any part is answered.
    fn recorded_together(
        &self,
        dataset: &str,
        rows: Vec<Observation>,
        shard: Option<&crate::store::ShardStamp>,
        now: i64,
    ) -> Result<crate::store::Recorded, crate::store::StoreError> {
        let bytes: usize = rows.iter().map(Observation::encoded_len).sum();
        self.lanes.lane(dataset).commit(
            (rows, now, shard.cloned()),
            bytes,
            |batch| {
                // Recorded at the latest time of the batch's parts.
                let now = batch.iter().map(|(_, at, _)| *at).max().unwrap_or(now);
                let (parts, shards): (Vec<_>, Vec<_>) = batch
                    .into_iter()
                    .map(|(rows, _, shard)| (rows, shard))
                    .unzip();
                self.store
                    .record_parts(dataset, parts, &shards, now)
                    .into_iter()
                    .map(|done| {
                        let done = done?;
                        self.publish_changes(dataset, &done, None, now);
                        Ok(done)
                    })
                    .collect()
            },
            || {
                Err(crate::store::StoreError::Unavailable(format!(
                    "the batch of {dataset} this write waited in stopped before it committed"
                )))
            },
        )
    }

    /// One dataset's part of a batch, once it committed: each row recorded
    /// published, and its age at the lake's hop measured; counted in `said`.
    fn published(&self, dataset: &str, done: &crate::store::Recorded, said: &mut Said) {
        said.reply.recorded += done.recorded;
        said.reply.restated += done.restated;
        said.reply.unchanged += done.unchanged;
        // Each real-time row's age at the `lake` hop, on commit (W4.16; the
        // latency spec's "The hops"; ruling 606): sent to the monitor with
        // the component's next report.
        let committed = self.clock.now_ns();
        let superseded = superseded_in_batch(&done.rows);
        for (at, row) in done.rows.iter().enumerate() {
            said.subjects.extend(row.subjects());
            if !superseded.contains(&at) {
                self.publish(dataset, row);
            }
            if row.data_type().real_time() {
                meridian_domain::latency::recorder().record(
                    dataset,
                    meridian_domain::v1::AgeHop::Lake,
                    committed - meridian_domain::latency::source_ns(row.meta()),
                );
            }
        }
        let trades = done
            .rows
            .iter()
            .filter(|row| row.data_type() == DataType::Trade)
            .count() as u64;
        if trades > 0 {
            self.trades_recorded
                .fetch_add(trades, std::sync::atomic::Ordering::Relaxed);
        }
        said.wrote(dataset.to_string(), done.left_at(dataset));
    }

    /// The place a batch's answer names of each dataset it wrote: where its
    /// commit left it, with no database asked again, or, of one split into
    /// ranges, every range's head as each database has it now -- a catch-up
    /// reads each range after its own sequence, so one not named is heard
    /// again from its split.
    fn places(&self, written: &BTreeMap<String, Option<u64>>) -> Result<Watermark, String> {
        let mut heads: BTreeMap<String, u64> = BTreeMap::new();
        let split = written.iter().filter(|(_, left_at)| left_at.is_none());
        let split: Vec<String> = split.map(|(dataset, _)| dataset.clone()).collect();
        if !split.is_empty() {
            // INTERIM(v32): the answer to a write of a dataset split into ranges reads the heads of every database a range of it is in, so while one of them does not answer a write recorded is refused, UNAVAILABLE and saying so, and again each time it is sent, recorded once, but the rows of a dataset served and not kept, in one batch with it, are served again; ended by v32.2 (A2), whose answer names only the ranges written, each at its commit's own sequence and token, and closed ancestors at their close (M4 3.1 step 7)
            heads = self.store.heads_of(&split).map_err(|failed| {
                // Said here, not in the answer: the bus reads a cancelled
                // query's words as a write refused for load.
                tracing::warn!(%failed, "a recorded write's place was not read");
                meridian_bus::refusal_with_status(
                    RefusalStatus::Unavailable,
                    &[],
                    "this write is committed, but the place of every range of its dataset could \
                     not be read: send it again, and a row recorded is counted, never recorded \
                     twice",
                )
            })?;
        }
        let mut partitions = Vec::new();
        for (dataset, left_at) in written {
            let of = match left_at {
                Some(at) => watermark(&[(dataset.clone(), *at)].into(), &[dataset.clone()].into()),
                None => watermark(&heads, &[dataset.clone()].into()),
            };
            partitions.extend(of.partitions);
        }
        Ok(Watermark { partitions })
    }

    /// A batch answered once every part is published: its watermark, the
    /// want it answers settled, and the reply.
    fn answered(
        &self,
        said: Said,
        want_id: &str,
        envelope: &Envelope,
        now: i64,
    ) -> Result<RecordObservationsReply, String> {
        let Said {
            mut reply,
            datasets,
            subjects,
            ..
        } = said;
        reply.watermark = Some(self.places(&datasets)?);
        // What the `lake_record_to_delivery_ms` band reads: from the batch
        // sent to its rows published.
        let sent_at = envelope.meta.as_ref().map_or(0, |m| m.published_at_ns);
        if sent_at > 0 && reply.recorded + reply.restated > 0 {
            tracing::info!(
                lake_record_to_delivery_ms = (self.clock.now_ns() - sent_at).max(0) / 1_000_000,
                recorded = reply.recorded,
                restated = reply.restated,
                "a batch recorded and published"
            );
        }
        if !want_id.is_empty() {
            self.settle(
                want_id,
                &subjects,
                WantChangeKind::Answered,
                0,
                &publisher(envelope),
                now,
            );
        }
        Ok(reply)
    }

    /// Now, on the lake's clock: what its write-ahead writer counts a
    /// write's caller's wait against (step 3d; spec 6.8).
    pub fn now_ns(&self) -> i64 {
        self.clock.now_ns()
    }

    /// The lake's position in its write-ahead stream `stream` (the `ha`
    /// profile): where its writer goes on from.
    pub fn write_ahead_position(
        &self,
        stream: &str,
    ) -> Result<Option<crate::store::WriteAheadPosition>, crate::store::StoreError> {
        self.store.write_ahead_position(stream)
    }

    /// The places a lake before item 191 kept of its write-ahead stream by
    /// its name alone, `from`, carried to its key with its identity, `to`,
    /// where they were taken in this stream ([`Store::write_ahead_carried`];
    /// the review of item 191's finding 1).
    pub fn write_ahead_carried(
        &self,
        from: &str,
        to: &str,
        made_ns: i64,
    ) -> Result<bool, crate::store::StoreError> {
        self.store.write_ahead_carried(from, to, made_ns)
    }

    /// The ranges' writer groups read again into this member's view (step
    /// 3d; spec 6.1): a write-ahead writer whose position a move took back.
    pub fn read_owners_again(&self) -> Result<(), crate::store::StoreError> {
        self.store.read_owners_again()
    }

    /// Writer group `group`'s position in the write-ahead stream kept as
    /// `key` (step 3d): what an answer spanning groups waits on.
    pub fn group_position(
        &self,
        key: &str,
        group: u32,
    ) -> Result<Option<crate::store::WriteAheadPosition>, crate::store::StoreError> {
        self.store.group_position(key, group)
    }

    /// The least place a range's open may still take its writer group back
    /// to in the stream kept as `stream` ([`Store::least_point`]).
    pub fn least_point(&self, stream: &str) -> crate::store::Result<crate::store::LeastPoint> {
        self.store.least_point(stream)
    }

    /// Whether a range of `dataset` is between two databases, let go by a
    /// move's switch and not yet opened (step 3d; sections 6.4 and 6.8).
    pub fn range_between(&self, dataset: &str) -> Result<bool, crate::store::StoreError> {
        self.store.range_between(dataset)
    }

    /// What writer group `group`'s rows of the stream's write `sequence`
    /// did, as it kept them under `key` (step 3d; spec 6.7).
    pub fn write_ahead_part(
        &self,
        key: &str,
        group: u32,
        sequence: u64,
    ) -> Result<Option<crate::store::Counts>, crate::store::StoreError> {
        self.store.write_ahead_part(key, group, sequence)
    }

    /// The refusal writer group `group` kept with its part of the stream's
    /// write `sequence` (step 3d; spec 6.7; ruled 2026-11-15).
    pub fn write_ahead_refused(
        &self,
        key: &str,
        group: u32,
        sequence: u64,
    ) -> Result<Option<String>, crate::store::StoreError> {
        self.store.write_ahead_refused(key, group, sequence)
    }

    /// An answer made again once every group's part of its write has
    /// committed (step 3d; spec 6.7): counting each part -- this group's
    /// `own` as it kept it, in place of what the take that made the answer
    /// did alone, and the `others`' -- and its watermark read again, each
    /// partition of its datasets at its head now, the other groups' among
    /// them; `dataset` named where only another group committed rows of it.
    pub fn answer_again(
        &self,
        payload: &[u8],
        own: Option<crate::store::Counts>,
        others: crate::store::Counts,
        dataset: &str,
    ) -> Result<Vec<u8>, String> {
        let mut reply = RecordObservationsReply::decode(payload)
            .map_err(|failed| format!("an answer did not read: {failed}"))?;
        if let Some(own) = own {
            reply.recorded = own.recorded;
            reply.restated = own.restated;
            reply.unchanged = own.unchanged;
        }
        reply.recorded += others.recorded;
        reply.restated += others.restated;
        reply.unchanged += others.unchanged;
        // Written by several groups, so in ranges: each read again.
        let mut datasets: BTreeMap<String, Option<u64>> = reply
            .watermark
            .iter()
            .flat_map(|watermark| watermark.partitions.iter())
            .map(|at| (crate::range::dataset_of(&at.partition).to_string(), None))
            .collect();
        if !dataset.is_empty() && reply.recorded + reply.restated + reply.unchanged > 0 {
            datasets.insert(dataset.to_string(), None);
        }
        reply.watermark = Some(self.places(&datasets)?);
        Ok(reply.encode_to_vec())
    }

    /// What the lake found its write-ahead stream `stream` dropped, and each
    /// dataset's latest valid time recorded from it (W10.14).
    pub fn write_ahead_found(
        &self,
        stream: &str,
    ) -> Result<(Vec<crate::store::Dropped>, BTreeMap<String, i64>), crate::store::StoreError> {
        self.store.write_ahead_found(stream)
    }

    /// Writes taken from the write-ahead stream, in its order, recorded as
    /// one with the stream's position (the `ha` profile; the resilience
    /// spec's section 4): each write checked as [`Lake::record`] checks it,
    /// the rows the lake keeps of every write recorded in one transaction
    /// with `batch`'s position, the runs it found the stream dropped, each
    /// dataset's latest valid time and each gap found; and only then each
    /// write's rows published, its want settled and its answer made -- what
    /// [`Lake::record`] would have answered it, or its refusal. Rows of a
    /// dataset served, not kept, are served once the batch commits.
    ///
    /// A write that follows a run the stream dropped (`after_gap`) is the
    /// first of its dataset after a gap (W10.14): the gap is recorded from
    /// the dataset's latest valid time before it to the write's earliest,
    /// over the write's subjects, and asked again where the dataset declares
    /// `backfill` or marked unrecovered where it does not.
    ///
    /// Refused whole, nothing answered, where the store refuses the batch:
    /// [`crate::store::StoreError::PositionMoved`] where the position it
    /// holds is not `batch.after`, so the writer goes back to it.
    pub fn record_written(
        &self,
        writes: Vec<crate::write_ahead::Written>,
        mut batch: crate::store::WriteAheadBatch,
        valid_before: &BTreeMap<String, i64>,
    ) -> Result<crate::write_ahead::Recorded, crate::store::StoreError> {
        struct Kept {
            want_id: String,
            shard: Option<crate::store::ShardStamp>,
            envelope: Envelope,
            /// Each dataset the lake keeps, its part of the batch and how
            /// many rows are in it.
            kept: Vec<(String, usize, usize)>,
            unkept: Vec<(String, Vec<Observation>)>,
            field: &'static str,
            keys: Vec<(i16, String)>,
            /// What it sent, and whether its answer waits on other groups'
            /// parts and is held to it there.
            sent: crate::write_ahead::Sent,
            spans: bool,
        }
        let now = self.clock.now_ns();
        let config = self.config();
        // Each run the stream skipped that this batch found: a gap recorded
        // with it, its datasets not yet known (approved 2026-11-11), so the
        // admin hears of it at once, whether or not a dataset writes again.
        let unattributed: Vec<meridian_domain::v1::DatasetGap> = batch
            .dropped
            .iter()
            .map(|run| unattributed_gap(run, now))
            .collect();
        batch.gaps.extend(unattributed);
        let mut valid: BTreeMap<String, i64> = BTreeMap::new();
        let mut written: Vec<Result<Kept, String>> = Vec::with_capacity(writes.len());
        for write in writes {
            // Its plugin shard's stamp (step 3d, checkpoint 5, item 32),
            // checked with each of its parts in the batch's transaction, by
            // its place in the stream too: one the stream held before the
            // take reached this group is admitted (review c5a H2).
            let shard =
                shard_of(&write.envelope).map(|stamp| self.in_stream(stamp, write.sequence));
            let prepared =
                rows_of(&write.topic, &write.envelope).and_then(|(field, rows, want)| {
                    let keys = row_keys(&rows);
                    Ok((
                        self.prepared(field, rows, &write.envelope)?,
                        want,
                        field,
                        keys,
                    ))
                });
            let (by_dataset, want_id, field, keys) = match prepared {
                Ok(prepared) => prepared,
                Err(refused) => {
                    if write.after_gap.is_some() {
                        tracing::warn!(
                            refused,
                            "a write after a gap in the write-ahead stream was refused: its \
                             dataset's gap is found by its next write"
                        );
                    }
                    written.push(Err(refused));
                    continue;
                }
            };
            let mut kept = Kept {
                want_id,
                shard: shard.clone(),
                envelope: write.envelope,
                kept: Vec::new(),
                unkept: Vec::new(),
                field,
                keys,
                sent: crate::write_ahead::Sent::default(),
                spans: write.counted.is_some(),
            };
            for (dataset, rows) in by_dataset {
                // Every row of a dataset the lake keeps, whichever group's.
                if config.licence(&dataset).kept {
                    kept.sent.kept += rows.len() as u32;
                }
                if let Some(dropped) = write.after_gap.as_ref() {
                    batch.gaps.push(
                        self.gap_found(
                            &dataset,
                            &rows,
                            valid_before
                                .get(&dataset)
                                .copied()
                                .unwrap_or(dropped.after_at_ns),
                            dropped.until_at_ns,
                            &dropped.gap_id,
                            now,
                        ),
                    );
                }
                // A dataset whose ranges span groups (step 3d; spec 6.1,
                // ruling 2 of 2026-11-14): every group's consumer sees the
                // whole write and commits its own ranges' rows alone; the
                // rest are their owners' consumers' to commit. Unread, whose
                // they are is not known: the batch is refused whole and
                // taken again, its place not moved. By one rule, kept or
                // not: a member hears a licence change on its own, and two
                // going by different ones would each leave a row to the
                // other.
                // INTERIM(v32): a key the lake holds no version of, in two writes of the stream under a record and the one that replaced it, is routed by what is committed as each write is taken, so where the second is routed before the first is committed two writer groups can each leave one of the two writes to the other: its row is recorded nowhere with the stream's place past it in both; where every group's place has passed the write when its answer is decided, it is found short, refused, to be sent again, and warned of in the log with its sequence and dataset, and where one's has not by then, or the write asked for no answer, nothing counts its rows and nothing is logged; ended by v32.2 (A2), which takes the stream off the write path, but for two writes taken at the same instant by two groups, which stay open after it
                let rows = if self.groups.several() {
                    let owners = owners_of_rows(self.groups, self.store.as_ref(), &dataset, &rows)?;
                    let mine: Vec<Observation> = rows
                        .into_iter()
                        .zip(owners)
                        .filter(|(_, group)| *group == self.groups.mine())
                        .map(|(row, _)| row)
                        .collect();
                    if mine.is_empty() {
                        continue;
                    }
                    mine
                } else {
                    rows
                };
                if config.licence(&dataset).kept {
                    let latest = rows.iter().map(|row| row.meta().valid_from_ns).max();
                    if let Some(latest) = latest {
                        let at = valid.entry(dataset.clone()).or_insert(latest);
                        *at = (*at).max(latest);
                    }
                    if let Some(sequence) = write.counted {
                        match batch.counted.last_mut() {
                            Some(counted) if counted.sequence == sequence => {
                                counted.parts.push(batch.parts.len())
                            }
                            _ => batch.counted.push(crate::store::Counted {
                                sequence,
                                parts: vec![batch.parts.len()],
                                field: field.to_string(),
                                keys: kept.keys.clone(),
                                ..Default::default()
                            }),
                        }
                    }
                    kept.kept
                        .push((dataset.clone(), batch.parts.len(), rows.len()));
                    batch.shards.resize(batch.parts.len(), None);
                    batch.shards.push(shard.clone());
                    batch.parts.push((dataset, rows));
                } else {
                    kept.sent.served += rows.len() as u32;
                    kept.unkept.push((dataset, rows));
                }
            }
            written.push(Ok(kept));
        }
        batch.valid = valid.into_iter().collect();
        let gaps = batch.gaps.clone();
        let valid = batch.valid.clone();
        let mut done: Vec<Option<Result<crate::store::Recorded, crate::store::StoreError>>> = self
            .store
            .record_write_ahead(batch, now)?
            .into_iter()
            .map(Some)
            .collect();
        let sent: Vec<crate::write_ahead::Sent> = written
            .iter()
            .map(|write| write.as_ref().map(|write| write.sent).unwrap_or_default())
            .collect();
        let answers = written
            .into_iter()
            .map(|write| {
                let write = write?;
                let mut said = Said::default();
                // In the datasets' order, as a batch asked of the lake is
                // written: what it keeps, then what it serves.
                // A part the store refused alone (the lake's rule 5) is the
                // write's answer; its other parts committed with the batch.
                let mut refused = None;
                for (dataset, part, rows) in &write.kept {
                    match done[*part].take().unwrap_or_else(|| Ok(Default::default())) {
                        Ok(recorded) => {
                            self.publish_changes(dataset, &recorded, None, now);
                            self.published(dataset, &recorded, &mut said);
                        }
                        Err(failed) => {
                            passed_over(dataset, *rows, &failed);
                            refused.get_or_insert(refusal_of(failed, write.field, &write.keys));
                        }
                    }
                }
                // Every row of a kept dataset accounted for (ruled
                // 2026-11-15); a write whose ranges span groups is held to
                // it once every group's part is in, where it is answered.
                let counted = said.reply.recorded + said.reply.restated + said.reply.unchanged;
                if refused.is_none() && !write.spans && counted < write.sent.kept {
                    tracing::warn!(
                        counted,
                        sent = write.sent.kept,
                        group = self.groups.mine(),
                        datasets = ?said.datasets,
                        "a write of the stream is refused: its answer does not account for every row it sent"
                    );
                    // INTERIM(v32): marked with contract 31's row 24 (review-p31b-2 F1); v32.2 takes the stream off the write path, and this answer with it.
                    // A short count with no hand-off is the scale-out spec's
                    // 6.7, "an answer accounts for every row", not row 24's.
                    refused = Some(crate::write_ahead::unaccounted(counted, write.sent.kept));
                }
                // INTERIM(v32): a row of the stream served and not kept is served once the stream's place has moved past its write, so where its serve is then refused (its range moved or held since its owners were read, its database not answering, or the aliases or anchors that place it unread), or is never tried behind another part of its write refused or a count of its rows come short, each with a warning in the log, or this member stops between the two, with none, no reader is served it; ended by v32.2, which takes the stream off the write path
                for (dataset, rows) in write.unkept {
                    let count = rows.len();
                    // Behind a refusal none is tried, and each is said.
                    if let Some(refused) = &refused {
                        passed_over(&dataset, count, refused);
                        continue;
                    }
                    match self.write_one(&dataset, rows, &write.want_id, write.shard.as_ref(), now)
                    {
                        Ok(served) => self.published(&dataset, &served, &mut said),
                        Err(failed) => {
                            passed_over(&dataset, count, &failed);
                            refused = Some(refusal_of(failed, write.field, &write.keys));
                        }
                    }
                }
                if let Some(refused) = refused {
                    return Err(refused);
                }
                let reply = self.answered(said, &write.want_id, &write.envelope, now)?;
                Ok((
                    "meridian.v1.RecordObservationsReply".to_string(),
                    reply.encode_to_vec(),
                ))
            })
            .collect();
        // Each gap found, recorded with the batch: asked again of its data
        // plugin, or said unrecovered (W10.14).
        for gap in gaps {
            self.gap_recorded(gap);
        }
        Ok(crate::write_ahead::Recorded {
            answers,
            valid,
            sent,
        })
    }

    /// A write-ahead stream lost under its writer, marked
    /// ([`crate::write_ahead::Writer::lost`]; the consensus of 2026-11-28,
    /// run 46090125342): what it held between `after_at_ns` and
    /// `until_at_ns` that the lake had not recorded is lost, which rows and
    /// whether any not known. A gap for each dataset of `valid_before` --
    /// those the store keeps as written through the stream under `stream`,
    /// the writer's key -- from the earlier of the window's start and the
    /// dataset's latest valid time recorded, to the window's end, over
    /// every subject (none named); or, where none is kept, the one gap
    /// that names no dataset. Committed as one under the writer's place
    /// `position`, which does not move; a writer with no place commits none
    /// (the review's finding 7), each gap then its own record.
    ///
    /// Every one is unrecovered, a dataset's that declares `backfill` too:
    /// a want asks for 1 to 500 subjects, and nobody can say whose rows the
    /// stream held, so nothing can be asked again within the contract
    /// (stopped for a proposal, 2026-11-28).
    ///
    /// INTERIM(v32): v32 takes the stream off the write path.
    pub fn record_lost(
        &self,
        stream: &str,
        position: Option<crate::store::WriteAheadPosition>,
        after_at_ns: i64,
        until_at_ns: i64,
        valid_before: &BTreeMap<String, i64>,
    ) -> Result<Vec<meridian_domain::v1::DatasetGap>, crate::store::StoreError> {
        use meridian_domain::v1::{GapCause, GapState};
        let now = self.clock.now_ns();
        let gap = |dataset: &str, valid_from_ns: i64| meridian_domain::v1::DatasetGap {
            gap_id: gap_id(now),
            dataset: dataset.to_string(),
            subjects: Vec::new(),
            valid_from_ns: valid_from_ns.min(until_at_ns),
            valid_until_ns: until_at_ns,
            cause: GapCause::WriteAheadBound as i32,
            state: GapState::Unrecovered as i32,
            recorded_at_ns: now,
            found_in_gap_id: String::new(),
        };
        let gaps: Vec<meridian_domain::v1::DatasetGap> = if valid_before.is_empty() {
            vec![gap("", after_at_ns)]
        } else {
            valid_before
                .iter()
                .map(|(dataset, valid_ns)| gap(dataset, after_at_ns.min(*valid_ns)))
                .collect()
        };
        match position {
            Some(at) => {
                self.store.record_write_ahead(
                    crate::store::WriteAheadBatch {
                        stream: stream.to_string(),
                        after: Some(at),
                        through: at,
                        gaps: gaps.clone(),
                        ..Default::default()
                    },
                    now,
                )?;
            }
            None => {
                for gap in &gaps {
                    self.store.record_gap(gap)?;
                }
            }
        }
        for gap in gaps.clone() {
            self.gap_recorded(gap);
        }
        Ok(gaps)
    }

    /// A new gap's ID, at the lake's time.
    pub fn new_gap_id(&self) -> String {
        gap_id(self.clock.now_ns())
    }

    /// A gap found in `dataset` before the write whose rows are `rows`
    /// (W10.14): from `valid_from_ns`, the dataset's latest valid time the
    /// lake recorded before it, to the write's earliest, over the write's
    /// subjects; refetching where the dataset declares `backfill`,
    /// unrecovered where it declares anything else or nothing (the cautious
    /// reading). `found_in` names the unattributed gap recorded when the
    /// stream skipped the run it follows (approved 2026-11-11).
    #[allow(clippy::too_many_arguments)]
    fn gap_found(
        &self,
        dataset: &str,
        rows: &[Observation],
        valid_from_ns: i64,
        until_at_ns: i64,
        found_in: &str,
        now: i64,
    ) -> meridian_domain::v1::DatasetGap {
        use meridian_domain::v1::{GapCause, GapState};
        let mut subjects: Vec<String> = rows
            .iter()
            .flat_map(|row| row.subjects())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        subjects.truncate(500);
        let valid_until_ns = rows
            .iter()
            .map(|row| row.meta().valid_from_ns)
            .filter(|at| *at > 0)
            .min()
            .unwrap_or(until_at_ns);
        let backfill = self.config().declaration(dataset).is_some_and(|declared| {
            declared.gap_recovery == meridian_pb::v1::GapRecovery::Backfill as i32
        });
        meridian_domain::v1::DatasetGap {
            gap_id: gap_id(now),
            dataset: dataset.to_string(),
            subjects,
            valid_from_ns: valid_from_ns.min(valid_until_ns),
            valid_until_ns,
            cause: GapCause::WriteAheadBound as i32,
            state: if backfill {
                GapState::Refetching
            } else {
                GapState::Unrecovered
            } as i32,
            recorded_at_ns: now,
            found_in_gap_id: found_in.to_string(),
        }
    }

    /// A gap recorded (W10.14): asked again of its data plugin through the
    /// want, naming the gap, once for each data type its dataset declares;
    /// or, unrecovered, said, where its rows are never invented.
    fn gap_recorded(&self, gap: meridian_domain::v1::DatasetGap) {
        use meridian_domain::v1::GapState;
        if gap.dataset.is_empty() {
            tracing::warn!(
                gap_id = gap.gap_id,
                valid_from_ns = gap.valid_from_ns,
                valid_until_ns = gap.valid_until_ns,
                "a gap in the write-ahead stream: rows it dropped before the lake committed \
                 them, their datasets not yet known; recorded and unrecovered, each dataset's \
                 own gap named as it writes next"
            );
            return;
        }
        if gap.state != GapState::Refetching as i32 {
            tracing::warn!(
                gap_id = gap.gap_id,
                dataset = gap.dataset,
                valid_from_ns = gap.valid_from_ns,
                valid_until_ns = gap.valid_until_ns,
                "a gap in a dataset: rows the write-ahead stream dropped, which its dataset \
                 cannot be asked for again; recorded and unrecovered"
            );
            return;
        }
        let now = self.clock.now_ns();
        let data_types: Vec<String> = self
            .config()
            .declaration(&gap.dataset)
            .map(|declared| declared.data_types.clone())
            .unwrap_or_default();
        let mut wants = BTreeSet::new();
        for data_type in data_types {
            let want_id = uuid::Uuid::new_v4().to_string();
            let event = ObservationsWantedEvent {
                want_id: want_id.clone(),
                dataset: gap.dataset.clone(),
                data_type,
                subjects: gap
                    .subjects
                    .iter()
                    .map(|subject| SubjectRef {
                        entity_id: subject.clone(),
                        ..Default::default()
                    })
                    .collect(),
                valid_from_ns: gap.valid_from_ns,
                valid_until_ns: gap.valid_until_ns,
                gap_id: gap.gap_id.clone(),
                ..Default::default()
            };
            self.wants.lock().expect("wants poisoned").open.insert(
                want_id.clone(),
                OpenWant {
                    event: event.clone(),
                    asked_by: ["lake".to_string()].into(),
                    asked_at_ns: now,
                    published_at_ns: now,
                    cadence_ns: 0,
                    settled: BTreeSet::new(),
                    renewed_at_ns: 0,
                },
            );
            if let Err(failed) = self.bus.publish(
                OBSERVATIONS_WANTED,
                "meridian.v1.ObservationsWantedEvent",
                event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(%failed, "a gap's want was not published");
            }
            let change = WantChange {
                want_id: want_id.clone(),
                dataset: event.dataset.clone(),
                kind: WantChangeKind::Asked,
                subjects: gap.subjects.clone(),
                reason: 0,
                by: vec!["lake".into()],
                at_ns: now,
                want: Some(event),
            };
            if let Err(failed) = self.store.record_want(&change) {
                tracing::warn!(%failed, "a gap's want was not recorded");
            }
            wants.insert(want_id);
        }
        if wants.is_empty() {
            // Nothing its dataset declares to ask for: unrecovered.
            self.gap_moved(gap, GapState::Unrecovered, now);
            return;
        }
        tracing::info!(
            gap_id = gap.gap_id,
            dataset = gap.dataset,
            wants = wants.len(),
            "a gap in a dataset asked again of its data plugin"
        );
        self.refetching.lock().expect("refetching poisoned").insert(
            gap.gap_id.clone(),
            Refetching {
                gap,
                wants,
                asked_at_ns: now,
            },
        );
    }

    /// A gap's next state, its own record (W10.14; decisions/031).
    fn gap_moved(
        &self,
        mut gap: meridian_domain::v1::DatasetGap,
        state: meridian_domain::v1::GapState,
        now: i64,
    ) {
        gap.state = state as i32;
        gap.recorded_at_ns = now;
        match self.store.record_gap(&gap) {
            Ok(()) => tracing::info!(
                gap_id = gap.gap_id,
                dataset = gap.dataset,
                state = state.as_str_name(),
                "a dataset's gap moved"
            ),
            Err(failed) => {
                tracing::warn!(%failed, gap_id = gap.gap_id, "a gap's state was not recorded")
            }
        }
    }

    /// A want of a gap settled (W10.14): its gap recovered once every want
    /// asked for it is answered whole; unrecovered at a decline.
    fn gap_want_settled(&self, gap_id: &str, want_id: &str, declined: bool, closed: bool) {
        use meridian_domain::v1::GapState;
        let now = self.clock.now_ns();
        let moved = {
            let mut refetching = self.refetching.lock().expect("refetching poisoned");
            let Some(held) = refetching.get_mut(gap_id) else {
                return;
            };
            if declined {
                refetching
                    .remove(gap_id)
                    .map(|held| (held, GapState::Unrecovered))
            } else if closed {
                held.wants.remove(want_id);
                if held.wants.is_empty() {
                    refetching
                        .remove(gap_id)
                        .map(|held| (held, GapState::Recovered))
                } else {
                    None
                }
            } else {
                None
            }
        };
        if let Some((held, state)) = moved {
            if state == GapState::Unrecovered {
                self.forget_wants(&held.wants);
            }
            self.gap_moved(held.gap, state, now);
        }
    }

    /// Gaps asked again past [`GAP_REFETCH_NS`] with no answer: unrecovered,
    /// their wants withdrawn (W10.14).
    fn sweep_gaps(&self, now: i64) {
        use meridian_domain::v1::GapState;
        let lapsed: Vec<Refetching> = {
            let mut refetching = self.refetching.lock().expect("refetching poisoned");
            let ids: Vec<String> = refetching
                .iter()
                .filter(|(_, held)| now - held.asked_at_ns > GAP_REFETCH_NS)
                .map(|(id, _)| id.clone())
                .collect();
            ids.iter().filter_map(|id| refetching.remove(id)).collect()
        };
        for held in lapsed {
            self.forget_wants(&held.wants);
            self.gap_moved(held.gap, GapState::Unrecovered, now);
        }
    }

    /// A gap's wants no longer asked: closed, and withdrawn from their data
    /// plugin.
    fn forget_wants(&self, ids: &BTreeSet<String>) {
        let closed: Vec<OpenWant> = {
            let mut wants = self.wants.lock().expect("wants poisoned");
            ids.iter().filter_map(|id| wants.open.remove(id)).collect()
        };
        for open in closed {
            let event = WantWithdrawnEvent {
                want_id: open.event.want_id.clone(),
                dataset: open.event.dataset.clone(),
            };
            if let Err(failed) = self.bus.publish(
                WANT_WITHDRAWN,
                "meridian.v1.WantWithdrawnEvent",
                event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(%failed, "a gap's want's withdrawal was not published");
            }
        }
    }

    /// The gaps still refetching when a writer starts (W10.14): their wants
    /// were the last writer's, held in its memory, so each is asked again.
    pub fn resume_gaps(&self) -> Result<usize, crate::store::StoreError> {
        use meridian_domain::v1::GapState;
        let open: Vec<meridian_domain::v1::DatasetGap> = latest_gaps(self.store.dataset_gaps()?)
            .into_iter()
            .filter(|gap| gap.state == GapState::Refetching as i32)
            .collect();
        let count = open.len();
        for gap in open {
            self.gap_recorded(gap);
        }
        Ok(count)
    }

    /// W10.14 (contract v30): a deployment admin reads the gaps, each in its
    /// latest state, newest first, by dataset and state, a page at a time.
    pub(crate) fn list_dataset_gaps(
        &self,
        request: meridian_domain::v1::ListDatasetGapsRequest,
    ) -> Result<meridian_domain::v1::ListDatasetGapsReply, String> {
        let mut gaps: Vec<meridian_domain::v1::DatasetGap> = latest_gaps(
            self.store
                .dataset_gaps()
                .map_err(|failed| failed.to_string())?,
        )
        .into_iter()
        .filter(|gap| request.dataset.is_empty() || gap.dataset == request.dataset)
        .filter(|gap| request.state == 0 || gap.state == request.state)
        .collect();
        gaps.sort_by(|a, b| (b.recorded_at_ns, &b.gap_id).cmp(&(a.recorded_at_ns, &a.gap_id)));
        let page = match request.page_size {
            0 => GAPS_PAGE,
            asked => (asked as usize).min(GAPS_MOST),
        };
        let skip: usize = if request.cursor.is_empty() {
            0
        } else {
            request
                .cursor
                .parse()
                .map_err(|_| format!("cursor {:?} is no cursor this read gave", request.cursor))?
        };
        let next = skip + page;
        let next_cursor = if next < gaps.len() {
            next.to_string()
        } else {
            String::new()
        };
        Ok(meridian_domain::v1::ListDatasetGapsReply {
            gaps: gaps.into_iter().skip(skip).take(page).collect(),
            next_cursor,
        })
    }

    /// W10.11 (contract v27; ruling 481): execution costs, the analytics
    /// component's alone, recorded whole or refused naming the row and
    /// field, in the dataset `analytics:execution_cost`, which no catalogue
    /// declares. Each row is keyed by execution and benchmark: the same
    /// value again a repeat, a different one the next version. Never
    /// published: a reader reads them within its account scope.
    pub(crate) fn record_execution_costs(
        &self,
        request: RecordExecutionCostsRequest,
        envelope: &Envelope,
    ) -> Result<RecordObservationsReply, String> {
        let invalid = |field: &str, words: String| {
            meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &[field.to_string()],
                words,
            )
        };
        if publisher(envelope) != analytics_instance() {
            return Err(meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::PermissionDenied,
                &[],
                "execution costs are the analytics component's alone to record",
            ));
        }
        if request.costs.is_empty() || request.costs.len() > 500 {
            return Err(invalid(
                "costs",
                format!(
                    "costs holds {} rows; a batch is 1 to 500",
                    request.costs.len()
                ),
            ));
        }
        let mut rows = Vec::with_capacity(request.costs.len());
        for (n, mut cost) in request.costs.into_iter().enumerate() {
            let at = format!("costs[{n}]");
            if cost.execution_id.is_empty() {
                return Err(invalid(
                    &format!("{at}.execution_id"),
                    "names its execution".into(),
                ));
            }
            if cost.account_id.is_empty() {
                return Err(invalid(
                    &format!("{at}.account_id"),
                    "names its account".into(),
                ));
            }
            let benchmark = TcaBenchmark::try_from(cost.benchmark)
                .ok()
                .filter(|b| *b != TcaBenchmark::Unspecified)
                .ok_or_else(|| invalid(&format!("{at}.benchmark"), "names its benchmark".into()))?;
            let meta = cost.meta.get_or_insert_with(Default::default);
            if meta.subjects.is_empty() {
                return Err(invalid(
                    &format!("{at}.meta.subjects"),
                    "names the execution's instrument".into(),
                ));
            }
            if meta.row_key.is_empty() {
                // `EXE-…:arrival`, as fixtures/lake/list-execution-costs.yaml.
                meta.row_key = format!(
                    "{}:{}",
                    cost.execution_id,
                    benchmark
                        .as_str_name()
                        .trim_start_matches("TCA_BENCHMARK_")
                        .to_ascii_lowercase()
                );
            }
            let source = meta.source.get_or_insert_with(Default::default);
            source.dataset = lake::EXECUTION_COST_DATASET.to_string();
            source.instance_id = lake::ANALYTICS_INSTANCE.to_string();
            meta.version = 0;
            meta.sequence = 0;
            meta.previous_sequence = 0;
            meta.recorded_at_ns = 0;
            meta.closed_day = None;
            rows.push(Observation::ExecutionCost(Box::new(cost)));
        }
        let done = as_routed::unrouted(|| {
            self.store
                .record(lake::EXECUTION_COST_DATASET, rows, self.clock.now_ns())
                .map_err(crate::store::StoreError::on_the_bus)
        })?;
        let dataset = lake::EXECUTION_COST_DATASET;
        let written = [(dataset.to_string(), done.left_at(dataset))].into();
        Ok(RecordObservationsReply {
            recorded: done.recorded,
            restated: done.restated,
            unchanged: done.unchanged,
            watermark: Some(self.places(&written)?),
            already_recorded: false,
        })
    }

    /// W10.11 (contract v27; ruling 481): one account's execution costs, by
    /// execution, by order or by trade date, as of a recorded time; the
    /// lake's first account-scoped read. The sidecar checks the account
    /// against the reader's read scope, and the lake again against the
    /// scope the envelope carries: outside it, PERMISSION_DENIED naming
    /// `account_id`.
    pub(crate) fn list_execution_costs(
        &self,
        request: ListExecutionCostsRequest,
        envelope: &Envelope,
    ) -> Result<ListExecutionCostsReply, String> {
        let invalid = |field: &str, words: &str| {
            meridian_bus::refusal_with_status(
                meridian_bus::RefusalStatus::InvalidArgument,
                &[field.to_string()],
                words,
            )
        };
        if request.account_id.is_empty() {
            return Err(invalid("account_id", "a read names one account"));
        }
        if let Some(meta) = envelope.meta.as_ref() {
            if meta.account_scope_applies && !meta.account_scope.contains(&request.account_id) {
                return Err(meridian_bus::refusal_with_status(
                    meridian_bus::RefusalStatus::PermissionDenied,
                    &["account_id".to_string()],
                    format!(
                        "account {} is outside this reader's scope",
                        request.account_id
                    ),
                ));
            }
        }
        if !bounds::LIST_EXECUTION_COSTS_REQUEST_EXECUTION_IDS_COUNT
            .admits(request.execution_ids.len())
        {
            return Err(invalid("execution_ids", "at most 500 executions"));
        }
        if !request.trade_date.is_empty() && Date::parse(&request.trade_date).is_err() {
            return Err(invalid("trade_date", "a date is YYYY-MM-DD"));
        }
        let page = match request.page_size {
            0 => 100,
            n => n.min(500),
        } as usize;
        let skip: usize = if request.cursor.is_empty() {
            0
        } else {
            request
                .cursor
                .parse()
                .map_err(|_| invalid("cursor", "not a cursor this lake wrote"))?
        };
        // Each row as it is read, kept only where it answers the account and
        // what the read narrows to (stage M; the store memory audit of
        // 2026-11-09, item 6): never every account's costs held.
        let mut costs: Vec<ExecutionCost> = Vec::new();
        self.store
            .read_dataset_each(
                lake::EXECUTION_COST_DATASET,
                DataType::ExecutionCost,
                request.as_of_ns,
                &mut |row| {
                    // Left out where invalid, as a default read leaves it (W10.6).
                    if crate::store::invalid(&row) {
                        return Ok(());
                    }
                    let Observation::ExecutionCost(cost) = row else {
                        return Ok(());
                    };
                    let kept = cost.account_id == request.account_id
                        && (request.execution_ids.is_empty()
                            || request.execution_ids.contains(&cost.execution_id))
                        && (request.order_id.is_empty() || cost.order_id == request.order_id)
                        && (request.trade_date.is_empty()
                            || cost
                                .meta
                                .as_ref()
                                .is_some_and(|meta| meta.business_date == request.trade_date))
                        && (request.benchmarks.is_empty()
                            || request.benchmarks.contains(&cost.benchmark));
                    if kept {
                        costs.push(*cost);
                    }
                    Ok(())
                },
            )
            .map_err(|failed| failed.to_string())?;
        costs.sort_by(|a, b| (&a.execution_id, a.benchmark).cmp(&(&b.execution_id, b.benchmark)));
        let next = skip + page;
        let next_cursor = if next < costs.len() {
            next.to_string()
        } else {
            String::new()
        };
        let mut reply = ListExecutionCostsReply {
            costs: costs.into_iter().skip(skip).take(page).collect(),
            next_cursor,
        };
        meridian_domain::money::fill_known(&mut reply);
        Ok(reply)
    }

    /// Contract v23 (W10.4; the lake plan's vL1c, items 8 to 11): each row
    /// with a business date -- a daily price or bar -- dated on a closed day
    /// of its dataset's calendar (DatasetDeclaration.calendar_id), or
    /// outside its coverage, carries the flag, decided here and recorded as
    /// reported, never refused. A calendar not held, or a read not answered,
    /// leaves the rows unflagged: the instrument store reports a calendar it
    /// does not hold on the read itself (W3.18), and CalendarApplied
    /// re-checks the rows once it lands.
    fn flag_closed_days(&self, dataset: &str, rows: &mut [Observation]) {
        let config = self.config();
        let Some(calendar_id) = config
            .declaration(dataset)
            .map(|declaration| declaration.calendar_id.clone())
            .filter(|id| !id.is_empty())
        else {
            return;
        };
        let dates: Vec<Date> = rows
            .iter()
            .filter(|row| row.data_type().dated())
            .filter_map(|row| Date::parse(&row.meta().business_date).ok())
            .collect();
        let (Some(first), Some(last)) = (dates.iter().min(), dates.iter().max()) else {
            return;
        };
        let reply = match self.read_calendar(&calendar_id, *first, *last) {
            Ok(reply) => reply,
            Err(failed) => {
                tracing::warn!(dataset, calendar_id, %failed, "the dataset's calendar was not read; recorded unflagged");
                return;
            }
        };
        if !reply.found {
            tracing::info!(
                dataset,
                calendar_id,
                "the dataset's calendar is not held; recorded unflagged and reported missing"
            );
            return;
        }
        for row in rows.iter_mut() {
            if !row.data_type().dated() {
                continue;
            }
            let Ok(date) = Date::parse(&row.meta().business_date) else {
                continue;
            };
            row.meta_mut().closed_day = lake::closed_day(&reply, date);
        }
    }

    fn read_calendar(
        &self,
        calendar_id: &str,
        from: Date,
        to: Date,
    ) -> Result<meridian_domain::v1::ReadCalendarReply, String> {
        self.ask(
            READ_CALENDAR,
            "meridian.v1.ReadCalendarRequest",
            meridian_domain::v1::ReadCalendarRequest {
                calendar_id: calendar_id.to_string(),
                from_date: from.to_string(),
                to_date: to.to_string(),
                as_of_ns: 0,
            },
        )
    }

    /// Contract v23 (W10.4; the lake plan's vL1c, item 10): a calendar's new
    /// version re-checks the kept rows of every dataset following it, and a
    /// row whose day the version changes -- closed, open, outside coverage,
    /// or a holiday renamed -- has the re-check journalled beside it as an
    /// amendment, never a new version: the source restated nothing.
    pub fn recheck(&self, event: &meridian_domain::v1::CalendarAppliedEvent) {
        if event.calendar_id.is_empty() {
            return;
        }
        let config = self.config();
        let now = self.clock.now_ns();
        for (dataset, held) in &config.datasets {
            let follows = held
                .declaration
                .as_ref()
                .is_some_and(|declaration| declaration.calendar_id == event.calendar_id);
            if !follows {
                continue;
            }
            if let Err(failed) = self.recheck_dataset(dataset, event, now) {
                tracing::warn!(dataset, calendar_id = event.calendar_id, %failed, "the closed-day flag was not re-checked");
            }
        }
    }

    fn recheck_dataset(
        &self,
        dataset: &str,
        event: &meridian_domain::v1::CalendarAppliedEvent,
        now: i64,
    ) -> Result<usize, String> {
        let Some((first, last)) = self
            .store
            .dated_range(dataset)
            .map_err(|failed| failed.to_string())?
        else {
            return Ok(0);
        };
        let (first, last) = (
            Date::parse(&first).map_err(|failed| failed.to_string())?,
            Date::parse(&last).map_err(|failed| failed.to_string())?,
        );
        let reply = self.read_calendar(&event.calendar_id, first, last)?;
        if !reply.found {
            return Ok(0);
        }
        let mut dates = Vec::new();
        let mut day = Some(first);
        while let Some(date) = day.filter(|date| *date <= last) {
            dates.push(date.to_string());
            day = date.next();
        }
        let status = |flag: Option<&meridian_domain::v1::DateCheck>| {
            flag.map(|check| (check.reason, check.holiday_name.clone()))
        };
        // A chunk of the dataset's dated rows at a time, its re-checks
        // journalled before the next is read, so what is held is a chunk,
        // never the dataset (found 2026-11-09: a chain's dataset following
        // its venue's calendar kept about 565,000 dated rows, every version
        // read and decoded at once on each new version). A chunk journalled
        // stands if a later one fails; the next version re-checks every row
        // again, and amends only what still differs.
        let mut amended = 0;
        let mut after = 0;
        let checked = loop {
            let rows = match self
                .store
                .dated_on(dataset, &dates, after, crate::store::READ_CHUNK)
            {
                Ok(rows) => rows,
                Err(failed) => break Err(failed.to_string()),
            };
            let Some(last) = rows.last() else {
                break Ok(());
            };
            after = last.meta().sequence;
            let whole = rows.len() < crate::store::READ_CHUNK;
            let amendments: Vec<crate::store::ClosedDayAmendment> = rows
                .iter()
                .filter(|row| row.data_type().dated())
                .filter_map(|row| {
                    let date = Date::parse(&row.meta().business_date).ok()?;
                    let now_flag = lake::closed_day(&reply, date);
                    (status(now_flag.as_ref()) != status(row.meta().closed_day.as_ref())).then(
                        || crate::store::ClosedDayAmendment {
                            dataset: dataset.to_string(),
                            sequence: row.meta().sequence,
                            row_key: row.meta().row_key.clone(),
                            closed_day: now_flag,
                            why: format!(
                                "calendar {} version {} applied",
                                event.calendar_id, reply.version
                            ),
                            at_ns: now,
                        },
                    )
                })
                .collect();
            drop(rows);
            if !amendments.is_empty() {
                if let Err(failed) = self.store.amend_closed_day(&amendments) {
                    break Err(failed.to_string());
                }
                amended += amendments.len();
            }
            if whole {
                break Ok(());
            }
        };
        if amended > 0 {
            self.publish_control();
            tracing::info!(
                dataset,
                calendar_id = event.calendar_id,
                version = reply.version,
                amended,
                "the closed-day flag re-checked on a calendar's new version"
            );
        }
        checked.map(|()| amended)
    }

    fn publish(&self, dataset: &str, row: &Observation) {
        let (payload_type, payload) = match row {
            // Never published: read within each reader's scope (W10.11).
            Observation::ExecutionCost(_) | Observation::Derived(_) | Observation::Scenario(_) => {
                return
            }
            // Contract v28, amended 2026-10-30 (W10.5; rulings 847 and 886):
            // so a copy of a chain follows its listing. Its record's ID is
            // a read's to fill.
            Observation::Series(series) => (
                "meridian.v1.SeriesRecordedEvent",
                SeriesRecordedEvent {
                    series: Some(series.clone()),
                }
                .encode_to_vec(),
            ),
            // Read, not heard (contract v28, W10.5).
            Observation::ReportedFact(_)
            | Observation::RatingAction(_)
            | Observation::HoldingsReport(_)
            | Observation::Holding(_) => return,
            // Every version, never conflated (contract v28, W10.5): a filing
            // is an event, not a value in force.
            Observation::Filing(filing) => (
                "meridian.v1.FilingsRecordedEvent",
                meridian_domain::v1::FilingsRecordedEvent {
                    filing: Some(filing.clone()),
                }
                .encode_to_vec(),
            ),
            // Every version, never conflated (contract v29, W10.5): each
            // month's factor is a fact servicing proposes a paydown from.
            Observation::Factor(factor) => (
                "meridian.v1.FactorsRecordedEvent",
                meridian_domain::v1::FactorsRecordedEvent {
                    factor: Some(*factor.clone()),
                }
                .encode_to_vec(),
            ),
            // Every version, never conflated (contract v28, W10.5): an
            // announcement is an event, not a value in force.
            Observation::CorporateAction(action) => (
                "meridian.v1.CorporateActionsRecordedEvent",
                CorporateActionsRecordedEvent {
                    action: Some(*action.clone()),
                }
                .encode_to_vec(),
            ),
            Observation::Statistic(statistic) => (
                "meridian.v1.StatisticsRecordedEvent",
                StatisticsRecordedEvent {
                    statistic: Some(statistic.clone()),
                }
                .encode_to_vec(),
            ),
            Observation::Price(price) => (
                "meridian.v1.PricesRecordedEvent",
                PricesRecordedEvent {
                    price: Some(*price.clone()),
                }
                .encode_to_vec(),
            ),
            Observation::Bar(bar) => (
                "meridian.v1.BarsRecordedEvent",
                BarsRecordedEvent {
                    bar: Some(*bar.clone()),
                }
                .encode_to_vec(),
            ),
            Observation::Trade(trade) => (
                "meridian.v1.TradesRecordedEvent",
                TradesRecordedEvent {
                    trade: Some(*trade.clone()),
                }
                .encode_to_vec(),
            ),
            Observation::Quote(quote) => (
                "meridian.v1.QuotesRecordedEvent",
                QuotesRecordedEvent {
                    quote: Some(*quote.clone()),
                }
                .encode_to_vec(),
            ),
            // Every version, never conflated (contract v23, the lake plan's
            // vL1c, item 4): the receive keys no outcome.
            Observation::Outcome(outcome) => (
                "meridian.v1.OutcomesRecordedEvent",
                OutcomesRecordedEvent {
                    outcome: Some(*outcome.clone()),
                }
                .encode_to_vec(),
            ),
            // Conflated by the receive per subject, dataset, kind, tenor,
            // maturity and convention (contract v27, W10.5).
            Observation::Rate(rate) => (
                "meridian.v1.RatesRecordedEvent",
                RatesRecordedEvent {
                    rate: Some(*rate.clone()),
                }
                .encode_to_vec(),
            ),
        };
        let topic = recorded_topic(dataset, row.data_type());
        if let Err(failed) = self.bus.publish(&topic, payload_type, payload, None, None) {
            // Recorded is recorded: a reader catches up by subject.
            tracing::warn!(topic, %failed, "a row was recorded and not published");
        }
    }

    /// A batch's changes on its partition's tail (step 3a), after commit and
    /// at most once: each row kept as its own change, or the rows served and
    /// not kept, to `served_to`, as one.
    fn publish_changes(
        &self,
        dataset: &str,
        done: &crate::store::Recorded,
        served_to: Option<&[String]>,
        now_ns: i64,
    ) {
        if done.rows.is_empty() {
            return;
        }
        let origin = meridian_changes::origin();
        // A page a range (step 3d; section 6.1): each follows its own
        // partition's head before the batch.
        let mut at = 0;
        while at < done.rows.len() {
            let partition = done.partition_of(dataset, at);
            let run = done.rows[at..]
                .iter()
                .enumerate()
                .take_while(|(i, _)| done.partition_of(dataset, at + i) == partition)
                .count();
            let rows = &done.rows[at..at + run];
            at += run;
            // The epoch the range's rows say in the store, carried out of
            // their commit (M2 7.1 I1): never the seat's, read after it,
            // which a range moved into this group is held above. A follower
            // holds a change only where its sequence, epoch and body are the
            // store's. A batch that says none is not told: its followers
            // read it from the store.
            let Some(epoch) = done.epoch_of(partition) else {
                tracing::error!(
                    partition,
                    "a batch was recorded and its epoch not said: its changes are not told, and \
                     are read from the store"
                );
                continue;
            };
            let first = rows[0].meta().sequence;
            let after = first.saturating_sub(1);
            let changes: Vec<meridian_changes::Change> = match served_to {
                None => rows
                    .iter()
                    .map(|row| crate::store::row_change(partition, row, epoch, origin))
                    .collect(),
                Some(readers) => {
                    let last = rows.last().map_or(first, |row| row.meta().sequence);
                    let served =
                        crate::memory::served_of(partition, rows, first, last, readers, now_ns);
                    vec![crate::store::served_change(&served, epoch, origin)]
                }
            };
            meridian_changes::publish(&self.bus, "lake", after, &changes);
        }
    }

    /// A want's subjects answered or declined, recorded; a want every
    /// subject of which is settled, and not standing, closed.
    fn settle(
        &self,
        want_id: &str,
        subjects: &[String],
        kind: WantChangeKind,
        reason: i32,
        by: &str,
        now: i64,
    ) {
        let mut wants = self.wants.lock().expect("wants poisoned");
        // INTERIM(v32): a want is open in the memory of writer group 0's member alone, so where the write answering it is handed whole to another group, as its range moved while it was held, that group settles nothing and the want stays open with its rows recorded: one asked once is asked again by the next read a minute on, a read waiting on it is not told, and a gap's want is withdrawn and its gap marked unrecovered after ten minutes; ended by v32 item 3, which deletes the hand-off
        let Some(open) = wants.open.get_mut(want_id) else {
            return;
        };
        let mine: Vec<String> = subjects
            .iter()
            .filter(|s| open.event.subjects.iter().any(|w| &w.entity_id == *s))
            .cloned()
            .collect();
        open.settled.extend(mine.iter().cloned());
        let kind_was = kind.clone();
        let change = WantChange {
            want_id: want_id.to_string(),
            dataset: open.event.dataset.clone(),
            kind,
            subjects: mine,
            reason,
            by: vec![by.to_string()],
            at_ns: now,
            want: None,
        };
        let done = !open.event.standing && open.settled.len() >= open.event.subjects.len();
        let gap_id = open.event.gap_id.clone();
        if done {
            wants.open.remove(want_id);
            wants.by_key.retain(|_, id| id != want_id);
        }
        drop(wants);
        if let Err(failed) = self.store.record_want(&change) {
            tracing::warn!(%failed, "a want's change was not recorded");
        }
        // A gap's want (W10.14): its gap recovered once its wants are
        // answered whole, unrecovered at a decline.
        if !gap_id.is_empty() {
            let declined = matches!(kind_was, WantChangeKind::Declined);
            self.gap_want_settled(&gap_id, want_id, declined, done);
        }
    }

    /// Ask the instances serving what a read could not answer, coalescing
    /// identical asks and asking again only after a minute. From contract
    /// v27 a provisional (`LCL-`) subject is wanted as any other (ruling 484,
    /// W10.6, W10.7): the data plugin answers it by the identifiers the
    /// record carries, or declines it; only valuing a local line is
    /// refused, by the analytics component.
    ///
    /// An ask of a dataset served, not kept, answers a [`Waiting`] where the
    /// read may still hear its want served: the want published by this
    /// read, or by another within [`SERVED_WAIT_SECONDS`] (ruling 734).
    fn want(&self, asks: Vec<read::Ask>, reader: &Reader) -> Vec<Waiting> {
        // A want is the writer's act, asked and kept by it (decisions/031):
        // a reader answers what the record holds and asks for nothing.
        if self.reads_only {
            return Vec::new();
        }
        let mut waitings = Vec::new();
        let now = self.clock.now_ns();
        let config = self.config();
        let by = match reader {
            Reader::Plugin(instance) => instance.clone(),
            Reader::Core => "dashboard".to_string(),
        };
        for ask in asks {
            let (date, from, until) = match &ask.when {
                When::BusinessDate(date) => (date.to_string(), 0, 0),
                When::Range { from_ns, until_ns } => (String::new(), *from_ns, *until_ns),
                When::Latest { .. } | When::After(_) => (String::new(), 0, 0),
            };
            let mut kinds = ask.kinds.clone();
            kinds.sort();
            let key = want_key(&ask);
            let (window_from, window_to) = ask.window.sides();
            let mut wants = self.wants.lock().expect("wants poisoned");
            let existing = wants.by_key.get(&key).cloned();
            let mut recent = false;
            let (want_id, publish) =
                match existing.and_then(|id| wants.open.get_mut(&id).map(|w| (id, w))) {
                    Some((id, open)) => {
                        open.asked_by.insert(by.clone());
                        open.asked_at_ns = now;
                        // A reader asking outside the window held widens it to
                        // the union, asked again at once (ruling 821).
                        let held = want_window(&open.event);
                        let widened = !held.covers(&ask.window);
                        if widened {
                            let (from, to) = held.union(&ask.window).sides();
                            open.event.expiration_from = from;
                            open.event.expiration_to = to;
                        }
                        let again = widened
                            || (!open.event.standing && now - open.published_at_ns >= ASK_AGAIN_NS);
                        if again {
                            open.published_at_ns = now;
                        }
                        recent = now - open.published_at_ns < SERVED_WAIT_SECONDS.as_nanos() as i64;
                        (id, again)
                    }
                    None => {
                        let id = uuid::Uuid::new_v4().to_string();
                        let cadence = config
                            .declaration(&ask.dataset)
                            .map_or(0, |d| i64::from(d.cadence));
                        let event = ObservationsWantedEvent {
                            want_id: id.clone(),
                            dataset: ask.dataset.clone(),
                            data_type: ask.data_type.name().to_string(),
                            subjects: ask
                                .subjects
                                .iter()
                                .map(|s| SubjectRef {
                                    entity_id: s.clone(),
                                    ..Default::default()
                                })
                                .collect(),
                            kinds: kinds.clone(),
                            interval_ns: ask.interval_ns,
                            business_date: date.clone(),
                            valid_from_ns: from,
                            valid_until_ns: until,
                            standing: ask.standing,
                            // Contract v28, amended 2026-10-28 (ruling 821): a
                            // chain want's series and window.
                            expiration_from: window_from.clone(),
                            expiration_to: window_to.clone(),
                            series_keys: ask.series_keys.clone(),
                            all_series: ask.all_series,
                            // Contract v30's gap_id (W10.14): a gap's want,
                            // asked by core's stage E (step 3c); none here.
                            gap_id: String::new(),
                        };
                        wants.open.insert(
                            id.clone(),
                            OpenWant {
                                event,
                                asked_by: [by.clone()].into(),
                                asked_at_ns: now,
                                published_at_ns: now,
                                cadence_ns: cadence * 1_000_000_000,
                                settled: BTreeSet::new(),
                                renewed_at_ns: 0,
                            },
                        );
                        wants.by_key.insert(key, id.clone());
                        (id, true)
                    }
                };
            let event = wants.open.get(&want_id).map(|w| w.event.clone());
            drop(wants);
            let Some(event) = event else { continue };
            // Served, not kept: the read waits on the want, listening before
            // it is published, so what is served is never missed.
            if !config.licence(&ask.dataset).kept && (publish || recent) {
                let (tell, heard) = std::sync::mpsc::channel();
                self.waiting
                    .lock()
                    .expect("waiting poisoned")
                    .entry(want_id.clone())
                    .or_default()
                    .push(tell);
                waitings.push(Waiting {
                    dataset: ask.dataset.clone(),
                    subjects: ask.subjects.iter().cloned().collect(),
                    heard,
                });
            }
            if publish {
                if let Err(failed) = self.bus.publish(
                    OBSERVATIONS_WANTED,
                    "meridian.v1.ObservationsWantedEvent",
                    event.encode_to_vec(),
                    None,
                    None,
                ) {
                    tracing::warn!(%failed, "a want was not published");
                }
                let change = WantChange {
                    want_id: want_id.clone(),
                    dataset: event.dataset.clone(),
                    kind: WantChangeKind::Asked,
                    subjects: ask.subjects.clone(),
                    reason: 0,
                    by: vec![by.clone()],
                    at_ns: now,
                    want: Some(event),
                };
                if let Err(failed) = self.store.record_want(&change) {
                    tracing::warn!(%failed, "a want was not recorded");
                }
            }
        }
        waitings
    }

    /// What was served for a want, or declined of it, handed to the reads
    /// waiting on it; a read that stopped waiting is let go.
    fn hand_to_waiting(&self, want_id: &str, heard: Heard) {
        if want_id.is_empty() {
            return;
        }
        let mut waiting = self.waiting.lock().expect("waiting poisoned");
        if let Some(reads) = waiting.get_mut(want_id) {
            reads.retain(|read| read.send(heard.clone()).is_ok());
            if reads.is_empty() {
                waiting.remove(want_id);
            }
        }
    }

    /// Wait, at most [`SERVED_WAIT_SECONDS`], for what each want of a dataset
    /// served, not kept, is served, by dataset: until every subject asked is
    /// served or declined.
    fn wait_for_served(&self, waitings: Vec<Waiting>) -> BTreeMap<String, Vec<Observation>> {
        let until = std::time::Instant::now() + SERVED_WAIT_SECONDS;
        let mut served: BTreeMap<String, Vec<Observation>> = BTreeMap::new();
        for mut waiting in waitings {
            while !waiting.subjects.is_empty() {
                let left = until.saturating_duration_since(std::time::Instant::now());
                match waiting.heard.recv_timeout(left) {
                    Ok(Heard::Served(rows)) => {
                        for row in &rows {
                            for subject in row.subjects() {
                                waiting.subjects.remove(&subject);
                            }
                        }
                        served
                            .entry(waiting.dataset.clone())
                            .or_default()
                            .extend(rows);
                    }
                    Ok(Heard::Declined(subjects)) => {
                        for subject in subjects {
                            waiting.subjects.remove(&subject);
                        }
                    }
                    Err(_) => break,
                }
            }
        }
        served
    }

    /// The standing wants no reader asked within their dataset's cadence
    /// (at least a minute), withdrawn (W10.7).
    pub fn sweep_wants(&self) {
        let now = self.clock.now_ns();
        self.sweep_gaps(now);
        let mut withdrawn = Vec::new();
        let mut again = Vec::new();
        {
            let mut wants = self.wants.lock().expect("wants poisoned");
            // Standing wants still asked for, delivered again as they were
            // first delivered: a data plugin that already holds one hears the same
            // want ID, and one that restarted resumes keeping it current. Not
            // a change to the want, so no record of it.
            for open in wants.open.values_mut() {
                let window = lapses_after(open);
                if open.event.standing
                    && now - open.asked_at_ns <= window
                    && now - open.published_at_ns >= REDELIVER_STANDING_NS
                {
                    open.published_at_ns = now;
                    again.push(open.event.clone());
                }
            }
            let stale: Vec<String> = wants
                .open
                .iter()
                .filter(|(_, w)| w.event.standing && now - w.asked_at_ns > lapses_after(w))
                .map(|(id, _)| id.clone())
                .collect();
            for id in stale {
                if let Some(open) = wants.open.remove(&id) {
                    wants.by_key.retain(|_, held| held != &id);
                    withdrawn.push(open);
                }
            }
        }
        for event in again {
            tracing::debug!(
                want_id = event.want_id,
                dataset = event.dataset,
                "a standing want delivered again"
            );
            if let Err(failed) = self.bus.publish(
                OBSERVATIONS_WANTED,
                "meridian.v1.ObservationsWantedEvent",
                event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(%failed, "a standing want was not delivered again");
            }
        }
        for open in withdrawn {
            let event = WantWithdrawnEvent {
                want_id: open.event.want_id.clone(),
                dataset: open.event.dataset.clone(),
            };
            if let Err(failed) = self.bus.publish(
                WANT_WITHDRAWN,
                "meridian.v1.WantWithdrawnEvent",
                event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(%failed, "a want's withdrawal was not published");
            }
            let change = WantChange {
                want_id: open.event.want_id.clone(),
                dataset: open.event.dataset.clone(),
                kind: WantChangeKind::Withdrawn,
                subjects: open
                    .event
                    .subjects
                    .iter()
                    .map(|s| s.entity_id.clone())
                    .collect(),
                reason: 0,
                by: vec!["lake".into()],
                at_ns: now,
                want: None,
            };
            if let Err(failed) = self.store.record_want(&change) {
                tracing::warn!(%failed, "a want's withdrawal was not recorded");
            }
        }
    }

    /// Rows past each dataset's retention removed, each removal recorded.
    pub fn apply_retention(&self) {
        for (dataset, rows) in self.rows_per_dataset() {
            tracing::info!(dataset, lake_rows_per_dataset = rows, "rows in force");
        }
        let now = self.clock.now_ns();
        let config = self.config();
        for dataset in config.datasets.keys() {
            let licence = config.licence(dataset);
            // Each writer group its own ranges', in its own database, as
            // the store's rows name them (step 3d): a dataset's ranges may
            // sit in several groups and databases.
            if licence.retention_days == 0 || !(self.groups.several() || self.groups.owns(dataset))
            {
                continue;
            }
            let before = now - i64::from(licence.retention_days) * 86_400 * 1_000_000_000;
            let why = format!(
                "retention under the dataset's licence: {} days from when each row was recorded",
                licence.retention_days
            );
            match self.store.remove_before(dataset, before, &why, now) {
                Ok(0) => {}
                Ok(removed) => {
                    tracing::info!(dataset, removed, "rows past their retention removed")
                }
                Err(failed) => tracing::warn!(dataset, %failed, "retention was not applied"),
            }
        }
    }

    pub(crate) fn read(
        &self,
        request: ReadRequest,
        envelope: &Envelope,
    ) -> Result<ReadAnswer, String> {
        self.read_as(reader_of(envelope), request, true)
    }

    /// A read as `reader`; `wants` says whether what it finds missing is
    /// asked of the data plugins (a list read's; never QueryLake's, which
    /// is read-only, W10.10).
    pub(crate) fn read_as(
        &self,
        reader: Reader,
        request: ReadRequest,
        wants: bool,
    ) -> Result<ReadAnswer, String> {
        self.read_within(reader, request, wants, read::Narrowed::default())
    }

    /// [`Lake::read_as`], keeping only the rows `narrowed` keeps besides
    /// (contract v28, the filings slice: a fact's concepts, a holding's
    /// reports), before the page is cut.
    pub(crate) fn read_within(
        &self,
        reader: Reader,
        request: ReadRequest,
        wants: bool,
        narrowed: read::Narrowed,
    ) -> Result<ReadAnswer, String> {
        // What a held answer is found by (rulings 798, 808): this read, but
        // for its page, and the configuration it is answered under.
        let held_as = {
            let mut asked = request.clone();
            asked.cursor.clear();
            asked.page_size = 0;
            format!(
                "{}|{wants}|{reader:?}|{narrowed:?}|{asked:?}",
                self.generation.load(std::sync::atomic::Ordering::SeqCst)
            )
        };
        if !bounds::LIST_PRICES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        let ranged = request.valid_from_ns != 0 || request.valid_until_ns != 0;
        let after = request
            .after
            .as_ref()
            .filter(|watermark| !watermark.partitions.is_empty());
        let when = match request.data_type {
            // Trades (contract v19): a valid-time range, or the rows recorded
            // after a watermark (the plan's Q33); exactly one.
            DataType::Trade => match (ranged, after) {
                (true, None) => When::Range {
                    from_ns: request.valid_from_ns,
                    until_ns: request.valid_until_ns,
                },
                (false, Some(watermark)) => {
                    let mut at: BTreeMap<String, u64> = BTreeMap::new();
                    for (i, partition) in watermark.partitions.iter().enumerate() {
                        if at
                            .insert(partition.partition.clone(), partition.sequence)
                            .is_some()
                        {
                            return Err(format!(
                                "after_watermark.partitions[{i}] {:?} is named twice",
                                partition.partition
                            ));
                        }
                    }
                    When::After(at)
                }
                _ => {
                    return Err(
                        "a valid-time range or after_watermark: exactly one is given".into(),
                    )
                }
            },
            // Outcomes (contract v23) are read by ListOutcomes alone.
            DataType::Outcome => return Err("an outcome is read by ListOutcomes".into()),
            // Execution costs (contract v27) by ListExecutionCosts alone.
            DataType::ExecutionCost => {
                return Err("an execution cost is read by ListExecutionCosts".into())
            }
            // Quotes (contract v19): the latest in force at a time, or a
            // valid-time range; at most one.
            DataType::Quote => {
                if request.at_ns != 0 && ranged {
                    return Err("at_ns and a valid-time range: at most one is given".into());
                }
                if ranged {
                    When::Range {
                        from_ns: request.valid_from_ns,
                        until_ns: request.valid_until_ns,
                    }
                } else {
                    When::Latest {
                        at_ns: request.at_ns,
                    }
                }
            }
            // A listed series (contract v28): its terms in force at the as-of,
            // never a date or a range.
            DataType::Series => When::Latest { at_ns: 0 },
            // A saved scenario (contract v28) is read by ListScenarios.
            DataType::Scenario => return Err("a saved scenario is read by ListScenarios".into()),
            // A declared corporate action (contract v28, W10.6): every row
            // key's version in force, narrowed by its kind's date; or the
            // versions recorded after a watermark, whatever their dates.
            // A pool's or a class's factor (contract v29, W10.6) the same
            // way, narrowed by its payment date.
            DataType::CorporateAction | DataType::Filing | DataType::Factor => match after {
                Some(watermark) => {
                    let mut at: BTreeMap<String, u64> = BTreeMap::new();
                    for (i, partition) in watermark.partitions.iter().enumerate() {
                        if at
                            .insert(partition.partition.clone(), partition.sequence)
                            .is_some()
                        {
                            return Err(format!(
                                "after_watermark.partitions[{i}] {:?} is named twice",
                                partition.partition
                            ));
                        }
                    }
                    When::After(at)
                }
                // A factor whose envelope states no valid time is read too:
                // it is dated by its payment date.
                None => When::Range {
                    from_ns: i64::from(request.data_type != DataType::Factor),
                    until_ns: 0,
                },
            },
            // The filings slice's other kinds (contract v28, W10.6): every row
            // key's version in force, narrowed by its kind's date.
            DataType::ReportedFact | DataType::RatingAction | DataType::Holding => When::Range {
                from_ns: 1,
                until_ns: 0,
            },
            DataType::HoldingsReport => {
                return Err("a holdings report is read by ListHoldings, beside its holdings".into())
            }
            // A rate is read as a price is (contract v27, W10.6); and a
            // statistic (contract v28).
            DataType::Price
            | DataType::Bar
            | DataType::Rate
            | DataType::Statistic
            | DataType::Derived => {
                let given = [
                    request.at_ns != 0,
                    !request.business_date.is_empty(),
                    ranged,
                ];
                if given.iter().filter(|g| **g).count() > 1 {
                    return Err(
                        "at_ns, business_date and a valid-time range: at most one is given".into(),
                    );
                }
                if let Some(date) =
                    meridian_domain::date::optional("business_date", &request.business_date)?
                {
                    When::BusinessDate(date)
                } else if ranged {
                    if request.valid_until_ns != 0
                        && request.valid_until_ns <= request.valid_from_ns
                    {
                        return Err("valid_until_ns is after valid_from_ns".into());
                    }
                    When::Range {
                        from_ns: request.valid_from_ns,
                        until_ns: request.valid_until_ns,
                    }
                } else {
                    When::Latest {
                        at_ns: request.at_ns,
                    }
                }
            }
        };
        let sources = request.sources.clone().unwrap_or_default();
        let chosen = [
            sources.default,
            !sources.named_datasets.is_empty(),
            sources.side_by_side,
        ]
        .iter()
        .filter(|c| **c)
        .count();
        if chosen > 1 {
            return Err("sources: one of default, named_datasets or side_by_side".into());
        }
        if sources.named_datasets.len() > 16 {
            return Err(format!(
                "sources.named_datasets names {}; at most 16",
                sources.named_datasets.len()
            ));
        }
        let config = self.config();
        // The heads first, then the cut-off and the rows (M2 section 5 rule
        // 3): a catch-up from the mark is given what is written meanwhile.
        let mut marks = crate::pages::Marks::before(
            self.store.as_ref(),
            crate::pages::marked(&config, &reader, request.data_type, &sources, &when),
            crate::pages::of_the_past(&request, &when),
        );
        // The cut-off, carried by the cursor so every page reads as one.
        let (as_of, offset) = match cursor_of(&request.cursor)? {
            Some((as_of, offset)) => (as_of, offset),
            None => (
                if request.as_of_ns == 0 {
                    self.clock.now_ns()
                } else {
                    request.as_of_ns
                },
                0,
            ),
        };
        // The lake's own, its caller having named none: a latest read, which
        // a reader answers from its hot layer (contract v30, stage B).
        if request.as_of_ns == 0 {
            crate::reader::cut_off_its_own(as_of);
        }
        let page = match request.page_size {
            0 => 100,
            n => n.min(500) as usize,
        };
        // A range of trades or quotes is one day of each dataset that could
        // answer it, as it declares its day (contract v19, W10.6).
        let mut when = when;
        if request.data_type.real_time() {
            if let When::Range { from_ns, until_ns } = when {
                let until_ns = if until_ns == 0 {
                    self.clock.now_ns().max(from_ns + 1)
                } else {
                    until_ns
                };
                for dataset in config.readable(&reader, request.data_type) {
                    if !sources.named_datasets.is_empty()
                        && !sources.named_datasets.contains(&dataset)
                    {
                        continue;
                    }
                    read::within_a_day(&dataset, config.declaration(&dataset), from_ns, until_ns)?;
                }
                when = When::Range { from_ns, until_ns };
            }
        }
        let held_as = format!("{as_of}|{held_as}");
        let held = (offset > 0)
            .then(|| {
                self.pages
                    .lock()
                    .expect("pages poisoned")
                    .find(&held_as, std::time::Instant::now())
            })
            .flatten();
        // A later page of an answer held says where its first page stood.
        // INTERIM(v32): a later page of an answer not held -- made from memory, pushed out, or its first page made by another member -- is marked by the heads as it is made again, past the first page's cut-off, so a caller that catches up from a later page's mark and not from the first's never hears a row recorded between the two; ended by rows PR 1c, whose cursors carry the mark
        if let Some(held) = &held {
            marks = held.marks.clone();
        }
        let priorities = self
            .store
            .priorities()
            .map_err(|failed| failed.to_string())?;
        let declined = Arc::clone(&self.declined.lock().expect("declined poisoned"));
        let aliases = self.store.aliases().map_err(|failed| failed.to_string())?;
        let mut read = Read {
            reader: reader.clone(),
            data_type: request.data_type,
            subjects: request
                .subjects
                .iter()
                .map(|s| s.entity_id.clone())
                .collect(),
            kinds: request.kinds,
            interval_ns: request.interval_ns,
            sources,
            when,
            as_of_ns: as_of,
            tenors: request.tenors,
            published_as_of_ns: request.published_as_of_ns,
            series_keys: request.series_keys,
            all_series: request.all_series,
            dates: request.dates,
            // A subject asked in a role (contract v28, W10.6).
            roles: request
                .subjects
                .iter()
                .filter(|s| s.role != SubjectRole::Unspecified as i32)
                .map(|s| (s.entity_id.clone(), s.role))
                .collect(),
            narrowed,
            // A chain read's window (contract v28, amended 2026-10-28; ruling
            // 821), held against the lake's listing where the whole answer is
            // made: a listed series' own row by its own expiration.
            listed: (held.is_none()
                && request.window.is_set()
                && request.data_type != DataType::Series)
                .then(|| {
                    self.listed_within(&config, &aliases, &request.subjects, &request.window, as_of)
                })
                .transpose()?,
            window: request.window,
            fields: request.fields.into_iter().collect(),
        };
        // Never blind (the resilience spec's section 8): a default read of
        // the latest now passes over a stalled source by its liveness, which
        // the writer alone holds.
        let alive = (!self.reads_only).then(|| self.alive());
        let against = Against {
            config: &config,
            priorities: &priorities,
            declined: &declined,
            aliases: &aliases,
            now_ns: self.clock.now_ns(),
            liveness: alive.as_ref(),
            live: request.as_of_ns == 0 && request.cursor.is_empty(),
            asks_source: wants,
        };
        // A later page read from the answer its first page made, where it is
        // held, by its rows' places; otherwise the whole read is answered
        // again, as one, and held in turn (ruling 957): a cursor whose
        // answer another reader's pushed out is answered again once, not at
        // every page after. Either way the page reads its own rows alone
        // (found on dev 2026-11-09: a chain's statistics over its dates,
        // 49,412 rows too large to hold whole, answered again whole at each
        // of its hundred pages). An answer one of whose rows is no longer
        // kept when its page is read (retention removed it since) is
        // answered again whole.
        let mut placed = held;
        let mut fresh = false;
        let mut from_memory = false;
        let mut page_rows = None;
        for _ in 0..3 {
            let answer = match &placed {
                Some(held) => Arc::clone(held),
                None => {
                    if read.listed.is_none()
                        && read.window.is_set()
                        && read.data_type != DataType::Series
                    {
                        read.listed = Some(self.listed_within(
                            &config,
                            &aliases,
                            &request.subjects,
                            &read.window,
                            as_of,
                        )?);
                    }
                    let mut built = self.answer_whole(&read, &against, offset, wants, &reader)?;
                    crate::reader::answered(&mut marks.heads);
                    built.marks = marks.clone();
                    // core#67's hold is the record's (step 3b; ruling 1062's
                    // carried item 3): an answer made wholly from the hot
                    // layer -- the latest, a listing -- is not held for its
                    // next pages, each of which memory answers again at the
                    // cursor's cut-off where nothing it holds has moved
                    // since, and the record where something has.
                    from_memory = crate::hot::noted::peek().0;
                    fresh = true;
                    let built = Arc::new(built);
                    placed = Some(Arc::clone(&built));
                    built
                }
            };
            let start = offset.min(answer.rows.len());
            let end = start.saturating_add(page).min(answer.rows.len());
            match read::rows_of(
                self.store.as_ref(),
                &read,
                &against,
                &answer.rows[start..end],
            )? {
                Some(rows) => {
                    page_rows = Some(rows);
                    break;
                }
                None => {
                    self.pages.lock().expect("pages poisoned").forget(&held_as);
                    placed = None;
                }
            }
        }
        let (Some(placed), Some(rows)) = (placed, page_rows) else {
            return Err("the rows this page would answer are no longer kept; read it again".into());
        };
        crate::pages::chosen(rows.iter().map(Observation::dataset))?;
        crate::reader::answered(&mut marks.heads);
        let mut answered = read::Answered {
            rows: Vec::new(),
            not_served: placed.not_served.clone(),
            asks: Vec::new(),
        };
        // What a catch-up cannot answer, per partition it named (contract
        // v19): a dataset not read, one not kept, or rows since the
        // watermark that retention removed.
        if let When::After(watermark) = &read.when {
            let readable = config.readable(&reader, read.data_type);
            let mut named = crate::range::datasets_of(watermark.keys());
            named.retain(|dataset| readable.contains(dataset));
            let heads = marks.of(&named)?;
            for (partition, sequence) in watermark {
                // A range's dataset's (step 3d).
                let dataset = &crate::range::dataset_of(partition).to_string();
                let reason = if !readable.contains(dataset) {
                    Some(
                        if config.datasets.contains_key(dataset)
                            && config.serves(dataset, read.data_type)
                        {
                            UnansweredReason::NotEntitled
                        } else {
                            UnansweredReason::NotCovered
                        },
                    )
                } else if !config.licence(dataset).kept {
                    Some(UnansweredReason::NotKept)
                } else {
                    let head = heads.get(partition).copied().unwrap_or(0);
                    let lowest = self
                        .store
                        .lowest_kept(partition)
                        .map_err(|failed| failed.to_string())?;
                    let removed = match lowest {
                        Some(lowest) => lowest > sequence + 1,
                        None => head > *sequence,
                    };
                    (head > *sequence && removed).then_some(UnansweredReason::BeyondHistory)
                };
                if let Some(reason) = reason {
                    answered.not_served.push(read::NotServed {
                        subject: String::new(),
                        dataset: dataset.clone(),
                        field: String::new(),
                        reason,
                    });
                }
            }
        }
        let total = placed.rows.len();
        let start = offset.min(total);
        let end = start.saturating_add(page).min(total);
        let next = (end < total).then(|| cursor(as_of, end));
        {
            let mut pages = self.pages.lock().expect("pages poisoned");
            if next.is_none() {
                pages.forget(&held_as);
            } else if fresh && !from_memory {
                pages.hold(held_as, Arc::clone(&placed), std::time::Instant::now());
            }
        }
        drop(placed);
        noted_read(read.data_type, total, rows.len());
        let datasets: BTreeSet<String> = rows.iter().map(|r| r.dataset().to_string()).collect();
        let mut answered_from: BTreeSet<String> = datasets.clone();
        answered_from.extend(
            answered
                .not_served
                .iter()
                .filter(|n| config.datasets.contains_key(&n.dataset))
                .map(|n| n.dataset.clone()),
        );
        let heads = marks.of(&answered_from)?;
        Ok(ReadAnswer {
            rows,
            unanswered: answered
                .not_served
                .into_iter()
                .map(|n| Unanswered {
                    subject: subject_ref(&n.subject),
                    dataset: n.dataset,
                    field: n.field,
                    reason: n.reason as i32,
                    askable: false,
                })
                .collect(),
            datasets: datasets
                .iter()
                .filter_map(|d| config.datasets.get(d))
                .map(|d| DatasetRef {
                    declaration: None,
                    unconverted_count: 0,
                    miss_count: 0,
                    ..d.clone()
                })
                .collect(),
            watermark: watermark(heads, &answered_from),
            next_cursor: next.unwrap_or_default(),
            as_of_ns: as_of,
        })
    }

    /// A read's whole answer, before its page is cut: each row by its place
    /// ([`read::Place`]), and what a dataset served, not kept, serves the
    /// first page's read within its wait (W10.7; ruling 734).
    fn answer_whole(
        &self,
        read: &Read,
        against: &Against<'_>,
        offset: usize,
        wants: bool,
        reader: &Reader,
    ) -> Result<crate::pages::Placed, String> {
        // At most so many built at once (rulings 957, 958); never while
        // waiting for a source below, which builds nothing. A request's
        // read waits for its place in its caller's turn and no longer than
        // the request's own wait, then is refused for load with a
        // retry-after (the resilience spec's section 10a): it holds one of
        // the member's turns while it waits, and with every turn taken by
        // reads waiting here a caller heard nothing until its own deadline.
        let building = match meridian_budget::waiting() {
            Some(waiting) => self
                .building
                .enter_by(&waiting.caller, waiting.until)
                .map_err(|over| {
                    tracing::info!(
                        caller = waiting.caller,
                        retry_after_seconds = over.retry_after_seconds,
                        "{}",
                        over.words
                    );
                    meridian_budget::count_refusal();
                    meridian_bus::overloaded(&over)
                })?,
            None => self.building.enter(),
        };
        self.built
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut answered = read::choose(self.store.as_ref(), read, against)?;
        drop(building);
        // A reader member's read that would ask a source -- a want, the
        // writer's recorded act, and where a dataset is served, not kept, the
        // rows served for it -- or whose answer would say what a source
        // declined, which the writer alone holds: the writer's to answer
        // (contract v30, stage B; approved 2026-11-10). A declined subject is
        // one this member would ask for, holding no decline.
        if self.reads_only && !answered.asks.is_empty() {
            return Err(to_the_writer());
        }
        // A default read of the latest now whose source is past its stale
        // ceiling, which only its liveness could say is alive: the writer
        // holds the liveness, and so answers it (the resilience spec's
        // section 8, never blind).
        if self.reads_only && answered.stall_unknown {
            return Err(to_the_writer());
        }
        // Its switches, recorded by the writer (W10.6).
        let switching = std::mem::take(&mut answered.switching);
        self.note_switches(read.data_type, &switching);
        drop(switching);
        // A dataset served, not kept (W10.7; ruling 734): the read that
        // asked hears what is served within its wait; any other is told it
        // is not kept, never asked forever.
        let served = if offset == 0 && wants {
            // A subject another dataset answered is not waited for.
            let answering: BTreeSet<String> = answered
                .rows
                .iter()
                .flat_map(|row| row.subjects().iter().map(|s| s.to_string()))
                .collect();
            let waitings = self
                .want(answered.asks.clone(), reader)
                .into_iter()
                .filter_map(|mut waiting| {
                    waiting.subjects.retain(|s| !answering.contains(s));
                    (!waiting.subjects.is_empty()).then_some(waiting)
                })
                .collect();
            self.wait_for_served(waitings)
        } else {
            BTreeMap::new()
        };
        let _building = (!served.is_empty()).then(|| self.building.enter());
        read::with_served(read, against, &mut answered, served);
        let mut rows: Vec<read::Place> = answered.rows.into_iter().map(|row| row.place).collect();
        // Held at what it holds, not at the room its vector grew to.
        rows.shrink_to_fit();
        Ok(crate::pages::Placed {
            rows,
            not_served: answered.not_served,
            marks: Default::default(),
        })
    }

    /// W10.6, contract v20: the last trade a data plugin's own instance
    /// recorded of each subject asked, per dataset and venue, with the watermark it was read at, so the
    /// plugin backfills a restart's gap from the venue's history. Its own
    /// rows alone, by no entitlement; refused from any other reader.
    /// W10.6, contract v27 (the rates slice): rates for 1 to 500 subjects,
    /// as prices are read, narrowed by kind and tenor; as of a recorded
    /// time, and optionally as the source had published them by a time.
    pub(crate) fn list_rates(
        &self,
        request: ListRatesRequest,
        envelope: &Envelope,
    ) -> Result<ListRatesReply, String> {
        if request.published_as_of_ns < 0 {
            return Err("published_as_of_ns is a time, or 0 to read by recorded time".into());
        }
        if !bounds::LIST_RATES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        for (i, tenor) in request.tenors.iter().enumerate() {
            if TenorUnit::try_from(tenor.unit).unwrap_or(TenorUnit::Unspecified)
                == TenorUnit::Unspecified
            {
                return Err(format!("tenors[{i}].unit is unspecified"));
            }
        }
        let answer = self.read(
            ReadRequest {
                data_type: DataType::Rate,
                subjects: request.subjects,
                kinds: request.kinds,
                interval_ns: 0,
                sources: request.sources,
                at_ns: request.at_ns,
                business_date: request.business_date,
                valid_from_ns: request.valid_from_ns,
                valid_until_ns: request.valid_until_ns,
                as_of_ns: request.as_of_ns,
                page_size: request.page_size,
                cursor: request.cursor,
                after: None,
                tenors: request.tenors,
                published_as_of_ns: request.published_as_of_ns,
                series_keys: Vec::new(),
                all_series: false,
                dates: None,
                window: Default::default(),
                fields: Vec::new(),
            },
            envelope,
        )?;
        Ok(ListRatesReply {
            rates: answer
                .rows
                .into_iter()
                .filter_map(|r| match r {
                    Observation::Rate(rate) => Some(*rate),
                    _ => None,
                })
                .collect(),
            unanswered: answer.unanswered,
            datasets: answer.datasets,
            watermark: Some(answer.watermark),
            next_cursor: answer.next_cursor,
        })
    }

    /// W10.6, contract v28 (ruling 561): the listed series under 1 to 64
    /// underlyings, each at its version in force at the as-of, narrowed by
    /// listed type, expiration window and series key, and each naming the
    /// deployment's record for it where one is held -- matched, never
    /// minted. The type and window narrow a page once read, so a page may
    /// hold fewer rows than its size while its cursor goes on.
    pub(crate) fn list_series(
        &self,
        request: ListSeriesRequest,
        envelope: &Envelope,
    ) -> Result<ListSeriesReply, String> {
        if !bounds::LIST_SERIES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 64",
                request.subjects.len()
            ));
        }
        if !bounds::LIST_SERIES_REQUEST_SERIES_KEYS_COUNT.admits(request.series_keys.len()) {
            return Err(format!(
                "series_keys names {}; at most 500",
                request.series_keys.len()
            ));
        }
        let listed = [
            InstrumentType::Unspecified,
            InstrumentType::ListedOption,
            InstrumentType::Future,
            InstrumentType::FutureOption,
        ];
        let kind = InstrumentType::try_from(request.instrument_type)
            .ok()
            .filter(|kind| listed.contains(kind))
            .ok_or("instrument_type is listed_option, future or future_option, or unspecified")?;
        let from = meridian_domain::date::optional("expiration_from", &request.expiration_from)?;
        let to = meridian_domain::date::optional("expiration_to", &request.expiration_to)?;
        if let (Some(from), Some(to)) = (&from, &to) {
            if to < from {
                return Err("expiration_to is on or after expiration_from".into());
            }
        }
        let underlyings: BTreeMap<String, i32> = request
            .subjects
            .iter()
            .map(|subject| {
                let kind = self
                    .subject_record(&subject.entity_id)
                    .ok()
                    .flatten()
                    .map_or(0, |(_, kind)| kind);
                (subject.entity_id.clone(), kind)
            })
            .collect();
        let all_series = request.series_keys.is_empty();
        // Contract v28, amended 2026-10-28 (ruling 821): the template paths
        // answered; none for every path.
        if !bounds::LIST_SERIES_REQUEST_PATHS_COUNT.admits(request.paths.len()) {
            return Err(refusal_with_status(
                RefusalStatus::InvalidArgument,
                &["paths".to_string()],
                format!(
                    "paths names {}; at most {}",
                    request.paths.len(),
                    bounds::LIST_SERIES_REQUEST_PATHS_COUNT.most
                ),
            ));
        }
        let paths: BTreeSet<&str> = request.paths.iter().map(String::as_str).collect();
        // The page asked, filled after the type is applied (a filtered page
        // is never short while rows remain); the window is the read's, before
        // its page is cut. Asked no size, a page is filled to
        // [`SERIES_PAGE_BUDGET`] (rulings 816 and 823: a chain in a few
        // pages, not ~70); asked one, it holds at most that many rows, 500 at
        // most, and never more than the budget. A page ends before the row
        // that would pass the budget, and its cursor is that row's.
        let most = match request.page_size {
            0 => usize::MAX,
            n => n.min(500) as usize,
        };
        let mut cursor = request.cursor.clone();
        let mut series = Vec::new();
        let mut bytes = 0usize;
        let mut unanswered = Vec::new();
        let mut datasets: Vec<meridian_domain::v1::DatasetRef> = Vec::new();
        let mut watermark = None;
        let next_cursor = loop {
            let lacking = most.saturating_sub(series.len()).min(500) as u32;
            let start = cursor_of(&cursor)?.map_or(0, |(_, offset)| offset);
            let answer = self.read(
                ReadRequest {
                    data_type: DataType::Series,
                    subjects: request.subjects.clone(),
                    kinds: Vec::new(),
                    interval_ns: 0,
                    sources: request.sources.clone(),
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: request.as_of_ns,
                    page_size: lacking,
                    cursor: cursor.clone(),
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    series_keys: request.series_keys.clone(),
                    all_series,
                    dates: None,
                    window: read::Window { from, to },
                    fields: Vec::new(),
                },
                envelope,
            )?;
            if watermark.is_none() {
                watermark = Some(answer.watermark.clone());
                unanswered = answer.unanswered.clone();
            }
            for dataset in answer.datasets {
                if !datasets.iter().any(|d| d.dataset == dataset.dataset) {
                    datasets.push(dataset);
                }
            }
            let mut full_at = None;
            for (i, row) in answer.rows.into_iter().enumerate() {
                let Observation::Series(mut listed) = row else {
                    continue;
                };
                let meta = listed.meta.clone().unwrap_or_default();
                // Its type: a future names its product code; an option on a
                // future record is a future option (W1.24).
                let underlying = meta
                    .subjects
                    .first()
                    .and_then(|subject| underlyings.get(&subject.entity_id))
                    .copied()
                    .unwrap_or(0);
                let its_kind = read::as_listed(read::listed_type(&listed), underlying);
                if kind != InstrumentType::Unspecified && kind != its_kind {
                    continue;
                }
                if !paths.is_empty() {
                    listed
                        .fields
                        .retain(|field| paths.contains(field.path.as_str()));
                }
                // Its bytes on the page, with its record's ID to come.
                let size = listed.encoded_len() + SERIES_ROW_OVERHEAD;
                if !series.is_empty() && bytes + size > SERIES_PAGE_BUDGET {
                    full_at = Some(i);
                    break;
                }
                bytes += size;
                series.push(listed);
            }
            if let Some(i) = full_at {
                break crate::service::cursor(answer.as_of_ns, start + i);
            }
            if answer.next_cursor.is_empty() || series.len() >= most {
                break answer.next_cursor;
            }
            cursor = answer.next_cursor;
        };
        // Each series' record, asked of the instrument store together
        // rather than one round trip a row (ruling 808).
        let keys: Vec<Vec<Identifier>> = series
            .iter()
            .map(|listed| {
                listed
                    .meta
                    .as_ref()
                    .map(|meta| meta.series_key.clone())
                    .unwrap_or_default()
            })
            .collect();
        for (listed, record) in series.iter_mut().zip(self.series_records(keys)) {
            listed.instrument_id = record;
        }
        // Its line (ruling 798): the rows the read's whole answer held and
        // the series this page carries, never the last inner page's alone
        // (found on dev 2026-10-30: "rows=90 of=1090" for a page of 1,090).
        let whole = READ_NOTED
            .with(std::cell::Cell::get)
            .map_or(0, |(_, whole, _)| whole);
        noted_read(DataType::Series, whole, series.len());
        Ok(ListSeriesReply {
            series,
            unanswered,
            datasets,
            watermark,
            next_cursor,
        })
    }

    /// W10.6, contract v28 amended 2026-10-28 (rulings 856 and 858; the
    /// names approved 859): an underlying's distinct expirations of a listed
    /// type, within a window where one is asked, in date order, each with
    /// how many series the lake's listing holds expiring then -- each series
    /// once, however many datasets list it. Answered from the listing alone
    /// ([`Store::listing`]), never a series row read whole. Entitlement is
    /// ListSeries': the datasets the reader may read that serve series.
    /// Where the listing holds nothing for the underlying it is answered as
    /// ListSeries answers, its source asked (W10.7); a window with series
    /// listed only outside it answers no expiration and asks nothing.
    pub(crate) fn list_expirations(
        &self,
        request: ListExpirationsRequest,
        envelope: &Envelope,
    ) -> Result<ListExpirationsReply, String> {
        let invalid = |field: &str, words: &str| {
            refusal_with_status(RefusalStatus::InvalidArgument, &[field.to_string()], words)
        };
        if request.underlying_id.is_empty() {
            return Err(invalid(
                "underlying_id",
                "underlying_id names the underlying's INS- record",
            ));
        }
        let listed = [
            InstrumentType::Unspecified,
            InstrumentType::ListedOption,
            InstrumentType::Future,
            InstrumentType::FutureOption,
        ];
        let kind = InstrumentType::try_from(request.instrument_type)
            .ok()
            .filter(|kind| listed.contains(kind))
            .ok_or_else(|| {
                invalid(
                    "instrument_type",
                    "instrument_type is listed_option, future or future_option, or unspecified",
                )
            })?;
        let from = meridian_domain::date::optional("expiration_from", &request.expiration_from)
            .map_err(|words| invalid("expiration_from", &words))?;
        let to = meridian_domain::date::optional("expiration_to", &request.expiration_to)
            .map_err(|words| invalid("expiration_to", &words))?;
        if let (Some(from), Some(to)) = (&from, &to) {
            if to < from {
                return Err(invalid(
                    "expiration_to",
                    "expiration_to is on or after expiration_from",
                ));
            }
        }
        let window = read::Window { from, to };
        let underlying = request.underlying_id;
        let config = self.config();
        let readable = config.readable(&reader_of(envelope), DataType::Series);
        let heads = self.store.heads_of(&readable);
        let heads = heads.map_err(|failed| failed.to_string())?;
        if readable.is_empty() {
            // As every read answers a reader entitled to no dataset of its
            // kind: not entitled where one serves it, else not covered.
            let reason = if config
                .datasets
                .keys()
                .any(|dataset| config.serves(dataset, DataType::Series))
            {
                UnansweredReason::NotEntitled
            } else {
                UnansweredReason::NotCovered
            };
            return Ok(ListExpirationsReply {
                expirations: Vec::new(),
                unanswered: vec![Unanswered {
                    subject: subject_ref(&underlying),
                    dataset: String::new(),
                    field: String::new(),
                    reason: reason as i32,
                    askable: false,
                }],
                datasets: Vec::new(),
                watermark: Some(watermark(&heads, &BTreeSet::new())),
            });
        }
        // The underlying, and the records it replaced (W10.8).
        let aliases = self.store.aliases().map_err(|failed| failed.to_string())?;
        let mut subjects = vec![underlying.clone()];
        subjects.extend(
            aliases
                .iter()
                .filter(|(_, stays)| **stays == underlying)
                .map(|(replaced, _)| replaced.clone()),
        );
        let listing = self
            .store
            .listing(&readable, &subjects, 0)
            .map_err(|failed| failed.to_string())?;
        if listing.is_empty() {
            // Nothing listed: what ListSeries answers, its source asked.
            let answer = self.read(
                ReadRequest {
                    data_type: DataType::Series,
                    subjects: vec![SubjectRef {
                        entity_id: underlying,
                        ..Default::default()
                    }],
                    kinds: Vec::new(),
                    interval_ns: 0,
                    sources: None,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: 0,
                    page_size: 1,
                    cursor: String::new(),
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    series_keys: Vec::new(),
                    all_series: true,
                    dates: None,
                    window: read::Window::default(),
                    fields: Vec::new(),
                },
                envelope,
            )?;
            return Ok(ListExpirationsReply {
                expirations: Vec::new(),
                unanswered: answer.unanswered,
                datasets: answer.datasets,
                watermark: Some(answer.watermark),
            });
        }
        let its_type = self
            .subject_record(&underlying)
            .ok()
            .flatten()
            .map_or(0, |(_, kind)| kind);
        let held: BTreeSet<String> = listing.iter().map(|l| l.dataset.clone()).collect();
        let mut by_date: BTreeMap<meridian_domain::date::Date, BTreeSet<&str>> = BTreeMap::new();
        for entry in &listing {
            let listed_as = read::as_listed(entry.listed_type, its_type);
            if kind != InstrumentType::Unspecified && listed_as != kind {
                continue;
            }
            let Some(date) = entry.expires else {
                continue;
            };
            if window.holds(&date) {
                by_date.entry(date).or_default().insert(&entry.series);
            }
        }
        // Its line (ruling 798): the listing's rows counted and the
        // expirations answered (found on dev 2026-10-30: "rows=0 of=0").
        noted_read(DataType::Series, listing.len(), by_date.len());
        Ok(ListExpirationsReply {
            expirations: by_date
                .into_iter()
                .map(|(date, series)| Expiration {
                    expiration_date: date.to_string(),
                    series_count: series.len() as u32,
                })
                .collect(),
            unanswered: Vec::new(),
            datasets: held
                .iter()
                .filter_map(|dataset| config.datasets.get(dataset))
                .map(|dataset| DatasetRef {
                    declaration: None,
                    unconverted_count: 0,
                    miss_count: 0,
                    ..dataset.clone()
                })
                .collect(),
            watermark: Some(watermark(&heads, &held)),
        })
    }

    /// The series the lake's listing holds of `subjects` expiring in
    /// `window`, named as [`read::series_named`] names them, at the
    /// recorded-time cut-off (contract v28, amended 2026-10-28; ruling 821):
    /// every dataset's listing, since what it answers is only which rows a
    /// chain read keeps, never a listing row.
    fn listed_within(
        &self,
        config: &DataConfig,
        aliases: &BTreeMap<String, String>,
        subjects: &[SubjectRef],
        window: &read::Window,
        as_of_ns: i64,
    ) -> Result<BTreeSet<String>, String> {
        let datasets: Vec<String> = config
            .datasets
            .keys()
            .filter(|dataset| config.serves(dataset, DataType::Series))
            .cloned()
            .collect();
        if datasets.is_empty() {
            return Ok(BTreeSet::new());
        }
        let named: Vec<String> = subjects.iter().map(|s| s.entity_id.clone()).collect();
        let mut asked = named.clone();
        for (replaced, stays) in aliases {
            if named.contains(stays) && !asked.contains(replaced) {
                asked.push(replaced.clone());
            }
        }
        let rows = self
            .store
            .read(&Query {
                datasets,
                subjects: asked,
                data_type: DataType::Series,
                kinds: Vec::new(),
                interval_ns: 0,
                when: When::Latest { at_ns: 0 },
                as_of_ns,
                published_as_of_ns: 0,
                latest_only: true,
            })
            .map_err(|failed| failed.to_string())?;
        Ok(rows
            .iter()
            .filter_map(|row| match row {
                Observation::Series(series) => Some(series),
                _ => None,
            })
            .filter(|series| read::expires(series).is_some_and(|date| window.holds(&date)))
            .flat_map(|series| {
                series
                    .meta
                    .as_ref()
                    .map(|meta| meta.series_key.clone())
                    .unwrap_or_default()
            })
            .map(|identifier| read::series_named(&identifier))
            .collect())
    }

    /// The deployment's record for each series key, matched read-only by
    /// the instrument store (W3.1): empty where none is held, never minted
    /// (ruling 561). Asked [`SERIES_ASKED_AT_ONCE`] at a time rather than
    /// one round trip a row (a page of a 1,440-series chain was 1.4 s of
    /// them, ruling 808), and a record found remembered: a record's ID is
    /// never another series'. One not held is asked again each read, so a
    /// series whose record is made later reads it at once.
    fn series_records(&self, keys: Vec<Vec<Identifier>>) -> Vec<String> {
        let name = |key: &[Identifier]| {
            key.iter()
                .map(|i| format!("{}\u{1f}{}", i.scheme, i.value))
                .collect::<Vec<_>>()
                .join("\u{1e}")
        };
        let mut out: Vec<String> = {
            let known = self.series_records.lock().expect("series records poisoned");
            keys.iter()
                .map(|key| known.get(&name(key)).cloned().unwrap_or_default())
                .collect()
        };
        let asking: Vec<usize> = (0..keys.len())
            .filter(|&i| out[i].is_empty() && !keys[i].is_empty())
            .collect();
        if asking.is_empty() {
            return out;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return out;
        };
        let now = self.clock.now_ns();
        for chunk in asking.chunks(SERIES_ASKED_AT_ONCE) {
            let mut asked = tokio::task::JoinSet::new();
            for &i in chunk {
                let bus = Arc::clone(&self.bus);
                let request = ResolveIdentifierRequest {
                    identifiers: keys[i].clone(),
                    as_of_ns: now,
                    ..Default::default()
                }
                .encode_to_vec();
                asked.spawn_on(
                    async move {
                        let answered = bus
                            .call(
                                RESOLVE_IDENTIFIER,
                                "meridian.v1.ResolveIdentifierRequest",
                                request,
                                None,
                                Some(ASKING),
                            )
                            .await;
                        (i, answered)
                    },
                    &handle,
                );
            }
            let answers = handle.block_on(async move {
                let mut answers = Vec::new();
                while let Some(joined) = asked.join_next().await {
                    if let Ok(answer) = joined {
                        answers.push(answer);
                    }
                }
                answers
            });
            let mut known = self.series_records.lock().expect("series records poisoned");
            if known.len() > SERIES_RECORDS_KEPT {
                known.clear();
            }
            for (i, answered) in answers {
                let Ok((_, payload)) = answered else { continue };
                let Ok(reply) = ResolveIdentifierReply::decode(&payload[..]) else {
                    continue;
                };
                if reply.found && !reply.minted && !reply.provisional {
                    known.insert(name(&keys[i]), reply.instrument_id.clone());
                    out[i] = reply.instrument_id;
                }
            }
        }
        out
    }

    /// W10.6, contract v28 (G11): statistics for 1 to 64 subjects, by kind,
    /// a business date or a range of them, and series, point in time as
    /// every read is.
    pub(crate) fn list_statistics(
        &self,
        request: ListStatisticsRequest,
        envelope: &Envelope,
    ) -> Result<ListStatisticsReply, String> {
        if !bounds::LIST_STATISTICS_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 64",
                request.subjects.len()
            ));
        }
        if !bounds::LIST_STATISTICS_REQUEST_SERIES_KEYS_COUNT.admits(request.series_keys.len()) {
            return Err(format!(
                "series_keys names {}; at most 500",
                request.series_keys.len()
            ));
        }
        for (i, kind) in request.kinds.iter().enumerate() {
            if StatisticKind::try_from(*kind).unwrap_or(StatisticKind::Unspecified)
                == StatisticKind::Unspecified
            {
                return Err(format!("kinds[{i}] is unspecified"));
            }
        }
        // Contract v28, amended 2026-10-28 (ruling 821): its window and
        // fields.
        let (window, fields) = targeted(
            DataType::Statistic,
            &request.expiration_from,
            &request.expiration_to,
            &request.series_keys,
            request.all_series,
            request.fields,
            &bounds::LIST_STATISTICS_REQUEST_FIELDS_COUNT,
        )?;
        let ranged = !request.from_date.is_empty() || !request.to_date.is_empty();
        if ranged && !request.business_date.is_empty() {
            return Err("business_date and from_date or to_date: at most one is given".into());
        }
        let dates = if ranged {
            let from = meridian_domain::date::optional("from_date", &request.from_date)?
                .unwrap_or(Date::of_utc_instant(0));
            let to = match meridian_domain::date::optional("to_date", &request.to_date)? {
                Some(to) => to,
                None => Date::of_utc_instant(self.clock.now_ns()),
            };
            if to < from {
                return Err("to_date is on or after from_date".into());
            }
            Some((from, to))
        } else {
            None
        };
        let answer = self.read(
            ReadRequest {
                data_type: DataType::Statistic,
                subjects: request.subjects,
                kinds: request.kinds,
                interval_ns: 0,
                sources: request.sources,
                at_ns: 0,
                business_date: request.business_date,
                // A range of dates reads every version in force, then by
                // the row's business date.
                valid_from_ns: if ranged { 1 } else { 0 },
                valid_until_ns: 0,
                as_of_ns: request.as_of_ns,
                page_size: request.page_size,
                cursor: request.cursor,
                after: None,
                tenors: Vec::new(),
                published_as_of_ns: 0,
                series_keys: request.series_keys,
                all_series: request.all_series,
                dates,
                window,
                fields,
            },
            envelope,
        )?;
        Ok(ListStatisticsReply {
            statistics: answer
                .rows
                .into_iter()
                .filter_map(|r| match r {
                    Observation::Statistic(statistic) => Some(statistic),
                    _ => None,
                })
                .collect(),
            unanswered: answer.unanswered,
            datasets: answer.datasets,
            watermark: Some(answer.watermark),
            next_cursor: answer.next_cursor,
        })
    }

    /// W10.6, contract v28 (the filings slice): the declared corporate
    /// actions of 1 to 64 subjects -- a security, or its issuer as a company
    /// in the role asked -- by kind and a range of the kind's date (a cash
    /// dividend's ex-date), point in time by recorded time or by what the
    /// source had published; or the versions recorded after a watermark,
    /// whatever their dates, which is how a reader that lost some catches up
    /// (ruling 598).
    pub(crate) fn list_corporate_actions(
        &self,
        request: ListCorporateActionsRequest,
        envelope: &Envelope,
    ) -> Result<ListCorporateActionsReply, String> {
        for (i, kind) in request.kinds.iter().enumerate() {
            if CorporateActionKind::try_from(*kind).unwrap_or(CorporateActionKind::Unspecified)
                == CorporateActionKind::Unspecified
            {
                return Err(format!("kinds[{i}] is unspecified"));
            }
        }
        let asked = filings::Asked {
            data_type: DataType::CorporateAction,
            subjects: request.subjects,
            subjects_bound: bounds::LIST_CORPORATE_ACTIONS_REQUEST_SUBJECTS_COUNT,
            kinds: request.kinds,
            from_date: request.from_date,
            to_date: request.to_date,
            published_as_of_ns: request.published_as_of_ns,
            sources: request.sources,
            as_of_ns: request.as_of_ns,
            page_size: request.page_size,
            cursor: request.cursor,
            after: request.after_watermark,
        };
        let answer = self.read(asked.request()?, envelope)?;
        Ok(ListCorporateActionsReply {
            actions: answer
                .rows
                .into_iter()
                .filter_map(|r| match r {
                    Observation::CorporateAction(action) => Some(*action),
                    _ => None,
                })
                .collect(),
            unanswered: answer.unanswered,
            datasets: answer.datasets,
            watermark: Some(answer.watermark),
            next_cursor: answer.next_cursor,
        })
    }

    /// W10.6, contract v29 (ruling 680): the factors of 1 to 500 pools and
    /// classes, by payment date, point in time as every read is; or every
    /// version recorded after a watermark, whatever its dates, how a reader
    /// that lost some catches up. A pool no source covers is named
    /// unanswered, never a factor of 1.
    pub(crate) fn list_factors(
        &self,
        request: meridian_domain::v1::ListFactorsRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::ListFactorsReply, String> {
        if !bounds::LIST_FACTORS_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        let caught_up = request
            .after_watermark
            .as_ref()
            .is_some_and(|watermark| !watermark.partitions.is_empty());
        let ranged = !request.from_date.is_empty() || !request.to_date.is_empty();
        if caught_up && ranged {
            return Err(
                "after_watermark and from_date or to_date: a catch-up reads whatever the dates"
                    .into(),
            );
        }
        let dates = if ranged {
            let from = meridian_domain::date::optional("from_date", &request.from_date)?
                .unwrap_or(Date::of_utc_instant(0));
            let to = match meridian_domain::date::optional("to_date", &request.to_date)? {
                Some(to) => to,
                None => Date::from_ymd(9999, 12, 31).expect("the last day"),
            };
            if to < from {
                return Err("to_date is on or after from_date".into());
            }
            Some((from, to))
        } else {
            None
        };
        let answer = self.read(
            ReadRequest {
                data_type: DataType::Factor,
                subjects: request.subjects,
                kinds: Vec::new(),
                interval_ns: 0,
                sources: request.sources,
                at_ns: 0,
                business_date: String::new(),
                valid_from_ns: 0,
                valid_until_ns: 0,
                as_of_ns: request.as_of_ns,
                page_size: request.page_size,
                cursor: request.cursor,
                after: request.after_watermark,
                tenors: Vec::new(),
                published_as_of_ns: 0,
                series_keys: Vec::new(),
                all_series: false,
                dates,
                window: Default::default(),
                fields: Vec::new(),
            },
            envelope,
        )?;
        Ok(meridian_domain::v1::ListFactorsReply {
            factors: answer
                .rows
                .into_iter()
                .filter_map(|row| match row {
                    Observation::Factor(factor) => Some(*factor),
                    _ => None,
                })
                .collect(),
            unanswered: answer.unanswered,
            datasets: answer.datasets,
            watermark: Some(answer.watermark),
            next_cursor: answer.next_cursor,
        })
    }

    pub(crate) fn latest_recorded(
        &self,
        request: &ListTradesRequest,
        envelope: &Envelope,
    ) -> Result<ListTradesReply, String> {
        let Reader::Plugin(instance) = reader_of(envelope) else {
            return Err(
                "latest_recorded: a data plugin's own read, and this is no plugin's".into(),
            );
        };
        if request.valid_from_ns != 0
            || request.valid_until_ns != 0
            || request
                .after_watermark
                .as_ref()
                .is_some_and(|w| !w.partitions.is_empty())
        {
            return Err(
                "latest_recorded: the range and after_watermark are left empty, as it reads the last \
                 trade recorded"
                    .into(),
            );
        }
        if !bounds::LIST_PRICES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        let config = self.config();
        let own: Vec<String> = config
            .datasets
            .iter()
            .filter(|(dataset, held)| {
                held.instance_id == instance && config.serves(dataset, DataType::Trade)
            })
            .map(|(dataset, _)| dataset.clone())
            .collect();
        if own.is_empty() {
            return Err(format!(
                "latest_recorded: {instance} declares no dataset of trades, and reads only its own rows"
            ));
        }
        let heads = self.store.heads_of(&own);
        let mut heads = heads.map_err(|failed| failed.to_string())?;
        let now = self.clock.now_ns();
        let subjects: Vec<String> = request
            .subjects
            .iter()
            .map(|s| s.entity_id.clone())
            .collect();
        let mut latest: BTreeMap<(String, String, String), meridian_domain::v1::Trade> =
            BTreeMap::new();
        for subject in &subjects {
            for dataset in &own {
                // The last day first, then wider, so a quiet subject's last
                // trade is found without reading all its history.
                for days in [1_i64, 7, 30, 365] {
                    let rows = self
                        .store
                        .read(&crate::store::Query {
                            datasets: vec![dataset.clone()],
                            subjects: vec![subject.clone()],
                            data_type: DataType::Trade,
                            kinds: Vec::new(),
                            interval_ns: 0,
                            when: When::Range {
                                from_ns: now - days * 86_400 * 1_000_000_000,
                                // A venue's clock ahead of the deployment's
                                // is still its last trade.
                                until_ns: i64::MAX,
                            },
                            as_of_ns: now,
                            published_as_of_ns: 0,
                            latest_only: false,
                        })
                        .map_err(|failed| failed.to_string())?;
                    let mut found = false;
                    for row in rows {
                        let Observation::Trade(trade) = row else {
                            continue;
                        };
                        let Some(meta) = trade.meta.as_ref() else {
                            continue;
                        };
                        let venue = meta
                            .source
                            .as_ref()
                            .map(|source| source.venue_id.clone())
                            .unwrap_or_default();
                        let key = (subject.clone(), dataset.clone(), venue);
                        let later = latest.get(&key).is_none_or(|held| {
                            let held_at = held.meta.as_ref().map_or(0, |m| m.valid_from_ns);
                            (meta.valid_from_ns, trade.source_sequence)
                                > (held_at, held.source_sequence)
                        });
                        if later {
                            latest.insert(key, *trade.clone());
                        }
                        found = true;
                    }
                    if found {
                        break;
                    }
                }
            }
        }
        crate::pages::chosen(own.iter().map(String::as_str))?;
        crate::reader::answered(&mut heads);
        Ok(ListTradesReply {
            trades: latest.into_values().collect(),
            unanswered: Vec::new(),
            datasets: own
                .iter()
                .filter_map(|dataset| config.datasets.get(dataset).cloned())
                .collect(),
            watermark: Some(watermark(&heads, &own.iter().cloned().collect())),
            next_cursor: String::new(),
        })
    }

    /// W10.6, contract v23 (the lake plan's vL1c, item 4): outcomes for event
    /// contracts' instruments, from every dataset holding them the reader may
    /// read -- an outcome takes no default among sources -- the version in
    /// force of each row key as of a recorded time, or the versions recorded
    /// after a watermark, whatever their valid time, which is how a reader
    /// that lost some catches up. A source is never asked: what a venue has
    /// not determined is nothing to want.
    pub(crate) fn list_outcomes(
        &self,
        request: ListOutcomesRequest,
        envelope: &Envelope,
    ) -> Result<ListOutcomesReply, String> {
        self.list_outcomes_as(reader_of(envelope), request)
    }

    pub(crate) fn list_outcomes_as(
        &self,
        reader: Reader,
        request: ListOutcomesRequest,
    ) -> Result<ListOutcomesReply, String> {
        if !bounds::LIST_OUTCOMES_REQUEST_SUBJECTS_COUNT.admits(request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        let when = match request
            .after_watermark
            .as_ref()
            .filter(|watermark| !watermark.partitions.is_empty())
        {
            Some(watermark) => {
                let mut at: BTreeMap<String, u64> = BTreeMap::new();
                for (i, partition) in watermark.partitions.iter().enumerate() {
                    if at
                        .insert(partition.partition.clone(), partition.sequence)
                        .is_some()
                    {
                        return Err(format!(
                            "after_watermark.partitions[{i}] {:?} is named twice",
                            partition.partition
                        ));
                    }
                }
                When::After(at)
            }
            None => When::Latest { at_ns: 0 },
        };
        if request.as_of_ns < 0 {
            return Err("as_of_ns is never negative".into());
        }
        let config = self.config();
        // The heads first, as [`Lake::read`] reads them.
        let readable = config.readable(&reader, DataType::Outcome);
        let heads = self.store.heads_of(&readable);
        let mut heads = heads.map_err(|failed| failed.to_string())?;
        let as_of = if request.as_of_ns == 0 {
            let now = self.clock.now_ns();
            crate::reader::cut_off_its_own(now);
            now
        } else {
            request.as_of_ns
        };
        let aliases = self.store.aliases().map_err(|failed| failed.to_string())?;
        let read = Read {
            reader: reader.clone(),
            data_type: DataType::Outcome,
            subjects: request
                .subjects
                .iter()
                .map(|s| s.entity_id.clone())
                .collect(),
            kinds: Vec::new(),
            interval_ns: 0,
            sources: SourceChoice {
                side_by_side: true,
                ..Default::default()
            },
            when,
            as_of_ns: as_of,
            tenors: Vec::new(),
            published_as_of_ns: 0,
            series_keys: Vec::new(),
            all_series: false,
            dates: None,
            roles: Vec::new(),
            narrowed: read::Narrowed::default(),
            window: read::Window::default(),
            listed: None,
            fields: BTreeSet::new(),
        };
        let answered = read::answer(
            self.store.as_ref(),
            &read,
            &Against {
                config: &config,
                priorities: &[],
                declined: &read::Declined::new(),
                aliases: &aliases,
                now_ns: self.clock.now_ns(),
                liveness: None,
                live: false,
                // A source is never asked for an outcome.
                asks_source: false,
            },
        )?;
        crate::pages::chosen(readable.iter().map(String::as_str))?;
        crate::reader::answered(&mut heads);
        let readable: BTreeSet<String> = readable.into_iter().collect();
        Ok(ListOutcomesReply {
            outcomes: answered
                .rows
                .into_iter()
                .filter_map(|row| match row {
                    Observation::Outcome(outcome) => Some(*outcome),
                    _ => None,
                })
                .collect(),
            watermark: Some(watermark(&heads, &readable)),
        })
    }

    /// `SplitPartition` (step 3d; section 6.1): a deployment admin's, its
    /// reason kept with its record. The range's writer halves it in one
    /// transaction; a range of another group's is handed to that group's
    /// writer by the store's refusal. Refused INVALID_ARGUMENT naming
    /// `partition` for the control partition, a book partition, a range
    /// not open and one hash value; REASON_REQUIRED naming `reason` with
    /// none. The page, the tool and the CLI that ask it are stage M's.
    /// A sidecar took a shard's Lease (step 3d, checkpoint 5, item 32): the
    /// shard's epoch numbered by the control writer, then raised in every
    /// lake and book writer group, each asked on its own and asked again
    /// until it confirms, and only then `ShardTookOver` recorded in the
    /// control partition and the epoch answered. Past [`CONFIRM_WITHIN`],
    /// refused UNAVAILABLE, nothing recorded, and the sidecar does not
    /// serve. A take whose Lease's transitions are below the highest a take
    /// of the shard was numbered with is refused FAILED_PRECONDITION,
    /// SHARD_FENCED (review c5a M2).
    ///
    /// [`CONFIRM_WITHIN`]: meridian_changes::shard_fence::CONFIRM_WITHIN
    pub(crate) fn take_shard(
        &self,
        request: meridian_domain::v1::TakeShardRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::ShardTookOver, String> {
        // Answered inside the sidecar's wait, counted from when it sent the
        // take, the way back allowed for, or not recorded at all (reviews
        // c5a2 L1, c5a3 L1).
        let sent_at = envelope
            .meta
            .as_ref()
            .map_or(0, |meta| meta.published_at_ns);
        let until = take_deadline(std::time::Instant::now(), self.clock.now_ns(), sent_at);
        self.take_shard_until(request, envelope, until)
    }

    /// [`Lake::take_shard`], recorded only before `until`: a take answered
    /// after its sidecar gave up records no holder that never served. The
    /// take as recorded, which its caller answers with its epoch and then
    /// delivers the instance's standing wants again
    /// ([`Lake::deliver_standing_again`]).
    pub(crate) fn take_shard_until(
        &self,
        request: meridian_domain::v1::TakeShardRequest,
        envelope: &Envelope,
        until: std::time::Instant,
    ) -> Result<meridian_domain::v1::ShardTookOver, String> {
        let meta = envelope.meta.clone().unwrap_or_default();
        // Sent by the instance's own credential -- its subject's sender
        // segment, the broker's to bind (M5 3.4) -- or refused before
        // anything is numbered (v31a, item 3; the access audit's mismatch 1).
        if !meridian_bus::sender::sent_by(&meta.publisher_instance_id) {
            // The envelope's sender (M5 3.4 step 2), named as config's
            // same check names it; the request's `instance` is the next.
            return Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::SenderMismatch as i32,
                &["publisher_instance_id".to_string()],
                "publisher_instance_id: a take sent by another instance's credential is refused; \
                 a sidecar takes its own instance's shards alone",
            ));
        }
        if request.instance.is_empty() || request.instance != meta.publisher_instance_id {
            return Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::SenderMismatch as i32,
                &["instance".to_string()],
                "instance: a sidecar takes its own instance's shards alone",
            ));
        }
        if request.holder.is_empty() {
            return Err(refusal_with_status(
                RefusalStatus::InvalidArgument,
                &["holder".to_string()],
                "holder: the Lease's holder the sidecar wrote",
            ));
        }
        if request.lease_uid.is_empty() {
            return Err(refusal_with_status(
                RefusalStatus::InvalidArgument,
                &["lease_uid".to_string()],
                "lease_uid: the uid of the Lease the sidecar took",
            ));
        }
        // A Lease's transitions are an int32: more is no Lease's, and would
        // number an epoch past the most one is (the review of v31a-core-2,
        // F1(b)).
        if request.lease_transitions > meridian_changes::shard_fence::EPOCH_MOST {
            return Err(refusal_with_status(
                RefusalStatus::InvalidArgument,
                &["lease_transitions".to_string()],
                "lease_transitions: a Lease's transitions are an int32, and these are past it",
            ));
        }
        if std::time::Instant::now() >= until {
            return Err(late_take());
        }
        // The stream's place before the numbering, kept with the epoch in
        // database 0's row: group 0's raise finds the epoch there already
        // (review c5a3 M1).
        let taking = meridian_changes::shard_fence::Taking {
            lease_transitions: request.lease_transitions,
            lease_uid: request.lease_uid.clone(),
            admit: self.stream_place()?,
        };
        let took = meridian_domain::v1::ShardTookOver {
            instance: request.instance,
            shard: request.shard,
            epoch: 0,
            holder: request.holder,
            previous_holder: request.previous_holder,
            reason: request.reason,
            took_over_at_ns: self.clock.now_ns(),
            generation: 0,
        };
        // Numbered first, raised in every group, and only then recorded and
        // answered (review c5a M4): a take not confirmed writes no record;
        // the fences it raised are harmless, as the next take numbers past
        // them.
        let took = self
            .store
            .take_shard(took, &taking)
            .map_err(|failed| refusal_of(failed, "lease_transitions", &[]))?;
        self.confirm_shard(&took)?;
        if std::time::Instant::now() >= until {
            return Err(late_take());
        }
        self.store
            .record_shard_take(&took)
            .map_err(crate::store::StoreError::on_the_bus)?;
        if std::time::Instant::now() >= until {
            // Its record's commit ran past the sidecar's wait: the sidecar
            // has given up, and is answered nothing it could act on.
            tracing::warn!(
                instance = took.instance,
                shard = took.shard,
                epoch = took.epoch,
                "a shard's take was recorded after its sidecar stopped waiting: its holder never serves at that epoch"
            );
            return Err(late_take());
        }
        tracing::info!(
            instance = took.instance,
            shard = took.shard,
            epoch = took.epoch,
            holder = took.holder,
            previous = took.previous_holder,
            "a shard was taken: its epoch raised in every writer group"
        );
        Ok(took)
    }

    /// A shard of `instance` taken (ruling 184, option B; item 33): each of
    /// the instance's standing wants still asked for delivered again at
    /// once, as the sweep delivers it again -- the same want under the same
    /// ID, no change to it and so no record of it -- so the taker hands its
    /// plugin its share within the lapse, not at the next redelivery. The
    /// taker's sidecar listens from before it asks to take.
    ///
    /// Run after the take is answered, on its own thread (review c5z F3):
    /// however many wants there are, the take's answer never waits on them.
    /// The sweep's redelivery stays, counted from `answered_at_ns`, when the
    /// take was answered: the taker's hold counts from its answer too.
    ///
    /// Each is delivered while the wants are held (review c5z F2): a sweep
    /// that withdraws one publishes its withdrawal after this delivery, never
    /// before it; and one the sweep withdrew first is no longer open here.
    pub(crate) fn deliver_standing_again(&self, instance: &str, answered_at_ns: i64) {
        let now = self.clock.now_ns();
        let mut wants = self.wants.lock().expect("wants poisoned");
        for open in wants.open.values_mut() {
            if !open.event.standing
                || now - open.asked_at_ns > lapses_after(open)
                || meridian_domain::lake::instance_of(&open.event.dataset) != Some(instance)
            {
                continue;
            }
            open.published_at_ns = open.published_at_ns.max(answered_at_ns);
            #[cfg(test)]
            if let Some(resending) = self.resending.lock().unwrap().as_ref() {
                resending();
            }
            tracing::debug!(
                want_id = open.event.want_id,
                dataset = open.event.dataset,
                "a standing want delivered again at a take of its instance's shard"
            );
            if let Err(failed) = self.bus.publish(
                OBSERVATIONS_WANTED,
                "meridian.v1.ObservationsWantedEvent",
                open.event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(%failed, "a standing want was not delivered again at a take");
            }
        }
    }

    /// Every lake and book writer group asked to raise `took`'s shard to its
    /// epoch, each addressed to its own group (M5 4.3), those not yet
    /// confirmed asked again, within
    /// [`meridian_changes::shard_fence::CONFIRM_WITHIN`].
    fn confirm_shard(&self, took: &meridian_domain::v1::ShardTookOver) -> Result<(), String> {
        use meridian_bus::routing::served_subject;
        use meridian_changes::shard_fence::{raise_owner, raise_topic, ASK_EACH, CONFIRM_WITHIN};
        // Each group named as the subject it serves: every sender, its owner.
        let unconfirmed = |groups: &[(String, String)], why: &str| {
            let groups: Vec<String> = groups
                .iter()
                .map(|(topic, owner)| served_subject(topic, owner))
                .collect();
            refusal_with_status(
                RefusalStatus::Unavailable,
                &[],
                format!(
                    "the shard's epoch {} was not confirmed by {} within {} ms ({why}): the \
                     sidecar does not serve; its next take asks again",
                    took.epoch,
                    groups.join(", "),
                    CONFIRM_WITHIN.as_millis()
                ),
            )
        };
        let book_groups = self.book_groups.load(std::sync::atomic::Ordering::SeqCst);
        let mut asking: Vec<(String, String)> = (0..self.groups.count())
            .map(|group| (raise_topic("lake"), raise_owner(group)))
            .chain((0..book_groups).map(|group| (raise_topic("book"), raise_owner(group))))
            .collect();
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| unconfirmed(&asking, "this member has no runtime to ask with"))?;
        let body = took.encode_to_vec();
        let until = std::time::Instant::now() + CONFIRM_WITHIN;
        let mut last = String::new();
        loop {
            let asked = handle.block_on(async {
                let mut asks = tokio::task::JoinSet::new();
                for (at, (topic, owner)) in asking.iter().enumerate() {
                    let (bus, body) = (Arc::clone(&self.bus), body.clone());
                    let (topic, owner) = (topic.clone(), owner.clone());
                    asks.spawn(async move {
                        let answer = bus
                            .call_owner(
                                &topic,
                                &owner,
                                "meridian.v1.ShardTookOver",
                                body,
                                Some(ASK_EACH),
                            )
                            .await
                            .map_err(|failed| failed.to_string())
                            .and_then(|(_, reply)| {
                                meridian_domain::v1::TakeShardReply::decode(reply.as_slice())
                                    .map_err(|failed| failed.to_string())
                            });
                        (at, answer)
                    });
                }
                let mut answers = Vec::new();
                while let Some(joined) = asks.join_next().await {
                    if let Ok(answer) = joined {
                        answers.push(answer);
                    }
                }
                answers
            });
            let mut confirmed = BTreeSet::new();
            for (at, answer) in asked {
                match answer {
                    Ok(raised) if raised.epoch >= took.epoch => {
                        confirmed.insert(at);
                    }
                    Ok(raised) => last = format!("one held {} after its raise", raised.epoch),
                    Err(failed) => last = failed,
                }
            }
            asking = asking
                .into_iter()
                .enumerate()
                .filter(|(at, _)| !confirmed.contains(at))
                .map(|(_, asked)| asked)
                .collect();
            if asking.is_empty() {
                return Ok(());
            }
            // No round started that could not end inside the window: the
            // sidecar's wait covers it whole (review c5a M3).
            if std::time::Instant::now() + ASK_EACH > until {
                tracing::warn!(
                    instance = took.instance,
                    shard = took.shard,
                    epoch = took.epoch,
                    unconfirmed = ?asking,
                    last,
                    "a shard's take was not confirmed by every writer group in time"
                );
                return Err(unconfirmed(&asking, &last));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// The write-ahead stream's place as this member reads it now, within
    /// half a raise's ask; none where it writes no stream.
    fn stream_place(&self) -> Result<Option<meridian_changes::shard_fence::Admit>, String> {
        let Some(client) = self.write_ahead.get() else {
            return Ok(None);
        };
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| "this member has no runtime to read the stream's place with")?;
        let client = client.clone();
        handle
            .block_on(async move {
                tokio::time::timeout(
                    meridian_changes::shard_fence::ASK_EACH / 2,
                    crate::write_ahead::place(&client),
                )
                .await
                .map_err(|_| "the write-ahead stream's place was not read in time".to_string())?
            })
            .map(Some)
    }

    /// This writer group's part of a take (step 3d, checkpoint 5, item 32):
    /// the shard's epoch raised in every database it writes, and the epoch
    /// held after answered.
    pub(crate) fn raise_shard(
        &self,
        took: meridian_domain::v1::ShardTookOver,
    ) -> Result<meridian_domain::v1::TakeShardReply, String> {
        // The stream's place as this raise finds it: a write the stream
        // held through it was sent before the take reached this group
        // (review c5a H2). Not read, the raise is not confirmed, and the
        // control writer asks again.
        let admit = self.stream_place()?;
        let epoch = self
            .store
            .raise_shard(&took.instance, took.shard, took.epoch, admit)
            .map_err(crate::store::StoreError::on_the_bus)?;
        Ok(meridian_domain::v1::TakeShardReply {
            epoch,
            generation: 0,
        })
    }

    pub(crate) fn split_partition(
        &self,
        request: meridian_domain::v1::SplitPartitionRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::SplitPartitionReply, String> {
        let meta = envelope.meta.clone().unwrap_or_default();
        if meta.acting_for_subject.is_empty() {
            return Err(
                "a split is a deployment admin's to make, and this is sent for nobody".into(),
            );
        }
        let reason = request.reason.trim();
        if reason.is_empty() {
            return Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::ReasonRequired as i32,
                &["reason".to_string()],
                "reason: a split says why",
            ));
        }
        if request.reason.chars().count() > 2_000 {
            return Err(refusal_with_status(
                RefusalStatus::InvalidArgument,
                &["reason".to_string()],
                "reason: at most 2,000 characters",
            ));
        }
        let split = self
            .of_range_as_routed(&request.partition, || {
                self.store.split_partition(
                    &request.partition,
                    &meta.acting_for_subject,
                    &request.reason,
                    self.clock.now_ns(),
                )
            })
            .map_err(|failed| match failed {
                crate::store::StoreError::Invalid { field, words } => {
                    refusal_with_status(RefusalStatus::InvalidArgument, &[field.to_string()], words)
                }
                other => other.on_the_bus(),
            })?;
        tracing::info!(
            parent = split.parent,
            closing_sequence = split.closing_sequence,
            "a range was split: its children number on from its close"
        );
        Ok(meridian_domain::v1::SplitPartitionReply { split: Some(split) })
    }

    pub(crate) fn list_datasets(&self, envelope: &Envelope) -> Result<ListDatasetsReply, String> {
        // Each dataset's liveness, which only the writer's commands set and
        // only it holds: the writer's to answer (contract v30, stage B).
        if self.reads_only {
            return Err(to_the_writer());
        }
        let reader = reader_of(envelope);
        let config = self.config();
        // The rows carrying a value as reported, and those flagged on a closed
        // day: each read from the rows it counts, never every row kept (ruling
        // 816: one listing took 1,068 ms on dev counting a chain's rows), and
        // each of the rows in force, as the quality counts are (ruling 1006
        // (c)).
        let unconverted = self.store.unconverted_counts().map_err(count_refused)?;
        let misses = self
            .store
            .miss_counts()
            .map_err(|failed| failed.to_string())?;
        let flagged = self.store.closed_day_counts().map_err(count_refused)?;
        // Contract v29 (W10.9; ruling 619 (2)): the rows in force by
        // effective state.
        let quality = self.store.quality_counts().map_err(count_refused)?;
        let mut reply = ListDatasetsReply::default();
        for (dataset, held) in &config.datasets {
            // A data plugin learns its own datasets' licences (contract v20,
            // W10.9): the datasets its catalogue declares, beside those it
            // may read.
            let own = matches!(&reader, Reader::Plugin(instance) if &held.instance_id == instance);
            if config.fields_for(dataset, &reader).is_none() && !own {
                continue;
            }
            reply.datasets.push(DatasetRef {
                unconverted_count: unconverted.get(dataset).copied().unwrap_or(0),
                miss_count: misses.get(&held.instance_id).copied().unwrap_or(0),
                // Contract v23 (W10.9): the rows flagged on a closed day, and
                // those outside the calendar's coverage, counted apart.
                closed_day_count: flagged.get(dataset).map_or(0, |c| c.0),
                outside_coverage_count: flagged.get(dataset).map_or(0, |c| c.1),
                valid_count: quality.get(dataset).map_or(0, |c| c.0),
                suspicious_count: quality.get(dataset).map_or(0, |c| c.1),
                invalid_count: quality.get(dataset).map_or(0, |c| c.2),
                // Contract v27 (W10.9; ruling 418): the latest liveness the
                // lake keeps, one per venue.
                liveness: self
                    .liveness
                    .lock()
                    .expect("liveness poisoned")
                    .range((dataset.clone(), String::new())..)
                    .take_while(|((held, _), _)| held == dataset)
                    .map(|(_, alive)| alive.clone())
                    .collect(),
                ..held.clone()
            });
            match &reader {
                Reader::Core => {
                    if let Some(licence) = config.licences.get(dataset) {
                        reply.licences.push(licence.clone());
                    }
                }
                Reader::Plugin(_) => reply.licences.push(config.licence(dataset)),
            }
        }
        reply.entitlements = config
            .entitlements
            .values()
            .filter(|e| match &reader {
                Reader::Core => true,
                Reader::Plugin(instance) => &e.instance_id == instance,
            })
            .cloned()
            .collect();
        Ok(reply)
    }

    /// W10.4, contract v27 (ruling 418): a data plugin's datasets' liveness,
    /// 1 to 500 items, each a dataset its catalogue declares, the venue where
    /// it has one, and `alive_at_ns`, the source's last heartbeat or poll;
    /// recorded whole or refused naming the item and field. The latest per
    /// dataset and venue is kept, an earlier one heard late changing
    /// nothing, and published on the dataset's subject (W10.5), conflated per
    /// dataset and venue; it is answered in the datasets' listing (W10.9).
    pub(crate) fn record_liveness(
        &self,
        request: meridian_domain::v1::RecordLivenessRequest,
        envelope: &Envelope,
    ) -> Result<meridian_domain::v1::RecordLivenessReply, String> {
        let instance = publisher(envelope);
        let bound = bounds::RECORD_LIVENESS_REQUEST_LIVENESS_COUNT;
        if !bound.admits(request.liveness.len()) {
            return Err(format!(
                "liveness holds {} items; a batch is {} to {}",
                request.liveness.len(),
                bound.least,
                bound.most
            ));
        }
        let config = self.config();
        let mut checked = Vec::with_capacity(request.liveness.len());
        for (i, mut alive) in request.liveness.into_iter().enumerate() {
            let at = format!("liveness[{i}]");
            if !config.declared_by(&alive.dataset, &instance) {
                return Err(format!(
                    "{at}.dataset {:?} is no dataset this instance's catalogue declares",
                    alive.dataset
                ));
            }
            if !alive.venue_id.is_empty() && !alive.venue_id.starts_with("VEN-") {
                return Err(format!(
                    "{at}.venue_id {:?} is not a venue master ID",
                    alive.venue_id
                ));
            }
            if alive.alive_at_ns <= 0 {
                return Err(format!(
                    "{at}.alive_at_ns is the source's last heartbeat or poll, a time"
                ));
            }
            // Whose it is, the lake's word, never the plugin's.
            alive.instance_id = instance.clone();
            checked.push(alive);
        }
        let mut kept = 0;
        for alive in checked {
            let key = (alive.dataset.clone(), alive.venue_id.clone());
            let newer = {
                let mut held = self.liveness.lock().expect("liveness poisoned");
                let newer = held
                    .get(&key)
                    .is_none_or(|before| before.alive_at_ns < alive.alive_at_ns);
                if newer {
                    held.insert(key, alive.clone());
                }
                newer
            };
            if !newer {
                continue;
            }
            kept += 1;
            let topic = format!("platform.lake.{}.event.liveness-recorded", alive.dataset);
            let event = meridian_domain::v1::LivenessRecordedEvent {
                liveness: Some(alive),
            };
            if let Err(failed) = self.bus.publish(
                &topic,
                "meridian.v1.LivenessRecordedEvent",
                event.encode_to_vec(),
                None,
                None,
            ) {
                tracing::warn!(topic, %failed, "a dataset's liveness was kept and not published");
            }
        }
        Ok(meridian_domain::v1::RecordLivenessReply {
            kept,
            already_recorded: false,
            watermark: None,
        })
    }

    /// W10.12, contract v28 (rulings 423 and 619): a `signal` plugin's
    /// escalation of recorded rows' quality, each assessment its own record
    /// beside the row it names (decisions/031), never a rewrite; from
    /// contract v29 of the kind of row it names (628). States only
    /// escalate: one lower than the row's effective state -- the highest of
    /// its own and every assessment of it, those earlier in the batch
    /// included -- is refused naming its `state`; one naming a row or
    /// version the lake does not hold, or one the plugin may not read, its
    /// `row_key`. Recorded whole or refused naming the item and field.
    pub(crate) fn record_quality_assessments(
        &self,
        request: RecordQualityAssessmentsRequest,
        envelope: &Envelope,
    ) -> Result<RecordQualityAssessmentsReply, String> {
        let refused = |field: String, words: String| {
            refusal_with_status(RefusalStatus::InvalidArgument, &[field], words)
        };
        let bound = bounds::RECORD_QUALITY_ASSESSMENTS_REQUEST_ASSESSMENTS_COUNT;
        if !bound.admits(request.assessments.len()) {
            return Err(refused(
                "assessments".into(),
                format!(
                    "assessments holds {} items; a batch is {} to {}",
                    request.assessments.len(),
                    bound.least,
                    bound.most
                ),
            ));
        }
        let reader = reader_of(envelope);
        let config = self.config();
        let instance = publisher(envelope);
        let now = self.clock.now_ns();
        let mut journal: Vec<Assessment> = Vec::new();
        // Each row's state as the batch has raised it so far.
        let mut raised: BTreeMap<(String, u64), i32> = BTreeMap::new();
        for (i, assessment) in request.assessments.iter().enumerate() {
            let at = format!("assessments[{i}]");
            if assessment.dataset.is_empty() {
                return Err(refused(
                    format!("{at}.dataset"),
                    format!("{at}.dataset names the dataset of the row assessed"),
                ));
            }
            if assessment.row_key.is_empty() {
                return Err(refused(
                    format!("{at}.row_key"),
                    format!("{at}.row_key names the row assessed"),
                ));
            }
            if assessment.version == 0 {
                return Err(refused(
                    format!("{at}.version"),
                    format!("{at}.version names the row key's version assessed, never 0"),
                ));
            }
            if assessment.state != QualityState::Suspicious as i32
                && assessment.state != QualityState::Invalid as i32
            {
                return Err(refused(
                    format!("{at}.state"),
                    format!("{at}.state is suspicious or invalid"),
                ));
            }
            if assessment.reasons.is_empty() {
                return Err(refused(
                    format!("{at}.reasons"),
                    format!("{at}.reasons says why, never empty"),
                ));
            }
            for (j, reason) in assessment.reasons.iter().enumerate() {
                if QualityReason::try_from(*reason).unwrap_or(QualityReason::Unspecified)
                    == QualityReason::Unspecified
                {
                    return Err(refused(
                        format!("{at}.reasons[{j}]"),
                        format!("{at}.reasons[{j}] is unspecified"),
                    ));
                }
            }
            // Contract v29 (628; W10.12): the kind of row assessed, by its
            // message's full name, so a day's close and its bar, sharing a
            // row key, escalate apart; an assessment naming none, as every
            // one before v29, is its key's every kind.
            let kind = if assessment.data_type.trim().is_empty() {
                None
            } else {
                Some(
                    crate::row::DataType::named(assessment.data_type.trim()).ok_or_else(|| {
                        refused(
                            format!("{at}.data_type"),
                            format!(
                                "{at}.data_type is {:?}, no kind of row the lake holds \
                                 (meridian.v1.Price, meridian.v1.Bar, ...)",
                                assessment.data_type
                            ),
                        )
                    })?,
                )
            };
            let rows: Vec<Observation> = self
                .store
                .row_version(&assessment.dataset, &assessment.row_key, assessment.version)
                .map_err(|failed| failed.to_string())?
                .into_iter()
                .filter(|row| kind.is_none_or(|kind| row.data_type() == kind))
                .filter(|row| {
                    config
                        .readable(&reader, row.data_type())
                        .contains(&assessment.dataset)
                })
                .collect();
            if rows.is_empty() {
                return Err(refused(
                    format!("{at}.row_key"),
                    format!(
                        "{at}.row_key: {} holds no row {:?} at version {} that this plugin may read",
                        assessment.dataset, assessment.row_key, assessment.version
                    ),
                ));
            }
            for row in rows {
                let key = (assessment.dataset.clone(), row.meta().sequence);
                let effective =
                    rank(row.meta().quality).max(raised.get(&key).copied().unwrap_or(0));
                if rank(assessment.state) < effective {
                    return Err(refused(
                        format!("{at}.state"),
                        format!(
                            "{at}.state is lower than the row's effective state, {}; states only \
                             escalate",
                            QualityState::try_from(effective)
                                .map_or("unknown", |state| state.as_str_name())
                        ),
                    ));
                }
                raised.insert(key, effective.max(rank(assessment.state)));
                journal.push(Assessment {
                    dataset: assessment.dataset.clone(),
                    sequence: row.meta().sequence,
                    row_key: assessment.row_key.clone(),
                    version: assessment.version,
                    state: assessment.state,
                    reasons: assessment.reasons.clone(),
                    // Stamped by the sidecar; the publisher where it is not.
                    by_instance: if assessment.assessed_by_instance_id.is_empty() {
                        instance.clone()
                    } else {
                        assessment.assessed_by_instance_id.clone()
                    },
                    at_ns: now,
                });
            }
        }
        self.store
            .assess(&journal)
            .map_err(crate::store::StoreError::on_the_bus)?;
        self.publish_control();
        Ok(RecordQualityAssessmentsReply {
            recorded: request.assessments.len() as u32,
            already_recorded: false,
            watermark: None,
        })
    }

    pub(crate) fn set_priority(
        &self,
        request: SetSourcePriorityRequest,
        envelope: &Envelope,
    ) -> Result<SourcePriority, String> {
        let meta = envelope.meta.clone().unwrap_or_default();
        if meta.acting_for_subject.is_empty() {
            return Err(
                "a priority is a deployment admin's to set, and this is sent for nobody".into(),
            );
        }
        let Some(data_type) = DataType::named(&request.data_type) else {
            return Err(format!(
                "data_type: {:?} is not a data type the lake has ({})",
                request.data_type,
                lake::DATA_TYPES.join(", ")
            ));
        };
        let kind = PriceKind::try_from(request.kind).unwrap_or(PriceKind::Unspecified);
        match data_type {
            DataType::Price if kind == PriceKind::Unspecified => {
                return Err("kind: a price's priority names its kind".into())
            }
            DataType::Bar
            | DataType::Trade
            | DataType::Quote
            | DataType::Outcome
            | DataType::Rate
                if kind != PriceKind::Unspecified =>
            {
                return Err(format!(
                    "kind: a priority for {} names no kind; only prices have one",
                    data_type.name()
                ))
            }
            _ => {}
        }
        if !bounds::SET_SOURCE_PRIORITY_REQUEST_DATASETS_COUNT.admits(request.datasets.len()) {
            return Err(format!(
                "datasets names {}; at most 16",
                request.datasets.len()
            ));
        }
        let config = self.config();
        let mut seen = BTreeSet::new();
        for (i, dataset) in request.datasets.iter().enumerate() {
            if !seen.insert(dataset) {
                return Err(format!("datasets[{i}] {dataset:?} is named twice"));
            }
            if !config.serves(dataset, data_type) {
                return Err(format!(
                    "datasets[{i}]: {dataset:?} is no dataset a launched catalogue declares for {}",
                    data_type.name()
                ));
            }
        }
        if request.note.chars().count() > 2_000 {
            return Err("note: a note is at most 2000 characters, and nothing was changed".into());
        }
        let delegation = meta.acting_through_delegation.clone();
        let priority = SourcePriority {
            data_type: request.data_type.clone(),
            kind: request.kind,
            datasets: request.datasets.clone(),
            updated_by: meta.acting_for_subject.clone(),
            updated_at_ns: self.clock.now_ns(),
            client_name: if delegation.is_empty() {
                String::new()
            } else {
                meta.acting_through_client.clone()
            },
            acting_through_delegation: delegation,
            note: request.note.clone(),
            // Contract v20: the prepared change the person made it from.
            prepared_call_id: if meta.acting_for_subject.is_empty() {
                String::new()
            } else {
                meta.prepared_call_id.clone()
            },
        };
        match self
            .store
            .set_priority(&priority, request.against_updated_at_ns)
            .map_err(crate::store::StoreError::on_the_bus)?
        {
            Ok(set) => {
                self.publish_control();
                self.generation
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tracing::info!(data_type = set.data_type, kind = set.kind, by = set.updated_by, "a source priority set");
                Ok(set)
            }
            Err(stale) => Err(meridian_bus::refusal_naming(
                meridian_pb::v1::RefusalReason::RecordChanged as i32,
                &["against_updated_at_ns".to_string()],
                format!(
                    "the priority changed since it was read (now {}, read at {}); read it again, and nothing was changed",
                    stale.standing_at_ns, request.against_updated_at_ns
                ),
            )),
        }
    }

    /// W10.7, contract v28, amended 2026-10-30 (rulings 834 and 885): a
    /// sidecar renews its plugin's open subscriptions' wants. Each is asked
    /// of the dataset a default read of it would read first -- readable by
    /// the plugin, kept current by schedule or stream, and kept -- as a
    /// standing want of the latest: opened where none stands, coalesced with
    /// readers' identical wants, and kept while renewals name it. Nothing is
    /// read or recorded.
    pub(crate) fn renew_wants(
        &self,
        request: RenewWantsRequest,
        envelope: &Envelope,
    ) -> Result<RenewWantsReply, String> {
        if !(1..=500).contains(&request.wants.len()) {
            return Err(format!("wants names {}; 1 to 500", request.wants.len()));
        }
        let reader = reader_of(envelope);
        if matches!(reader, Reader::Core) {
            return Err("a renewal is a sidecar's, for its plugin".into());
        }
        let config = self.config();
        let priorities = self
            .store
            .priorities()
            .map_err(|failed| failed.to_string())?;
        let declined = read::Declined::new();
        let aliases = BTreeMap::new();
        let against = Against {
            config: &config,
            priorities: &priorities,
            declined: &declined,
            aliases: &aliases,
            now_ns: self.clock.now_ns(),
            liveness: None,
            live: false,
            asks_source: true,
        };
        let mut asks = Vec::new();
        for (i, want) in request.wants.iter().enumerate() {
            let at = format!("wants[{i}]");
            let data_type = DataType::named(&want.data_type)
                .filter(|t| {
                    matches!(
                        t,
                        DataType::Price
                            | DataType::Bar
                            | DataType::Trade
                            | DataType::Quote
                            | DataType::Rate
                            | DataType::Statistic
                            // Contract v29 (W10.7): a pool's or a class's
                            // factor, wanted standing for a record held.
                            | DataType::Factor
                    )
                })
                .ok_or_else(|| {
                    format!(
                        "{at}.data_type {:?} is no data type a want keeps current",
                        want.data_type
                    )
                })?;
            if !(1..=500).contains(&want.subjects.len()) {
                return Err(format!(
                    "{at}.subjects names {}; 1 to 500",
                    want.subjects.len()
                ));
            }
            if want.series_keys.len() > 500 {
                return Err(format!(
                    "{at}.series_keys names {}; at most 500",
                    want.series_keys.len()
                ));
            }
            let window = read::Window {
                from: parse_window_side(&want.expiration_from, &format!("{at}.expiration_from"))?,
                to: parse_window_side(&want.expiration_to, &format!("{at}.expiration_to"))?,
            };
            if window.is_set() && !want.all_series {
                return Err(format!(
                    "{at}.expiration_from: a window is set only with all_series"
                ));
            }
            let readable: Vec<String> = config
                .readable(&reader, data_type)
                .into_iter()
                .filter(|dataset| {
                    let cadence = config.declaration(dataset).map_or(0, |d| d.cadence);
                    (cadence > 0
                        || config.has_mode(dataset, meridian_pb::v1::ObservationMode::Stream))
                        && config.licence(dataset).kept
                })
                .collect();
            let Some(dataset) = read::by_priority(data_type, 0, &against, &readable)
                .into_iter()
                .next()
            else {
                continue;
            };
            asks.push(read::Ask {
                dataset,
                data_type,
                subjects: want.subjects.iter().map(|s| s.entity_id.clone()).collect(),
                kinds: Vec::new(),
                interval_ns: 0,
                when: When::Latest { at_ns: 0 },
                standing: true,
                series_keys: want.series_keys.clone(),
                all_series: want.all_series,
                window,
            });
        }
        let keys: Vec<WantKey> = asks.iter().map(want_key).collect();
        let _ = self.want(asks, &reader);
        let mut wants = self.wants.lock().expect("wants poisoned");
        for key in keys {
            if let Some(id) = wants.by_key.get(&key).cloned() {
                if let Some(open) = wants.open.get_mut(&id) {
                    open.renewed_at_ns = open.asked_at_ns;
                }
            }
        }
        Ok(RenewWantsReply {
            results: Vec::new(),
            watermark: None,
        })
    }

    /// How many declines it holds (stage M).
    #[cfg(test)]
    pub(crate) fn declines_held(&self) -> usize {
        self.declined.lock().expect("declined poisoned").len()
    }

    pub(crate) fn decline(
        &self,
        request: DeclineWantRequest,
        envelope: &Envelope,
    ) -> Result<DeclineWantReply, String> {
        let instance = publisher(envelope);
        let reason =
            UnansweredReason::try_from(request.reason).unwrap_or(UnansweredReason::Unspecified);
        if !matches!(
            reason,
            UnansweredReason::NotCovered
                | UnansweredReason::SourceSilent
                | UnansweredReason::BeyondHistory
        ) {
            return Err("reason: not_covered, source_silent or beyond_history".into());
        }
        if !(1..=500).contains(&request.subjects.len()) {
            return Err(format!(
                "subjects names {}; 1 to 500",
                request.subjects.len()
            ));
        }
        let (dataset, asked) = self
            .wants
            .lock()
            .expect("wants poisoned")
            .open
            .get(&request.want_id)
            .map(|w| (w.event.dataset.clone(), want_asked(&w.event)))
            .ok_or_else(|| format!("want_id: no want {} is open", request.want_id))?;
        if lake::instance_of(&dataset) != Some(instance.as_str()) {
            return Err(format!(
                "want_id: the want is of {dataset}, which this instance does not serve"
            ));
        }
        let now = self.clock.now_ns();
        let subjects: Vec<String> = request
            .subjects
            .iter()
            .map(|s| s.entity_id.clone())
            .collect();
        {
            // For the date or range the want asked, or the latest, alone
            // (contract v19, approved 2026-10-10).
            let mut held = self.declined.lock().expect("declined poisoned");
            let mut declined: read::Declined = held
                .iter()
                .filter(|(_, (_, at))| now - at < read::DECLINE_STANDS_NS)
                .map(|(key, said)| (key.clone(), *said))
                .collect();
            for subject in &subjects {
                declined.insert(
                    (dataset.clone(), subject.clone(), asked.clone()),
                    (reason, now),
                );
            }
            *held = Arc::new(declined);
        }
        self.settle(
            &request.want_id,
            &subjects,
            WantChangeKind::Declined,
            reason as i32,
            &instance,
            now,
        );
        self.hand_to_waiting(&request.want_id, Heard::Declined(subjects));
        Ok(DeclineWantReply {})
    }

    /// The data configuration heard, applied and kept.
    pub fn configured(&self, event: &EntitlementsChangedEvent) {
        *self.config.write().expect("config poisoned") = DataConfig::from_event(event);
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // A reader holds it; the writer keeps it, group 0's (step 3d).
        if !self.keeps() {
            return;
        }
        if let Err(failed) = self.store.keep_configuration(event) {
            tracing::warn!(%failed, "the data configuration was not kept");
        }
    }
}

/// What a want asked, as a decline of it is kept by: its business date, its
/// range, or the latest (contract v19).
/// A chain read's expiration window and fields, checked (contract v28,
/// amended 2026-10-28; rulings 821, 833 and 835 to 838): a window only with
/// `all_series` and never beside `series_keys`, its dates plain and in order;
/// each field a dictionary entry of the row's message, within `bound`.
/// Refused INVALID_ARGUMENT naming the field.
fn targeted(
    data_type: DataType,
    expiration_from: &str,
    expiration_to: &str,
    series_keys: &[Identifier],
    all_series: bool,
    fields: Vec<String>,
    bound: &bounds::Count,
) -> Result<(read::Window, Vec<String>), String> {
    let invalid = |field: &str, words: String| {
        refusal_with_status(RefusalStatus::InvalidArgument, &[field.to_string()], words)
    };
    let window = read::Window {
        from: meridian_domain::date::optional("expiration_from", expiration_from)
            .map_err(|words| invalid("expiration_from", words))?,
        to: meridian_domain::date::optional("expiration_to", expiration_to)
            .map_err(|words| invalid("expiration_to", words))?,
    };
    if window.is_set() {
        if !series_keys.is_empty() {
            return Err(invalid(
                "series_keys",
                "series_keys beside an expiration window: a read names its series one way".into(),
            ));
        }
        if !all_series {
            return Err(invalid(
                "expiration_from",
                "an expiration window is set only with all_series, so a read of an underlying \
                 never receives its chain unasked"
                    .into(),
            ));
        }
        if let (Some(from), Some(to)) = (&window.from, &window.to) {
            if to < from {
                return Err(invalid(
                    "expiration_to",
                    "expiration_to is on or after expiration_from".into(),
                ));
            }
        }
    }
    if !bound.admits(fields.len()) {
        return Err(invalid(
            "fields",
            format!("fields names {}; at most {}", fields.len(), bound.most),
        ));
    }
    let entries = lake::fields_of(data_type.name());
    for (i, field) in fields.iter().enumerate() {
        if !entries.contains(&field.as_str()) {
            return Err(invalid(
                "fields",
                format!(
                    "fields[{i}] {field:?} is no dictionary entry of {}",
                    data_type.name()
                ),
            ));
        }
    }
    Ok((window, fields))
}

/// How long after its last ask a standing want is withdrawn (W10.7): two
/// leases where a sidecar's renewal asked it last, or its dataset's cadence
/// where that is longer (ruling 885); otherwise twice its cadence, at least
/// two minutes, as before.
fn lapses_after(open: &OpenWant) -> i64 {
    if open.renewed_at_ns != 0 && open.renewed_at_ns == open.asked_at_ns {
        open.cadence_ns
            .max(2 * WANT_LEASE_SECONDS.as_nanos() as i64)
    } else {
        open.cadence_ns.max(ASK_AGAIN_NS) * 2
    }
}

/// A want's key (W10.7): what readers' identical asks coalesce by.
fn want_key(ask: &read::Ask) -> WantKey {
    let (date, from, until) = match &ask.when {
        When::BusinessDate(date) => (date.to_string(), 0, 0),
        When::Range { from_ns, until_ns } => (String::new(), *from_ns, *until_ns),
        When::Latest { .. } | When::After(_) => (String::new(), 0, 0),
    };
    let mut kinds = ask.kinds.clone();
    kinds.sort();
    let mut named: Vec<String> = ask.series_keys.iter().map(read::series_named).collect();
    named.sort();
    named.dedup();
    (
        ask.dataset.clone(),
        ask.data_type.name().to_string(),
        kinds,
        ask.interval_ns,
        date,
        from,
        until,
        ask.standing,
        ask.subjects.clone(),
        named,
        ask.all_series,
    )
}

/// A want's expiration window, as its event carries it.
fn parse_window_side(text: &str, at: &str) -> Result<Option<Date>, String> {
    if text.is_empty() {
        return Ok(None);
    }
    Date::parse(text)
        .map(Some)
        .map_err(|_| format!("{at} {text:?} is no plain date"))
}

fn want_window(event: &ObservationsWantedEvent) -> read::Window {
    read::Window {
        from: Date::parse(&event.expiration_from).ok(),
        to: Date::parse(&event.expiration_to).ok(),
    }
}

fn want_asked(event: &ObservationsWantedEvent) -> String {
    let when = if let Ok(date) = Date::parse(&event.business_date) {
        When::BusinessDate(date)
    } else if event.valid_from_ns != 0 || event.valid_until_ns != 0 {
        When::Range {
            from_ns: event.valid_from_ns,
            until_ns: event.valid_until_ns,
        }
    } else {
        When::Latest { at_ns: 0 }
    };
    read::asked(&when)
}

/// A trade held to W10.4 (contract v19): a price naming its asset with an
/// amount, a quantity more than zero, characteristics each in the list and at
/// most sixteen, and an aggressor and eligibilities the enums hold.
fn trade_refused(at: &str, trade: &meridian_domain::v1::Trade) -> Result<(), String> {
    // Contract v29 (ruling 685; W10.4): a trade in yield or spread states it
    // there, its money price unset where the source states none (a
    // when-issued trade before its auction).
    let priced_otherwise = match PriceBasis::try_from(trade.basis) {
        Ok(PriceBasis::Yield) => trade.r#yield.is_some(),
        Ok(PriceBasis::Spread) => trade.spread_bps.is_some(),
        _ => false,
    };
    match trade.price.as_ref() {
        None if priced_otherwise => {}
        None => {
            return Err(format!(
                "{at}.price is required: a trade with no price is refused"
            ))
        }
        Some(price) if price.amount.is_none() => {
            return Err(format!("{at}.price.amount is required"))
        }
        Some(_) => {}
    }
    match trade.quantity.as_ref() {
        None => return Err(format!("{at}.quantity is required, more than zero")),
        Some(quantity) => {
            let exact = meridian_domain::exact::Exact::from_wire(quantity)
                .map_err(|out| format!("{at}.quantity {out}"))?;
            if exact <= meridian_domain::exact::Exact::ZERO {
                return Err(format!("{at}.quantity is more than zero"));
            }
        }
    }
    if let Some(attributes) = trade.attributes.as_ref() {
        if !bounds::TRADE_ATTRIBUTES_CHARACTERISTICS_COUNT.admits(attributes.characteristics.len())
        {
            return Err(format!(
                "{at}.attributes.characteristics names {}; at most 16",
                attributes.characteristics.len()
            ));
        }
        for (j, value) in attributes.characteristics.iter().enumerate() {
            let known =
                TradeCharacteristic::try_from(*value).unwrap_or(TradeCharacteristic::Unspecified);
            if known == TradeCharacteristic::Unspecified {
                return Err(format!(
                    "{at}.attributes.characteristics[{j}] is unspecified: a code that did not \
                     convert travels as reported in unconverted"
                ));
            }
        }
    }
    Ok(())
}

/// A factor held to W10.4 (contract v29, ruling 680; the dictionary): the
/// factor stated, never below zero (above 1 on an accreting Z class); its
/// month YYYYMM; its record and payment dates plain dates where stated; a
/// floater's period coupon never below zero.
fn factor_refused(at: &str, factor: &meridian_domain::v1::Factor) -> Result<(), String> {
    let Some(value) = factor.factor.as_ref() else {
        return Err(format!(
            "{at}.factor is required: the fraction of original face outstanding"
        ));
    };
    let exact = meridian_domain::exact::Exact::from_wire(value)
        .map_err(|out| format!("{at}.factor {out}"))?;
    if exact.is_negative() {
        return Err(format!("{at}.factor is never below zero"));
    }
    let month = factor.factor_month.as_str();
    let month_reads = month.len() == 6
        && month.bytes().all(|b| b.is_ascii_digit())
        && (1..=12).contains(&month[4..].parse::<u32>().unwrap_or(0));
    if !month_reads {
        return Err(format!(
            "{at}.factor_month {month:?} is the agency's factor month, YYYYMM"
        ));
    }
    meridian_domain::date::optional(&format!("{at}.record_date"), &factor.record_date)?;
    meridian_domain::date::optional(&format!("{at}.payment_date"), &factor.payment_date)?;
    if let Some(rate) = factor.coupon_rate.as_ref() {
        let exact = meridian_domain::exact::Exact::from_wire(rate)
            .map_err(|out| format!("{at}.coupon_rate {out}"))?;
        if exact.is_negative() {
            return Err(format!(
                "{at}.coupon_rate is never below zero: the period's annual rate"
            ));
        }
    }
    // Contract v29 (995): the disclosure's weighted average coupon, never
    // below zero; WAM and WALA are whole months by their type.
    if let Some(wac) = factor.wac.as_ref() {
        let exact = meridian_domain::exact::Exact::from_wire(wac)
            .map_err(|out| format!("{at}.wac {out}"))?;
        if exact.is_negative() {
            return Err(format!(
                "{at}.wac is never below zero: the weighted average coupon, percent a year"
            ));
        }
    }
    Ok(())
}

/// A price, a trade or a quote held to W10.4 as contract v29 widens it
/// (ruling 685; the dictionary): a basis the enum names; a yield in yield
/// stated as a quoted yield must be -- its value, convention and kind --
/// wherever one is given; a yield basis stating one, a spread basis its
/// spread and the benchmark it is over; a spread set under no spread basis
/// refused, and a benchmark named only beside a spread or a yield.
fn fixed_income_refused(at: &str, row: &Observation) -> Result<(), String> {
    type Yields<'a> = Vec<(&'static str, Option<&'a meridian_domain::v1::QuotedYield>)>;
    type Spreads<'a> = Vec<(&'static str, Option<&'a meridian_pb::v1::Decimal>)>;
    let (basis, yields, spreads, benchmark): (i32, Yields<'_>, Spreads<'_>, &str) = match row {
        Observation::Price(price) => (
            price.basis,
            vec![("yield", price.r#yield.as_ref())],
            vec![("spread_bps", price.spread_bps.as_ref())],
            &price.benchmark_instrument_id,
        ),
        Observation::Trade(trade) => (
            trade.basis,
            vec![("yield", trade.r#yield.as_ref())],
            vec![("spread_bps", trade.spread_bps.as_ref())],
            &trade.benchmark_instrument_id,
        ),
        Observation::Quote(quote) => (
            quote.basis,
            vec![
                ("bid_yield", quote.bid_yield.as_ref()),
                ("ask_yield", quote.ask_yield.as_ref()),
            ],
            vec![
                ("bid_spread_bps", quote.bid_spread_bps.as_ref()),
                ("ask_spread_bps", quote.ask_spread_bps.as_ref()),
            ],
            &quote.benchmark_instrument_id,
        ),
        _ => return Ok(()),
    };
    let Ok(basis) = PriceBasis::try_from(basis) else {
        return Err(format!(
            "{at}.basis is {basis}: per unit, percent of par, a yield or a spread"
        ));
    };
    for (name, quoted) in &yields {
        if let Some(quoted) = quoted {
            if let Some((field, words)) =
                meridian_domain::conventions::quoted_yield_refused(quoted, &format!("{at}.{name}"))
                    .into_iter()
                    .next()
            {
                return Err(format!("{field}: {words}"));
            }
        }
    }
    for (name, spread) in &spreads {
        if let Some(spread) = spread {
            meridian_domain::exact::Exact::from_wire(spread)
                .map_err(|out| format!("{at}.{name} {out}"))?;
            if basis != PriceBasis::Spread {
                return Err(format!(
                    "{at}.{name} is set only on a row whose basis is spread"
                ));
            }
        }
    }
    let any_yield = yields.iter().any(|(_, quoted)| quoted.is_some());
    let any_spread = spreads.iter().any(|(_, spread)| spread.is_some());
    match basis {
        PriceBasis::Yield if !any_yield => Err(format!(
            "{at}.{}: a row in yield states its yield",
            yields[0].0
        )),
        PriceBasis::Spread if !any_spread => Err(format!(
            "{at}.{}: a row in spread states its spread in basis points",
            spreads[0].0
        )),
        PriceBasis::Spread if benchmark.is_empty() => Err(format!(
            "{at}.benchmark_instrument_id: a spread names the benchmark it is over"
        )),
        _ if !benchmark.is_empty() && !any_spread && !any_yield => Err(format!(
            "{at}.benchmark_instrument_id is named only beside a spread, or a yield stated \
             against it"
        )),
        _ => Ok(()),
    }
}

/// A quote held to W10.4 (contract v19): each side's amount stated, each
/// quantity more than zero, characteristics each in the list and at most
/// four. Its two sides in one asset is checked beside its amounts.
/// An outcome held to W10.4 (contract v23): its determination and stage
/// said, its settlement value set and never negative, its venue's word kept.
/// A statistic held to W10.4 (contract v28, G11): its kind and its value, a
/// count never negative; a source that does not state one records no row,
/// never a zero.
fn statistic_refused(at: &str, statistic: &meridian_domain::v1::Statistic) -> Result<(), String> {
    if StatisticKind::try_from(statistic.kind).unwrap_or(StatisticKind::Unspecified)
        == StatisticKind::Unspecified
    {
        return Err(format!("{at}.kind is unspecified"));
    }
    let Some(value) = statistic.value.as_ref() else {
        return Err(format!(
            "{at}.value is required: contracts, or shares for an equity"
        ));
    };
    let Some(amount) = value.value.as_ref() else {
        return Err(format!("{at}.value.value is required"));
    };
    let exact = meridian_domain::exact::Exact::from_wire(amount)
        .map_err(|out| format!("{at}.value.value {out}"))?;
    if exact < meridian_domain::exact::Exact::ZERO {
        return Err(format!("{at}.value.value is never negative"));
    }
    Ok(())
}

/// A derived value held to W10.4 (contract v28, track B): its series named,
/// its value stated, its rule a definition and version, and the datasets it
/// was derived from.
/// A declared corporate action held to W10.4 (contract v28, the filings
/// slice): its kind stated; a cash dividend's amount per share and each of
/// its four dates, a plain date, as the rule found them -- the plugin never
/// infers one (FDP Q12); the rule named; the filing's accession and form
/// where it names one.
fn corporate_action_refused(
    at: &str,
    action: &meridian_domain::v1::CorporateActionAnnounced,
) -> Result<(), String> {
    let kind =
        CorporateActionKind::try_from(action.kind).unwrap_or(CorporateActionKind::Unspecified);
    if kind == CorporateActionKind::Unspecified {
        return Err(format!("{at}.kind is unspecified"));
    }
    if kind == CorporateActionKind::CashDividend {
        if action
            .amount_per_share
            .as_ref()
            .and_then(|m| m.amount.as_ref())
            .is_none()
        {
            return Err(format!(
                "{at}.amount_per_share is required on a cash dividend, as declared"
            ));
        }
        for (name, date) in [
            ("declared_date", &action.declared_date),
            ("ex_date", &action.ex_date),
            ("record_date", &action.record_date),
            ("payment_date", &action.payment_date),
        ] {
            if date.is_empty() {
                return Err(format!(
                    "{at}.{name} is required: a row is recorded only where the rule finds it"
                ));
            }
            meridian_domain::date::optional(&format!("{at}.{name}"), date)?;
        }
    }
    let rule = action.rule.clone().unwrap_or_default();
    if rule.definition.trim().is_empty() || rule.version < 1 {
        return Err(format!(
            "{at}.rule is required: the definition that found it and its version, from 1"
        ));
    }
    if let Some(filing) = &action.filing {
        if !bounds::FILING_REF_ACCESSION_NUMBER_LENGTH
            .admits(filing.accession_number.chars().count())
            || filing.accession_number.trim().is_empty()
        {
            return Err(format!(
                "{at}.filing.accession_number is 1 to 32 characters"
            ));
        }
        if !bounds::FILING_REF_FORM_LENGTH.admits(filing.form.chars().count())
            || filing.form.trim().is_empty()
        {
            return Err(format!("{at}.filing.form is 1 to 32 characters"));
        }
    }
    Ok(())
}

fn derived_refused(at: &str, value: &meridian_domain::v1::DerivedSeries) -> Result<(), String> {
    if !bounds::DERIVED_SERIES_SERIES_LENGTH.admits(value.series.chars().count()) {
        return Err(format!("{at}.series is 1 to 64 characters"));
    }
    // Contract v29 (638; W10.4): an amount of money in money_value, a
    // Money naming its currency or its cash instrument, value then unset,
    // since a UnitValue never carries a currency; any other in value.
    let unit_value = value.value.as_ref().and_then(|v| v.value.as_ref());
    match (&value.money_value, unit_value) {
        (Some(_), Some(_)) => {
            return Err(format!(
                "{at}.value is unset where money_value carries the amount of money"
            ));
        }
        (Some(money), None) => {
            if money.amount.is_none() {
                return Err(format!("{at}.money_value.amount is required"));
            }
            if money.currency_code.trim().is_empty() && money.instrument_id.trim().is_empty() {
                return Err(format!(
                    "{at}.money_value names its currency_code or its cash instrument_id"
                ));
            }
        }
        (None, None) => {
            return Err(format!(
                "{at}.value is required, with its unit, or money_value for an amount of money"
            ));
        }
        (None, Some(_)) => {}
    }
    let rule = value.rule.clone().unwrap_or_default();
    if rule.definition.trim().is_empty() || rule.version < 1 {
        return Err(format!(
            "{at}.rule is required: the definition it was derived by and its version, from 1"
        ));
    }
    // Contract 28, amended 2026-10-31 (W10.4; ruling 955): a publisher's
    // figure says whose, and may name no input; a value the plugin derived
    // names 1 to 32.
    let published = value.published_by.trim();
    if !bounds::DERIVED_SERIES_PUBLISHED_BY_LENGTH.admits(published.chars().count()) {
        return Err(format!(
            "{at}.published_by is at most 64 characters: whose figure, in words"
        ));
    }
    if !bounds::DERIVED_SERIES_INPUTS_COUNT.admits(value.inputs.len())
        || (published.is_empty() && value.inputs.is_empty())
    {
        return Err(format!(
            "{at}.inputs names {}; 1 to 32, each dataset read, or none on a publisher's \
             figure, which published_by names",
            value.inputs.len()
        ));
    }
    for (i, input) in value.inputs.iter().enumerate() {
        if input.dataset.trim().is_empty() {
            return Err(format!("{at}.inputs[{i}].dataset is required"));
        }
    }
    Ok(())
}

/// A listed series held to W10.4 (contract v28, ruling 561): its template
/// and version named, each field by its path, and no instrument ID, which
/// is the lake's answer on a read.
fn series_refused(at: &str, series: &meridian_domain::v1::ListedSeries) -> Result<(), String> {
    if !series.template_id.starts_with("TPL-") {
        return Err(format!(
            "{at}.template_id {:?} is not a template's TPL- ID",
            series.template_id
        ));
    }
    if series.template_version.trim().is_empty() {
        return Err(format!(
            "{at}.template_version is required: a published version"
        ));
    }
    if !bounds::LISTED_SERIES_FIELDS_COUNT.admits(series.fields.len()) {
        return Err(format!(
            "{at}.fields names {}; 1 to 64",
            series.fields.len()
        ));
    }
    let mut paths = BTreeSet::new();
    for (k, field) in series.fields.iter().enumerate() {
        if field.path.trim().is_empty() {
            return Err(format!("{at}.fields[{k}].path is required"));
        }
        if !paths.insert(field.path.as_str()) {
            return Err(format!(
                "{at}.fields[{k}].path {:?} is named twice",
                field.path
            ));
        }
    }
    if !series.instrument_id.is_empty() {
        return Err(format!(
            "{at}.instrument_id is the lake's answer on a read, never set by a writer"
        ));
    }
    Ok(())
}

/// A rate held to W10.4 (contract v27, the rates slice): its kind, its value
/// with its unit and its convention's compounding stated; a compounded rate
/// names its periods a year; a tenor names its unit and a count; a maturity
/// is a date; a percentile is 1 to 99. Whether a curve point names its tenor
/// or maturity is checked against its subject's type.
fn rate_refused(at: &str, rate: &meridian_domain::v1::Rate) -> Result<(), String> {
    if RateKind::try_from(rate.kind).unwrap_or(RateKind::Unspecified) == RateKind::Unspecified {
        return Err(format!("{at}.kind is unspecified"));
    }
    let Some(value) = rate.value.as_ref() else {
        return Err(format!("{at}.value is required: the rate with its unit"));
    };
    let Some(number) = value.value.as_ref() else {
        return Err(format!("{at}.value.value is required"));
    };
    meridian_domain::exact::Exact::from_wire(number)
        .map_err(|out| format!("{at}.value.value {out}"))?;
    let unit = ValueUnit::try_from(value.unit).unwrap_or(ValueUnit::Unspecified);
    if unit == ValueUnit::Unspecified {
        return Err(format!("{at}.value.unit is unspecified"));
    }
    if unit == ValueUnit::Ucum && value.ucum_code.trim().is_empty() {
        return Err(format!("{at}.value.ucum_code names the physical unit"));
    }
    let Some(convention) = rate.convention.as_ref() else {
        return Err(format!("{at}.convention is required: how the rate accrues"));
    };
    let compounding =
        Compounding::try_from(convention.compounding).unwrap_or(Compounding::Unspecified);
    if compounding == Compounding::Unspecified {
        return Err(format!("{at}.convention.compounding is unspecified"));
    }
    if compounding == Compounding::Compounded && convention.periods_per_year == 0 {
        return Err(format!(
            "{at}.convention.periods_per_year: a compounded rate names its periods a year"
        ));
    }
    if let Some(tenor) = rate.tenor.as_ref() {
        if TenorUnit::try_from(tenor.unit).unwrap_or(TenorUnit::Unspecified)
            == TenorUnit::Unspecified
        {
            return Err(format!("{at}.tenor.unit is unspecified"));
        }
        if tenor.count < 1 {
            return Err(format!("{at}.tenor.count is at least 1"));
        }
    }
    meridian_domain::date::optional(&format!("{at}.maturity_date"), &rate.maturity_date)?;
    for (i, percentile) in rate.percentiles.iter().enumerate() {
        if !(1..=99).contains(&percentile.percentile) {
            return Err(format!("{at}.percentiles[{i}].percentile is 1 to 99"));
        }
        if percentile.value.is_none() {
            return Err(format!("{at}.percentiles[{i}].value is required"));
        }
    }
    Ok(())
}

fn outcome_refused(at: &str, outcome: &meridian_domain::v1::Outcome) -> Result<(), String> {
    use meridian_domain::v1::{OutcomeDetermination, OutcomeStage};
    if OutcomeDetermination::try_from(outcome.determination)
        .unwrap_or(OutcomeDetermination::Unspecified)
        == OutcomeDetermination::Unspecified
    {
        return Err(format!("{at}.determination is unspecified"));
    }
    if OutcomeStage::try_from(outcome.stage).unwrap_or(OutcomeStage::Unspecified)
        == OutcomeStage::Unspecified
    {
        return Err(format!("{at}.stage is unspecified"));
    }
    let Some(value) = outcome.settlement_value.as_ref() else {
        return Err(format!(
            "{at}.settlement_value is required: what one contract settles at, in the payout asset"
        ));
    };
    if let Some(amount) = value.amount.as_ref() {
        let exact = meridian_domain::exact::Exact::from_wire(amount)
            .map_err(|out| format!("{at}.settlement_value.amount {out}"))?;
        if exact.is_negative() {
            return Err(format!("{at}.settlement_value is never negative"));
        }
    }
    if outcome.settled_at_ns < 0 {
        return Err(format!("{at}.settled_at_ns is never negative"));
    }
    if outcome.determination_as_reported.is_none() {
        return Err(format!(
            "{at}.determination_as_reported is required: the venue's own word, as reported"
        ));
    }
    Ok(())
}

fn quote_refused(at: &str, quote: &meridian_domain::v1::Quote) -> Result<(), String> {
    for (name, side) in [("bid", &quote.bid), ("ask", &quote.ask)] {
        if side.as_ref().is_some_and(|money| money.amount.is_none()) {
            return Err(format!("{at}.{name}.amount is required"));
        }
    }
    for (name, quantity) in [
        ("bid_quantity", &quote.bid_quantity),
        ("ask_quantity", &quote.ask_quantity),
    ] {
        if let Some(quantity) = quantity {
            let exact = meridian_domain::exact::Exact::from_wire(quantity)
                .map_err(|out| format!("{at}.{name} {out}"))?;
            if exact <= meridian_domain::exact::Exact::ZERO {
                return Err(format!("{at}.{name} is more than zero"));
            }
        }
    }
    // Contract v29 (ruling 900 R2): a capped size is the bucket's floor,
    // stated in its quantity.
    for (name, capped, quantity) in [
        (
            "bid_size_capped",
            quote.bid_size_capped,
            &quote.bid_quantity,
        ),
        (
            "ask_size_capped",
            quote.ask_size_capped,
            &quote.ask_quantity,
        ),
    ] {
        if capped && quantity.is_none() {
            return Err(format!(
                "{at}.{name}: a bucketed size states the bucket's floor in its quantity"
            ));
        }
    }
    if !bounds::QUOTE_CHARACTERISTICS_COUNT.admits(quote.characteristics.len()) {
        return Err(format!(
            "{at}.characteristics names {}; at most 4",
            quote.characteristics.len()
        ));
    }
    for (j, value) in quote.characteristics.iter().enumerate() {
        let known =
            QuoteCharacteristic::try_from(*value).unwrap_or(QuoteCharacteristic::Unspecified);
        if known == QuoteCharacteristic::Unspecified {
            return Err(format!("{at}.characteristics[{j}] is unspecified"));
        }
    }
    Ok(())
}

/// A read's request: prices', bars', and from contract v19 trades' or
/// quotes'.
#[derive(Debug, Clone)]
pub struct ReadRequest {
    pub data_type: DataType,
    pub subjects: Vec<SubjectRef>,
    pub kinds: Vec<i32>,
    pub interval_ns: i64,
    pub sources: Option<SourceChoice>,
    pub at_ns: i64,
    pub business_date: String,
    pub valid_from_ns: i64,
    pub valid_until_ns: i64,
    pub as_of_ns: i64,
    pub page_size: u32,
    pub cursor: String,
    /// A trades read's catch-up (contract v19): the watermark the reader
    /// last saw.
    pub after: Option<Watermark>,
    /// A rates read's tenors (contract v27); empty for every tenor.
    pub tenors: Vec<meridian_domain::v1::Tenor>,
    /// A rates read's published-time cut-off (contract v27); 0 for none.
    pub published_as_of_ns: i64,
    /// Contract v28 (ruling 561, W10.6): the series asked for by key, and
    /// whether every series of the subjects is; neither, and rows keyed by
    /// a series are left out.
    pub series_keys: Vec<Identifier>,
    pub all_series: bool,
    /// Contract v28 (ListStatistics): a range of business dates, from and
    /// to inclusive, over every version in force; `None` for none.
    pub dates: Option<(Date, Date)>,
    /// Contract v28, amended 2026-10-28 (ruling 821): the expiration window
    /// a chain read's `all_series` is narrowed by, or a listing read's; unset
    /// for none.
    pub window: read::Window,
    /// Contract v28, amended 2026-10-28 (ruling 821): the dictionary entries
    /// of the row's message a read answers; none for every field.
    pub fields: Vec<String>,
}

#[derive(Debug)]
pub struct ReadAnswer {
    pub rows: Vec<Observation>,
    pub unanswered: Vec<Unanswered>,
    pub datasets: Vec<DatasetRef>,
    pub watermark: Watermark,
    pub next_cursor: String,
    /// The recorded-time cut-off the read was answered at, which every page
    /// of it reads at.
    pub as_of_ns: i64,
}

fn cursor(as_of: i64, offset: usize) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!("lake:{as_of}:{offset}"))
}

fn cursor_of(text: &str) -> Result<Option<(i64, usize)>, String> {
    use base64::Engine as _;
    if text.is_empty() {
        return Ok(None);
    }
    let bad = || "cursor: not a cursor this lake gave".to_string();
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(text)
        .map_err(|_| bad())?;
    let said = String::from_utf8(bytes).map_err(|_| bad())?;
    let mut parts = said.split(':');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("lake"), Some(as_of), Some(offset), None) => Ok(Some((
            as_of.parse().map_err(|_| bad())?,
            offset.parse().map_err(|_| bad())?,
        ))),
        _ => Err(bad()),
    }
}

thread_local! {
    /// The read a handler on this thread answered last: its kind, the rows
    /// its whole answer held and the rows its page carried, for the line
    /// [`serve_on`] logs (ruling 798). Each handler runs on one thread
    /// from its start to its answer.
    static READ_NOTED: std::cell::Cell<Option<(DataType, usize, usize)>> =
        const { std::cell::Cell::new(None) };
}

/// Note a read for the line its handler logs.
fn noted_read(kind: DataType, whole: usize, page: usize) {
    READ_NOTED.with(|noted| noted.set(Some((kind, whole, page))));
}

/// What this thread's last read noted for its line, for tests.
#[cfg(test)]
pub(crate) fn last_noted() -> Option<(DataType, usize, usize)> {
    READ_NOTED.with(std::cell::Cell::get)
}

fn serve_on<Req, Rep, F>(
    bus: &Arc<Bus>,
    lake: &Arc<Lake>,
    topic: &'static str,
    types: (&'static str, &'static str),
    handle: F,
) where
    Req: Message + Default,
    Rep: Message,
    F: Fn(&Lake, Req, &Envelope) -> Result<Rep, String> + Send + Sync + 'static,
{
    let (request_type, reply_type) = types;
    let registry = Arc::clone(lake);
    let lake = Arc::clone(lake);
    // A read's line (ruling 798): its topic and kind, the rows its whole
    // answer held and the rows its page carried, the bytes answered and its
    // time; never a row, a subject or who asked.
    let read = topic.contains(".query.");
    let handler: meridian_bus::Handler = Arc::new(move |envelope: Envelope| {
        let started = std::time::Instant::now();
        if read {
            READ_NOTED.with(|noted| noted.set(None));
            crate::hot::noted::begin();
            crate::reader::begin();
            HANDED_ON.with(|handed| handed.set(false));
        }
        let request: Req = decode(&envelope, request_type)?;
        lake.control_as_routed(topic)?;
        let answered = handle(&lake, request, &envelope);
        // A reader's read whose answer depends on the writer's own acts or
        // memory (contract v30, stage B): handed on, unchanged, and answered
        // with the writer's reply; addressed to an owner value, or where no
        // read is handed on, "not the owner", naming the writer (M5 5.3).
        if read && HANDED_ON.with(|handed| handed.replace(false)) {
            let _ = crate::hot::noted::take();
            if let Some(refused) = lake.writers_to_answer(topic) {
                return Err(refused);
            }
            return lake.hand_to_writer(topic, envelope, started);
        }
        if read {
            let noted = READ_NOTED.with(std::cell::Cell::take);
            let (kind, whole, page) = noted
                .map(|(kind, whole, page)| (kind.name(), whole, page))
                .unwrap_or(("", 0, 0));
            let ms = started.elapsed().as_secs_f64() * 1e3;
            // Step 3a: whether memory answered the rows it read, and which
            // layer (the hot layer), beside 812's fields.
            let (from_memory, layer) = crate::hot::noted::take();
            match &answered {
                Ok(reply) => tracing::info!(
                    topic,
                    kind,
                    rows = page,
                    of = whole,
                    bytes = reply.encoded_len(),
                    ms = format!("{ms:.1}"),
                    from_memory,
                    layer,
                    "a read answered"
                ),
                Err(_) => tracing::info!(topic, kind, ms = format!("{ms:.1}"), "a read refused"),
            }
        }
        let reply = answered?;
        Ok((reply_type.to_string(), reply.encode_to_vec()))
    });
    if read {
        registry
            .read_handlers
            .write()
            .expect("read handlers poisoned")
            .insert(topic, Arc::clone(&handler));
    }
    bus.serve(topic, move |envelope| handler(envelope));
}

thread_local! {
    /// Set by a reader member's read whose answer depends on the writer's
    /// own acts or memory: the read is handed on to the writer.
    static HANDED_ON: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// What a reader member's read answers where the writer must answer it
/// ([`READ_FROM_WRITER`]): the read is marked as the writer's, and these
/// words are never the caller's.
///
/// Every such read is the control partition's writer's, whatever datasets it
/// names: a want is recorded there, and what is served for one, a source's
/// decline and a dataset's liveness are in that writer's memory alone.
fn to_the_writer() -> String {
    HANDED_ON.with(|handed| handed.set(true));
    "handed on to the lake's writer".to_string()
}

/// What a read handed to the writer leaves of its caller's deadline for its
/// answer's way back from the writer through this member.
const HANDED_BACK: Duration = Duration::from_millis(250);

impl Lake {
    /// A reader member's read of `topic` handed on, unchanged, to the writer
    /// on [`READ_FROM_WRITER`], and the writer's reply answered with: its
    /// rows, or its refusal word for word. A writer that does not answer --
    /// none serving, mid-failover, or past the caller's deadline -- is
    /// refused UNAVAILABLE, which the caller may ask again.
    fn hand_to_writer(
        &self,
        topic: &'static str,
        envelope: Envelope,
        started: std::time::Instant,
    ) -> meridian_bus::HandlerReply {
        let unavailable = |why: String| {
            refusal_with_status(
                RefusalStatus::Unavailable,
                &[],
                format!("{topic} is the lake writer's to answer, and {why}; ask again"),
            )
        };
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| unavailable("this member has no runtime to hand it on".into()))?;
        // What the caller's deadline leaves, less the answer's way back.
        let timeout = meridian_bus::read_after::deadline().map(|deadline| {
            deadline
                .saturating_duration_since(std::time::Instant::now())
                .saturating_sub(HANDED_BACK)
        });
        if timeout.is_some_and(|left| left.is_zero()) {
            return Err(unavailable(
                "the caller's deadline left no time to ask it".into(),
            ));
        }
        let answered = handle.block_on(self.bus.hand_on(READ_FROM_WRITER, envelope, timeout));
        let ms = format!("{:.1}", started.elapsed().as_secs_f64() * 1e3);
        match answered {
            Ok(reply) => {
                tracing::info!(topic, ms, "a read handed to the writer: answered by it");
                Ok(reply)
            }
            Err(meridian_bus::BusError::HandlerFailed { detail, .. }) => {
                tracing::info!(topic, ms, "a read handed to the writer: refused by it");
                Err(detail)
            }
            Err(failed) => {
                tracing::warn!(topic, ms, %failed, "a read handed to the writer: not answered");
                Err(unavailable(format!("it did not answer ({failed})")))
            }
        }
    }

    /// A read a reader member handed on ([`READ_FROM_WRITER`]): answered by
    /// the public read's own handler, its topic the one it was asked on,
    /// held to its `read_after` as every read is. Served by the writer alone.
    fn answer_handed_on(&self, envelope: Envelope) -> meridian_bus::HandlerReply {
        let topic = envelope
            .meta
            .as_ref()
            .map(|meta| meta.topic.clone())
            .unwrap_or_default();
        let handler = self
            .read_handlers
            .read()
            .expect("read handlers poisoned")
            .get(topic.as_str())
            .cloned()
            .ok_or_else(|| format!("{topic:?} is no lake read: only a lake read is handed on"))?;
        match envelope
            .meta
            .as_ref()
            .and_then(|meta| meta.read_after.clone())
        {
            Some(asked) => self
                .bus
                .reads_after()
                .answer(&topic, &asked, || handler(envelope)),
            None => handler(envelope),
        }
    }
}

/// Register every handler, and subscribe to every event the lake hears,
/// before returning; the loops consuming them are spawned.
pub fn serve(bus: Arc<Bus>, store: Arc<dyn Store>, clock: Arc<dyn Clock>) -> Arc<Lake> {
    serve_grouped(bus, store, clock, meridian_changes::groups::Groups::one())
}

/// [`serve`], for writer group `groups` of the lake's (step 3d; section 6.7):
/// with several groups, each write's datasets of another group handed to
/// it. A group past the first serves its writes and the change log alone
/// (the member's bus serves only those); group 0 does the lake's own work.
pub fn serve_grouped(
    bus: Arc<Bus>,
    store: Arc<dyn Store>,
    clock: Arc<dyn Clock>,
    groups: meridian_changes::groups::Groups,
) -> Arc<Lake> {
    // Lake::new reads the configuration last heard from the store, which
    // blocks: off the runtime's own threads.
    let lake = tokio::task::block_in_place(|| {
        let lake = Lake::grouped(Arc::clone(&bus), store, clock, groups);
        // Each dataset's group as it starts, where it changed: the count
        // raised, or lowered back to one.
        if lake.keeps() {
            lake.assign();
        }
        lake
    });
    // The change log, asked a page at a time by the lake's own members and
    // the analytics component (step 3a; topics.md, "Component topics").
    meridian_changes::serve(&bus, "lake", Arc::new(LakeLog(Arc::clone(&lake.store))));
    // Its reads held to their `read_after` by the heads of the datasets it
    // names, each where the store keeps it (contract v30, stage B; M2 6.2).
    let (heads, every) = (Arc::clone(&lake.store), Arc::clone(&lake.store));
    bus.reads_after().keep(
        "lake",
        Arc::new(meridian_bus::read_after::HeadsOf {
            of: move |partitions: &[String]| {
                heads
                    .heads_of(&crate::range::datasets_of(partitions))
                    .map(met_by_children)
                    .map_err(|failed| failed.to_string())
            },
            all: move || {
                let heads = every.heads().map(met_by_children);
                heads.map_err(|failed| failed.to_string())
            },
        }),
    );
    serve_on(
        &bus,
        &lake,
        RECORD_PRICES,
        (
            "meridian.v1.RecordPricesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordPricesRequest, envelope| {
            lake.record(
                "prices",
                request
                    .prices
                    .into_iter()
                    .map(|row| Observation::Price(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        RECORD_BARS,
        (
            "meridian.v1.RecordBarsRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordBarsRequest, envelope| {
            lake.record(
                "bars",
                request
                    .bars
                    .into_iter()
                    .map(|row| Observation::Bar(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        RECORD_TRADES,
        (
            "meridian.v1.RecordTradesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordTradesRequest, envelope| {
            lake.record(
                "trades",
                request
                    .trades
                    .into_iter()
                    .map(|row| Observation::Trade(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        RECORD_QUOTES,
        (
            "meridian.v1.RecordQuotesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordQuotesRequest, envelope| {
            lake.record(
                "quotes",
                request
                    .quotes
                    .into_iter()
                    .map(|row| Observation::Quote(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        RECORD_OUTCOMES,
        (
            "meridian.v1.RecordOutcomesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordOutcomesRequest, envelope| {
            lake.record(
                "outcomes",
                request
                    .outcomes
                    .into_iter()
                    .map(|row| Observation::Outcome(Box::new(row)))
                    .collect(),
                "",
                envelope,
            )
        },
    );
    // Contract v27, the rates slice (W10.4).
    serve_on(
        &bus,
        &lake,
        RECORD_RATES,
        (
            "meridian.v1.RecordRatesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordRatesRequest, envelope| {
            lake.record(
                "rates",
                request
                    .rates
                    .into_iter()
                    .map(|row| Observation::Rate(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    // Contract v28, listed options and futures (W10.4, W10.6; ruling 561).
    serve_on(
        &bus,
        &lake,
        RECORD_SERIES,
        (
            "meridian.v1.RecordSeriesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordSeriesRequest, envelope| {
            lake.record(
                "series",
                request
                    .series
                    .into_iter()
                    .map(Observation::Series)
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_SERIES,
        (
            "meridian.v1.ListSeriesRequest",
            "meridian.v1.ListSeriesReply",
        ),
        |lake, request: ListSeriesRequest, envelope| lake.list_series(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        LIST_EXPIRATIONS,
        (
            "meridian.v1.ListExpirationsRequest",
            "meridian.v1.ListExpirationsReply",
        ),
        |lake, request: ListExpirationsRequest, envelope| lake.list_expirations(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        RECORD_STATISTICS,
        (
            "meridian.v1.RecordStatisticsRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordStatisticsRequest, envelope| {
            lake.record(
                "statistics",
                request
                    .statistics
                    .into_iter()
                    .map(Observation::Statistic)
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_STATISTICS,
        (
            "meridian.v1.ListStatisticsRequest",
            "meridian.v1.ListStatisticsReply",
        ),
        |lake, request: ListStatisticsRequest, envelope| lake.list_statistics(request, envelope),
    );
    // Contract v28, the filings slice (W10.4 to W10.6): declared corporate
    // actions, published unconflated and read by subject, kind and date.
    serve_on(
        &bus,
        &lake,
        RECORD_CORPORATE_ACTIONS,
        (
            "meridian.v1.RecordCorporateActionsRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordCorporateActionsRequest, envelope| {
            lake.record(
                "actions",
                request
                    .actions
                    .into_iter()
                    .map(|row| Observation::CorporateAction(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_CORPORATE_ACTIONS,
        (
            "meridian.v1.ListCorporateActionsRequest",
            "meridian.v1.ListCorporateActionsReply",
        ),
        |lake, request: ListCorporateActionsRequest, envelope| {
            lake.list_corporate_actions(request, envelope)
        },
    );
    filings::serve(&bus, &lake);
    // Contract v29 (ruling 680; W10.4 to W10.6): a pool's or a class's
    // factor, published unconflated and read by subject and payment date.
    serve_on(
        &bus,
        &lake,
        RECORD_FACTORS,
        (
            "meridian.v1.RecordFactorsRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: meridian_domain::v1::RecordFactorsRequest, envelope| {
            lake.record(
                "factors",
                request
                    .factors
                    .into_iter()
                    .map(|row| Observation::Factor(Box::new(row)))
                    .collect(),
                &request.want_id,
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_FACTORS,
        (
            "meridian.v1.ListFactorsRequest",
            "meridian.v1.ListFactorsReply",
        ),
        |lake, request: meridian_domain::v1::ListFactorsRequest, envelope| {
            lake.list_factors(request, envelope)
        },
    );
    // Contract v28, track B (W10.4, W10.6, W12.8): a signal plugin's
    // derived series and saved scenarios.
    serve_on(
        &bus,
        &lake,
        RECORD_DERIVED_SERIES,
        (
            "meridian.v1.RecordDerivedSeriesRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: meridian_domain::v1::RecordDerivedSeriesRequest, envelope| {
            lake.record(
                "values",
                request
                    .values
                    .into_iter()
                    .map(|row| Observation::Derived(Box::new(row)))
                    .collect(),
                "",
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_DERIVED_SERIES,
        (
            "meridian.v1.ListDerivedSeriesRequest",
            "meridian.v1.ListDerivedSeriesReply",
        ),
        |lake, request: meridian_domain::v1::ListDerivedSeriesRequest, envelope| {
            lake.list_derived_series(request, envelope)
        },
    );
    serve_on(
        &bus,
        &lake,
        RECORD_SCENARIOS,
        (
            "meridian.v1.RecordScenariosRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: meridian_domain::v1::RecordScenariosRequest, envelope| {
            lake.record(
                "scenarios",
                request
                    .scenarios
                    .into_iter()
                    .map(Observation::Scenario)
                    .collect(),
                "",
                envelope,
            )
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_SCENARIOS,
        (
            "meridian.v1.ListScenariosRequest",
            "meridian.v1.ListScenariosReply",
        ),
        |lake, request: meridian_domain::v1::ListScenariosRequest, envelope| {
            lake.list_scenarios(request, envelope)
        },
    );
    // Contract v27 (W10.4; ruling 418): a dataset's liveness.
    serve_on(
        &bus,
        &lake,
        RECORD_LIVENESS,
        (
            "meridian.v1.RecordLivenessRequest",
            "meridian.v1.RecordLivenessReply",
        ),
        |lake, request: meridian_domain::v1::RecordLivenessRequest, envelope| {
            lake.record_liveness(request, envelope)
        },
    );
    // Contract v27, the rates slice (W10.6): read as prices are, narrowed
    // by kind and tenor, and optionally as the source had published them.
    serve_on(
        &bus,
        &lake,
        RECORD_QUALITY_ASSESSMENTS,
        (
            "meridian.v1.RecordQualityAssessmentsRequest",
            "meridian.v1.RecordQualityAssessmentsReply",
        ),
        |lake, request: RecordQualityAssessmentsRequest, envelope| {
            lake.record_quality_assessments(request, envelope)
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_RATES,
        ("meridian.v1.ListRatesRequest", "meridian.v1.ListRatesReply"),
        |lake, request: ListRatesRequest, envelope| lake.list_rates(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        RECORD_EXECUTION_COSTS,
        (
            "meridian.v1.RecordExecutionCostsRequest",
            "meridian.v1.RecordObservationsReply",
        ),
        |lake, request: RecordExecutionCostsRequest, envelope| {
            lake.record_execution_costs(request, envelope)
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_EXECUTION_COSTS,
        (
            "meridian.v1.ListExecutionCostsRequest",
            "meridian.v1.ListExecutionCostsReply",
        ),
        |lake, request: ListExecutionCostsRequest, envelope| {
            lake.list_execution_costs(request, envelope)
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_OUTCOMES,
        (
            "meridian.v1.ListOutcomesRequest",
            "meridian.v1.ListOutcomesReply",
        ),
        |lake, request: ListOutcomesRequest, envelope| lake.list_outcomes(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        LIST_TRADES,
        (
            "meridian.v1.ListTradesRequest",
            "meridian.v1.ListTradesReply",
        ),
        |lake, request: ListTradesRequest, envelope| {
            // Contract v20 (W10.6): a data plugin's own last trades, for the
            // restart's backfill.
            if request.latest_recorded {
                return lake.latest_recorded(&request, envelope);
            }
            // Contract v28, amended 2026-10-28 (ruling 821): its window and
            // fields.
            let (window, fields) = targeted(
                DataType::Trade,
                &request.expiration_from,
                &request.expiration_to,
                &request.series_keys,
                request.all_series,
                request.fields,
                &bounds::LIST_TRADES_REQUEST_FIELDS_COUNT,
            )?;
            let answer = lake.read(
                ReadRequest {
                    data_type: DataType::Trade,
                    subjects: request.subjects,
                    kinds: Vec::new(),
                    interval_ns: 0,
                    sources: request.sources,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: request.valid_from_ns,
                    valid_until_ns: request.valid_until_ns,
                    as_of_ns: request.as_of_ns,
                    page_size: request.page_size,
                    cursor: request.cursor,
                    after: request.after_watermark,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    // Contract v28 (W10.6): a chain's trades, asked for.
                    series_keys: request.series_keys,
                    all_series: request.all_series,
                    dates: None,
                    window,
                    fields,
                },
                envelope,
            )?;
            Ok(ListTradesReply {
                trades: answer
                    .rows
                    .into_iter()
                    .filter_map(|r| match r {
                        Observation::Trade(t) => Some(*t),
                        _ => None,
                    })
                    .collect(),
                unanswered: answer.unanswered,
                datasets: answer.datasets,
                watermark: Some(answer.watermark),
                next_cursor: answer.next_cursor,
            })
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_QUOTES,
        (
            "meridian.v1.ListQuotesRequest",
            "meridian.v1.ListQuotesReply",
        ),
        |lake, request: ListQuotesRequest, envelope| {
            // Contract v28, amended 2026-10-28 (ruling 821): its window and
            // fields.
            let (window, fields) = targeted(
                DataType::Quote,
                &request.expiration_from,
                &request.expiration_to,
                &request.series_keys,
                request.all_series,
                request.fields,
                &bounds::LIST_QUOTES_REQUEST_FIELDS_COUNT,
            )?;
            let answer = lake.read(
                ReadRequest {
                    data_type: DataType::Quote,
                    subjects: request.subjects,
                    kinds: Vec::new(),
                    interval_ns: 0,
                    sources: request.sources,
                    at_ns: request.at_ns,
                    business_date: String::new(),
                    valid_from_ns: request.valid_from_ns,
                    valid_until_ns: request.valid_until_ns,
                    as_of_ns: request.as_of_ns,
                    page_size: request.page_size,
                    cursor: request.cursor,
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    // Contract v28 (W10.6): a chain's quotes, asked for.
                    series_keys: request.series_keys,
                    all_series: request.all_series,
                    dates: None,
                    window,
                    fields,
                },
                envelope,
            )?;
            Ok(ListQuotesReply {
                quotes: answer
                    .rows
                    .into_iter()
                    .filter_map(|r| match r {
                        Observation::Quote(q) => Some(*q),
                        _ => None,
                    })
                    .collect(),
                unanswered: answer.unanswered,
                datasets: answer.datasets,
                watermark: Some(answer.watermark),
                next_cursor: answer.next_cursor,
            })
        },
    );
    serve_on(
        &bus,
        &lake,
        QUERY_LAKE,
        ("meridian.v1.QueryLakeRequest", "meridian.v1.QueryLakeReply"),
        |lake, request: meridian_domain::v1::QueryLakeRequest, envelope| {
            lake.query_lake(request, envelope)
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_PRICES,
        (
            "meridian.v1.ListPricesRequest",
            "meridian.v1.ListPricesReply",
        ),
        |lake, request: ListPricesRequest, envelope| {
            let answer = lake.read(
                ReadRequest {
                    data_type: DataType::Price,
                    subjects: request.subjects,
                    kinds: request.kinds,
                    interval_ns: 0,
                    sources: request.sources,
                    at_ns: request.at_ns,
                    business_date: request.business_date,
                    valid_from_ns: request.valid_from_ns,
                    valid_until_ns: request.valid_until_ns,
                    as_of_ns: request.as_of_ns,
                    page_size: request.page_size,
                    cursor: request.cursor,
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    series_keys: Vec::new(),
                    all_series: false,
                    dates: None,
                    window: Default::default(),
                    fields: Vec::new(),
                },
                envelope,
            )?;
            Ok(ListPricesReply {
                prices: answer
                    .rows
                    .into_iter()
                    .filter_map(|r| match r {
                        Observation::Price(p) => Some(*p),
                        _ => None,
                    })
                    .collect(),
                unanswered: answer.unanswered,
                datasets: answer.datasets,
                watermark: Some(answer.watermark),
                next_cursor: answer.next_cursor,
            })
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_BARS,
        ("meridian.v1.ListBarsRequest", "meridian.v1.ListBarsReply"),
        |lake, request: ListBarsRequest, envelope| {
            let answer = lake.read(
                ReadRequest {
                    data_type: DataType::Bar,
                    subjects: request.subjects,
                    kinds: Vec::new(),
                    interval_ns: request.interval_ns,
                    sources: request.sources,
                    at_ns: request.at_ns,
                    business_date: request.business_date,
                    valid_from_ns: request.valid_from_ns,
                    valid_until_ns: request.valid_until_ns,
                    as_of_ns: request.as_of_ns,
                    page_size: request.page_size,
                    cursor: request.cursor,
                    after: None,
                    tenors: Vec::new(),
                    published_as_of_ns: 0,
                    series_keys: Vec::new(),
                    all_series: false,
                    dates: None,
                    window: Default::default(),
                    fields: Vec::new(),
                },
                envelope,
            )?;
            Ok(ListBarsReply {
                bars: answer
                    .rows
                    .into_iter()
                    .filter_map(|r| match r {
                        Observation::Bar(b) => Some(*b),
                        _ => None,
                    })
                    .collect(),
                unanswered: answer.unanswered,
                datasets: answer.datasets,
                watermark: Some(answer.watermark),
                next_cursor: answer.next_cursor,
            })
        },
    );
    serve_on(
        &bus,
        &lake,
        LIST_DATASETS,
        (
            "meridian.v1.ListDatasetsRequest",
            "meridian.v1.ListDatasetsReply",
        ),
        |lake, _: ListDatasetsRequest, envelope| lake.list_datasets(envelope),
    );
    serve_on(
        &bus,
        &lake,
        SPLIT_PARTITION,
        (
            "meridian.v1.SplitPartitionRequest",
            "meridian.v1.SplitPartitionReply",
        ),
        |lake, request: meridian_domain::v1::SplitPartitionRequest, envelope| {
            lake.split_partition(request, envelope)
        },
    );
    // A sidecar's take of a shard (step 3d, checkpoint 5, item 32): the
    // control writer's, which raises the shard's epoch in every group. The
    // take answered first, and its instance's standing wants delivered
    // again after, on their own thread (ruling 184; review c5z F3).
    {
        let resending = Arc::clone(&lake);
        serve_on(
            &bus,
            &lake,
            TAKE_SHARD,
            ("meridian.v1.TakeShardRequest", "meridian.v1.TakeShardReply"),
            move |lake, request: meridian_domain::v1::TakeShardRequest, envelope| {
                let took = lake.take_shard(request, envelope)?;
                let answered_at_ns = lake.clock.now_ns();
                let resending = Arc::clone(&resending);
                let instance = took.instance.clone();
                if let Err(failed) = std::thread::Builder::new()
                    .name("lake-take-resend".into())
                    .spawn(move || resending.deliver_standing_again(&instance, answered_at_ns))
                {
                    tracing::warn!(
                        %failed,
                        "a take's standing wants were not delivered again: the sweep's redelivery serves"
                    );
                }
                Ok(meridian_domain::v1::TakeShardReply {
                    epoch: took.epoch,
                    generation: 0,
                })
            },
        );
    }
    // This writer group's raise of a shard's epoch, which the control
    // writer asks of every group before it answers a take.
    {
        use meridian_changes::shard_fence::{raise_owner, raise_topic};
        let raising = Arc::clone(&lake);
        let owner = raise_owner(lake.groups.mine());
        bus.serve_for(&raise_topic("lake"), &owner, move |envelope| {
            let took: meridian_domain::v1::ShardTookOver =
                decode(&envelope, "meridian.v1.ShardTookOver")?;
            let raised = raising.raise_shard(took)?;
            Ok((
                "meridian.v1.TakeShardReply".to_string(),
                raised.encode_to_vec(),
            ))
        });
    }
    serve_on(
        &bus,
        &lake,
        SET_SOURCE_PRIORITY,
        (
            "meridian.v1.SetSourcePriorityRequest",
            "meridian.v1.SourcePriority",
        ),
        |lake, request: SetSourcePriorityRequest, envelope| lake.set_priority(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        LIST_SOURCE_PRIORITIES,
        (
            "meridian.v1.ListSourcePrioritiesRequest",
            "meridian.v1.ListSourcePrioritiesReply",
        ),
        |lake, _: ListSourcePrioritiesRequest, envelope| lake.list_priorities(envelope),
    );
    // Contract v30 (W10.6; the resilience spec's section 8): the switches of
    // the default reads' sources, for a deployment admin.
    serve_on(
        &bus,
        &lake,
        LIST_SOURCE_SWITCHES,
        (
            "meridian.v1.ListSourceSwitchesRequest",
            "meridian.v1.ListSourceSwitchesReply",
        ),
        |lake, request: meridian_domain::v1::ListSourceSwitchesRequest, _| {
            lake.list_source_switches(request)
        },
    );
    // Contract v30 (W10.14): the gaps the write-ahead stream left, each in
    // its latest state, for a deployment admin.
    serve_on(
        &bus,
        &lake,
        LIST_DATASET_GAPS,
        (
            "meridian.v1.ListDatasetGapsRequest",
            "meridian.v1.ListDatasetGapsReply",
        ),
        |lake, request: meridian_domain::v1::ListDatasetGapsRequest, _| {
            lake.list_dataset_gaps(request)
        },
    );
    serve_on(
        &bus,
        &lake,
        DECLINE_WANT,
        (
            "meridian.v1.DeclineWantRequest",
            "meridian.v1.DeclineWantReply",
        ),
        |lake, request: DeclineWantRequest, envelope| lake.decline(request, envelope),
    );
    serve_on(
        &bus,
        &lake,
        RENEW_WANTS,
        (
            "meridian.v1.RenewWantsRequest",
            "meridian.v1.RenewWantsReply",
        ),
        |lake, request: RenewWantsRequest, envelope| lake.renew_wants(request, envelope),
    );
    for operation in NOT_SERVED {
        bus.serve_not_yet(operation);
    }

    // A reader member's reads that depend on this writer's acts or memory,
    // handed on (contract v30, stage B). A reader serves reads alone, so it
    // never serves this.
    {
        let lake = Arc::clone(&lake);
        bus.serve(READ_FROM_WRITER, move |envelope| {
            lake.answer_handed_on(envelope)
        });
    }

    // Heard, subscribed before this returns.
    let mut configuration = bus.subscribe_every(ENTITLEMENTS_CHANGED);
    let mut replaced = bus.subscribe_every(INSTRUMENT_REPLACED);
    let mut instrument_missing = bus.subscribe_every(INSTRUMENT_MISSING);
    let mut venue_missing = bus.subscribe_every(VENUE_MISSING);
    let mut calendar_applied = bus.subscribe_every(CALENDAR_APPLIED);
    let hearing = Arc::clone(&lake);
    tokio::spawn(async move {
        loop {
            let heard = tokio::select! {
                Some(d) = configuration.recv() => d,
                Some(d) = replaced.recv() => d,
                Some(d) = instrument_missing.recv() => d,
                Some(d) = venue_missing.recv() => d,
                Some(d) = calendar_applied.recv() => d,
                else => return,
            };
            let lake = Arc::clone(&hearing);
            let _ = tokio::task::spawn_blocking(move || lake.hear(heard.envelope)).await;
        }
    });
    let sweeping = Arc::clone(&lake);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(SWEEP_EVERY);
        loop {
            every.tick().await;
            let lake = Arc::clone(&sweeping);
            let _ = tokio::task::spawn_blocking(move || {
                if lake.keeps() {
                    lake.sweep_wants();
                    if lake.groups.several() {
                        lake.assign();
                    }
                }
                lake.return_freed();
            })
            .await;
        }
    });
    let counting = Arc::clone(&lake);
    tokio::spawn(async move {
        let mut every = tokio::time::interval(TRADES_LOGGED_EVERY);
        every.tick().await;
        loop {
            every.tick().await;
            counting.log_trades_recorded(TRADES_LOGGED_EVERY);
        }
    });
    let keeping = Arc::clone(&lake);
    tokio::spawn(async move {
        if keeping.reads_only {
            return;
        }
        let mut every = tokio::time::interval(RETENTION_EVERY);
        loop {
            every.tick().await;
            let lake = Arc::clone(&keeping);
            let _ = tokio::task::spawn_blocking(move || lake.apply_retention()).await;
        }
    });
    lake
}

impl Lake {
    /// One event heard.
    pub fn hear(&self, envelope: Envelope) {
        let now = self.clock.now_ns();
        match envelope.payload_type.as_str() {
            "meridian.v1.EntitlementsChangedEvent" => {
                match EntitlementsChangedEvent::decode(&envelope.payload[..]) {
                    Ok(event) => self.configured(&event),
                    Err(failed) => tracing::warn!(%failed, "the data configuration did not read"),
                }
            }
            "meridian.v1.InstrumentReplacedEvent" => {
                if let Ok(event) = InstrumentReplacedEvent::decode(&envelope.payload[..]) {
                    let record = event.instrument.unwrap_or_default();
                    let said = (record.asset_class, record.instrument_type);
                    let stays = record.instrument_id;
                    if !event.replaced_instrument_id.is_empty() && !stays.is_empty() {
                        // A reader holds what it heard; the writer keeps it,
                        // group 0's (step 3d).
                        // INTERIM(v32): a replacement heard while database 0 does not answer is warned of here and never kept, so a key first recorded under the replaced record and restated under the one that stays goes by its new subject's hash, to another range, and reads follow no alias; ended by rows PR 1c
                        if self.keeps() {
                            if let Err(failed) =
                                self.store
                                    .keep_alias(&event.replaced_instrument_id, &stays, now)
                            {
                                tracing::warn!(%failed, "a replacement was not kept");
                            }
                            self.publish_control();
                        }
                        self.unsettled
                            .lock()
                            .expect("unsettled poisoned")
                            .remove(&stays);
                        self.held.lock().expect("held poisoned").insert(stays, said);
                    }
                }
            }
            // Counted and re-checked by the writer alone (a reader keeps
            // nothing).
            "meridian.v1.MissingInstrumentDetectedEvent"
            | "meridian.v1.MissingVenueDetectedEvent"
            | "meridian.v1.CalendarAppliedEvent"
                if !self.keeps() => {}
            "meridian.v1.MissingInstrumentDetectedEvent" => {
                if let Ok(event) = MissingInstrumentDetectedEvent::decode(&envelope.payload[..]) {
                    self.miss(&event.publisher_instance_id, now);
                }
            }
            "meridian.v1.MissingVenueDetectedEvent" => {
                if let Ok(event) = MissingVenueDetectedEvent::decode(&envelope.payload[..]) {
                    self.miss(&event.publisher_instance_id, now);
                }
            }
            "meridian.v1.CalendarAppliedEvent" => {
                match meridian_domain::v1::CalendarAppliedEvent::decode(&envelope.payload[..]) {
                    Ok(event) => self.recheck(&event),
                    Err(failed) => tracing::warn!(%failed, "a calendar applied did not read"),
                }
            }
            _ => {}
        }
    }

    fn miss(&self, instance: &str, now: i64) {
        if instance.is_empty() {
            return;
        }
        if let Err(failed) = self.store.count_miss(instance, now) {
            tracing::warn!(%failed, "a miss was not counted");
        }
    }

    /// Trades recorded over the window just ended, per second: what the
    /// `lake_trades_recorded_per_second` band reads (contract v19, the plan's
    /// Q40). Answers what it logged.
    pub fn log_trades_recorded(&self, window: Duration) -> f64 {
        let trades = self
            .trades_recorded
            .swap(0, std::sync::atomic::Ordering::Relaxed);
        let per_second = trades as f64 / window.as_secs_f64().max(1.0);
        tracing::info!(
            lake_trades_recorded_per_second = per_second,
            trades,
            "trades recorded this minute"
        );
        per_second
    }

    /// Rows in force per dataset -- its row keys, each at its version in
    /// force -- from the catalogue's figure: what the `lake_rows_per_dataset`
    /// band reads, on retention's timer. Not every version kept, which only
    /// reading every month of every dataset counts (v31a.17, the lake's
    /// lock budget: that read was the first refused on dev).
    pub fn rows_per_dataset(&self) -> BTreeMap<String, u64> {
        self.store.rows_in_force().unwrap_or_default()
    }

    /// The business date a moment falls on in UTC: a convenience for a
    /// caller's want of today's close.
    pub fn today(&self) -> Date {
        Date::of_utc_instant(self.clock.now_ns())
    }
}

/// A write's parts for one writer group: each dataset's rows.
type Parts = Vec<(String, Vec<Observation>)>;
