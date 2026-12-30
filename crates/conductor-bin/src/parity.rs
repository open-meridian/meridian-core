//! Parity: the bus's generated tables against the hand code that still
//! decides (pass 1 of the contract registry).
//!
//! The routing closures and the stores' checks of a stamped field keep
//! deciding until the bus routes by the tables; these tests hold each
//! against what `meridian_bus::bus_tables` gives, so the two stay in step.
//! Each place pass 1 has a line is named in the test that covers it.

mod core_only;

use std::collections::BTreeSet;

use meridian_bus::bus_tables::{REQUESTS, STAMPED};
use meridian_bus::Envelope;
use meridian_changes::groups::Groups;
use meridian_domain::v1;
use prost::Message;

/// A request whose first field is the account `ACC-1`: what the book's
/// ownership pre-check reads of a command naming its account there.
const ACCOUNT_FIRST: &[u8] = b"\x0a\x05ACC-1";

/// `text` with every space, tab and line break taken out, so a citation
/// holds across a reformatting.
fn squeezed(text: &str) -> String {
    text.chars().filter(|c| !c.is_whitespace()).collect()
}

/// Whether `file` holds `needle`, apart from whitespace.
fn holds(file: &str, needle: &str) -> bool {
    squeezed(file).contains(&squeezed(needle))
}

/// A lake write of request `name`, one row in each of `datasets`,
/// answering the want `want` where its request carries one; none for a
/// request that is no lake write of rows.
fn lake_write(name: &str, datasets: &[&str], want: &str) -> Option<Envelope> {
    let meta = |dataset: &str| {
        Some(v1::ObservationMeta {
            source: Some(v1::Source {
                dataset: dataset.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        })
    };
    macro_rules! rows {
        ($request:ident, $field:ident, $row:ident $(, $want:ident)?) => {
            v1::$request {
                $field: datasets
                    .iter()
                    .map(|dataset| v1::$row {
                        meta: meta(dataset),
                        ..Default::default()
                    })
                    .collect(),
                $($want: want.to_string(),)?
            }
            .encode_to_vec()
        };
    }
    let payload = match name {
        "RecordPrices" => rows!(RecordPricesRequest, prices, Price, want_id),
        "RecordBars" => rows!(RecordBarsRequest, bars, Bar, want_id),
        "RecordTrades" => rows!(RecordTradesRequest, trades, Trade, want_id),
        "RecordQuotes" => rows!(RecordQuotesRequest, quotes, Quote, want_id),
        "RecordOutcomes" => rows!(RecordOutcomesRequest, outcomes, Outcome),
        "RecordRates" => rows!(RecordRatesRequest, rates, Rate, want_id),
        "RecordStatistics" => rows!(RecordStatisticsRequest, statistics, Statistic, want_id),
        "RecordSeries" => rows!(RecordSeriesRequest, series, ListedSeries, want_id),
        "RecordDerivedSeries" => rows!(RecordDerivedSeriesRequest, values, DerivedSeries),
        "RecordScenarios" => rows!(RecordScenariosRequest, scenarios, SavedScenario),
        "RecordCorporateActions" => rows!(
            RecordCorporateActionsRequest,
            actions,
            CorporateActionAnnounced,
            want_id
        ),
        "RecordFilings" => rows!(RecordFilingsRequest, filings, Filing, want_id),
        "RecordReportedFacts" => rows!(RecordReportedFactsRequest, facts, ReportedFact, want_id),
        "RecordRatingActions" => rows!(RecordRatingActionsRequest, actions, RatingAction, want_id),
        "RecordHoldingsReports" => rows!(
            RecordHoldingsReportsRequest,
            reports,
            HoldingsReport,
            want_id
        ),
        "RecordHoldings" => rows!(RecordHoldingsRequest, holdings, Holding, want_id),
        "RecordFactors" => rows!(RecordFactorsRequest, factors, Factor, want_id),
        "RecordExecutionCosts" => rows!(RecordExecutionCostsRequest, costs, ExecutionCost),
        _ => return None,
    };
    Some(Envelope {
        meta: None,
        payload_type: format!("meridian.v1.{name}Request"),
        payload,
    })
}

/// How the lake's `owner_of_write` finds the owner of a write of rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowsOwner {
    /// Its rows' group, as `several-items` says, in every case.
    Rows,
    /// Its rows' group, except that a write answering a want is group
    /// 0's, which holds the wants: a pass-1 line (G8).
    WantsGroup,
    /// Never from the request: its handler records every row under its
    /// one dataset, whatever the request names, and that dataset's group
    /// takes it. A pass-1 line (G8).
    Handler,
    /// Neither: a difference.
    Differs,
}

/// `name`'s owner by the lake's own closure, with two writer groups, a
/// dataset of each (`zero`, `one`): rows wholly one group's are that
/// group's; rows of both are none, left to the handler to split by row.
fn rows_owner(groups: Groups, name: &str, topic: &str, zero: &str, one: &str) -> RowsOwner {
    let owner = |datasets: &[&str], want: &str| {
        let write = lake_write(name, datasets, want)?;
        meridian_lake::service::owner_of_write(groups, topic, &write)
    };
    let by_rows = owner(&[one, one], "") == Some(1)
        && owner(&[zero], "") == Some(0)
        && owner(&[zero, one], "").is_none();
    let wanted = owner(&[one], "WANT-1");
    match (by_rows, wanted) {
        (true, Some(1)) => RowsOwner::Rows,
        (true, Some(0)) => RowsOwner::WantsGroup,
        (false, None) if owner(&[one], "").is_none() && owner(&[zero], "").is_none() => {
            RowsOwner::Handler
        }
        _ => RowsOwner::Differs,
    }
}

/// Whether a lake member of a writer group past the first serves `topic`:
/// what `lake-bin/src/main.rs` gives its `serve_only` (cited in the test below).
/// Every other topic is group 0's alone.
fn served_past_the_first(topic: &str) -> bool {
    meridian_lake::service::is_record_write(topic)
        || topic == meridian_lake::service::SPLIT_PARTITION
        || topic == meridian_changes::read_changes_topic("lake")
        || meridian_changes::shard_fence::is_raise_topic(topic)
}

/// The requests the bus's tables route by an owner that no store's closure
/// decides yet: listed, not derived, until the store gives the closure.
// INTERIM(v32): the kept-state requests route by the sender instance, a closure the lake gains at v32 item 7 (kept state)
const KEPT_STATE_NO_CLOSURE: [&str; 4] = [
    "DeleteKeptState",
    "ListKeptState",
    "ReadKeptState",
    "WriteKeptState",
];
// INTERIM(v32): RecordRestoreResumed is the control group's, a closure the book gains at v32 item 11 (restore)
const CONTROL_NO_CLOSURE: [&str; 1] = ["RecordRestoreResumed"];

/// Both stores' binaries look, before they serve, for what the ownership
/// record places past the databases they run, and go on looking: with the
/// look lost, a write made before any read begins an item again that is in
/// a database this member does not run.
#[test]
fn each_stores_binary_looks_for_what_is_out_of_its_reach_as_it_starts() {
    for (store, main) in [
        ("the book", include_str!("../../bor-bin/src/main.rs")),
        ("the lake", include_str!("../../lake-bin/src/main.rs")),
    ] {
        let (before, _) = main.split_once("let adopted = ").expect("it adopts");
        assert!(
            holds(
                before,
                "let looking = every_database.clone(); \
                 meridian_member::look_every_few_seconds(move || { \
                 looking.iter().try_for_each(|store| store.look_out_of_reach()) });"
            ),
            "{store} looks before it adopts, so before it serves"
        );
    }
}

/// A partition switched to another writer group is opened by that group's
/// writer, asked for or not (M2 4.2 step 5): the book's writer runs its
/// follower, and its reader, which opens nothing, does not.
#[test]
fn the_books_writer_follows_its_partitions_and_its_reader_opens_none() {
    let main = include_str!("../../bor-bin/src/main.rs");
    let (_, reader) = main
        .split_once("if member.is_reader() {")
        .expect("a reader");
    let (reader, writer) = (reader.split_once("holding.stops_by(")).expect("a writer");
    let follows = "meridian_member::background(meridian_bor::partition_moves::follow_owners( \
                   every_database.clone(), ));";
    assert!(holds(writer, follows), "the writer's follower");
    assert!(!holds(reader, "follow_owners("), "the reader opens nothing");
}

/// Every writer says what its fence stops by before it can let its lease go
/// (M5 5.5): its release drains it, `any` left, and it commits nothing after.
/// The launcher keeps no store, so it has no fence to stop.
#[test]
fn every_writer_says_what_it_stops_by_before_it_lets_its_lease_go() {
    for (writer, main) in [
        ("conductor", include_str!("main.rs")),
        ("launcher", include_str!("../../launcher-bin/src/main.rs")),
        (
            "instrument",
            include_str!("../../instrument-bin/src/main.rs"),
        ),
        ("street", include_str!("../../street-bin/src/main.rs")),
        ("lake", include_str!("../../lake-bin/src/main.rs")),
        ("bor", include_str!("../../bor-bin/src/main.rs")),
    ] {
        let (before, _) = main.split_once("holding.release()").expect("it lets go");
        let (_, says) = before
            .split_once("holding.stops_by(true, ")
            .unwrap_or_else(|| panic!("{writer} says nothing"));
        let (says, _) = says.split_once("holding.keep(").expect("beside it");
        assert_eq!(says.contains("stop_committing()"), writer != "launcher");
    }
}

/// Routing (spec 6.2, unit (operation, routing key)): for every request the
/// bus's tables list, its routing key is what the store's own closure
/// decides its owner by -- the book's `account_of_write`, and the lake's `is_record_write` and `owner_of_write`,
/// called with two writer groups, and the topics a group past the first
/// serves -- both ways. Test-only: nothing routes by the table until v32.3.
#[test]
fn each_requests_routing_key_is_its_stores_owner_closure() {
    let book = include_str!("../../bor-bin/src/main.rs");
    let lake = include_str!("../../lake-bin/src/main.rs");
    // The closures the binaries install, as the tests below call them.
    assert!(
        !book.contains("hand_writes_on") && !book.contains("route_writes_by"),
        "the book hands nothing on"
    );
    assert!(
        holds(
            lake,
            "bus.hand_writes_on(groups.mine(), \
             meridian_lake::service::is_record_write);"
        ),
        "the lake hands on its record writes"
    );
    assert!(
        holds(
            lake,
            "bus.route_writes_by(move |topic, envelope| { \
             meridian_lake::service::owner_of_write(groups, topic, envelope) });"
        ),
        "the lake's closure is owner_of_write"
    );
    assert!(
        holds(
            lake,
            "if !groups.holds_control() { \
             let changes = meridian_changes::read_changes_topic(\"lake\"); \
             bus.serve_only(move |topic| { \
             meridian_lake::service::is_record_write(topic) \
             || topic == meridian_lake::service::SPLIT_PARTITION || topic == changes"
        ) && holds(
            lake,
            "|| meridian_changes::shard_fence::is_raise_topic(topic) });"
        ),
        "a lake group past the first serves its writes, its splits, the change log and its raises \
         alone"
    );

    // Two writer groups, and a dataset of each.
    let groups = Groups::new(0, 2).expect("two writer groups");
    let of = |group: u32| {
        (0..64)
            .map(|n| format!("coin-{n}:daily"))
            .find(|dataset| groups.owner(dataset) == group)
            .expect("a dataset of each group")
    };
    let (zero, one) = (of(0), of(1));
    let split = Envelope {
        meta: None,
        payload_type: "meridian.v1.SplitPartitionRequest".into(),
        payload: v1::SplitPartitionRequest {
            partition: format!("{one}/0000-7fff"),
            reason: "why".into(),
        }
        .encode_to_vec(),
    };

    let mut differ = Vec::new();
    let mut lines: Vec<(RowsOwner, &str)> = Vec::new();
    let mut routed = 0;
    for request in REQUESTS.iter() {
        let topic = request.topic;
        let key = request.routing_key;
        let fits = if let Some(rest) = topic.strip_prefix("platform.book.") {
            let command = rest.starts_with("command.");
            let account = meridian_bor::service::account_of_write(topic, ACCOUNT_FIRST);
            assert_eq!(
                command,
                meridian_bor::writer::is_command(topic),
                "{topic}: the book's commands are its writes"
            );
            match key {
                "one-item:account_id" => command && account.as_deref() == Some("ACC-1"),
                "account:~control" => {
                    let moves = topic == meridian_bor::partition_moves::MOVE_PARTITION;
                    let listed = CONTROL_NO_CLOSURE.contains(&request.name);
                    command && (moves || listed) && account.is_none()
                }
                "none" => account.is_none(),
                _ => false,
            }
        } else if topic.starts_with("platform.lake.") {
            let write = meridian_lake::service::is_record_write(topic);
            let splits = topic == meridian_lake::service::SPLIT_PARTITION;
            let past_the_first = served_past_the_first(topic);
            match key {
                "several-items" => {
                    let found = rows_owner(groups, request.name, topic, &zero, &one);
                    if matches!(found, RowsOwner::WantsGroup | RowsOwner::Handler) {
                        lines.push((found, request.name));
                    }
                    write && found != RowsOwner::Differs
                }
                // Its asker's to address, by the partition it names (M5
                // 5.3): served by every group's writer, handed on by none.
                "one-item:partition" => {
                    let handed = meridian_lake::service::owner_of_write(groups, topic, &split);
                    splits && past_the_first && !write && handed.is_none()
                }
                // The control partition's group's own: never handed on by
                // the closure, and served by group 0 alone.
                "partition:control" => !write && !past_the_first,
                "none" => !write && past_the_first,
                // No lake closure owns by the sender instance: listed.
                "one-item:sender-instance" => {
                    KEPT_STATE_NO_CLOSURE.contains(&request.name) && !write && !past_the_first
                }
                _ => false,
            }
        } else {
            // No other store routes a request by its owner.
            key == "none"
        };
        // Who answers: a group's writer where the owner is found, any
        // member serving its reads for a routed read, any member otherwise.
        let form = match (key, topic.contains(".query.")) {
            ("none", _) => "any",
            // Kept state is answered by its owner group's writer, its reads too.
            ("one-item:sender-instance", _) => "g<n>",
            (_, true) => "r<n>",
            (_, false) => "g<n>",
        };
        if key != "none" {
            routed += 1;
        }
        if !fits || request.owner_form != form {
            differ.push((request.name, topic, key, request.owner_form));
        }
    }
    assert_eq!(
        differ,
        Vec::new(),
        "routing keys the stores' closures do not give"
    );
    // Contract 32 adds ListDatasetSubjects, routed to the lake's control
    // partition (row 16).
    assert_eq!(routed, 73, "the requests routed by their owner");

    // Pass 1's lines (G8): the table routes these by their rows, and the
    // lake's closure does not.
    let of = |found: RowsOwner| -> Vec<&str> {
        lines
            .iter()
            .filter(|(line, _)| *line == found)
            .map(|(_, name)| *name)
            .collect()
    };
    assert_eq!(
        of(RowsOwner::WantsGroup),
        [
            "RecordBars",
            "RecordCorporateActions",
            "RecordFactors",
            "RecordFilings",
            "RecordHoldings",
            "RecordHoldingsReports",
            "RecordPrices",
            "RecordQuotes",
            "RecordRates",
            "RecordRatingActions",
            "RecordReportedFacts",
            "RecordSeries",
            "RecordStatistics",
            "RecordTrades",
        ],
        "pass 1: a write answering a want is group 0's, which holds the wants"
    );
    assert_eq!(
        of(RowsOwner::Handler),
        ["RecordExecutionCosts"],
        "pass 1: found by its handler, which records every row under analytics:execution_cost"
    );
}

/// How a store holds a field its sidecar stamps with the sending instance
/// (`from = instance`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Held {
    /// Refused where a plugin's request names another than its sender: the
    /// store's call of `meridian_bus::sender::stamped`, the one compare.
    Compared,
    /// Never read: the store takes the sender from the envelope.
    SenderTaken,
    /// Read as sent, compared with nothing: an event's alone.
    Unchecked,
}

/// The files the citations below are in.
const LAKE_SERVICE: &str = include_str!("../../lake/src/service.rs");
const LAKE_QUERY: &str = include_str!("../../lake/src/query.rs");
const CONFIG_SERVICE: &str = include_str!("../../config/src/service.rs");
const CONFIG_CONNECTIVITY: &str = include_str!("../../config/src/connectivity.rs");
const BOOK_ORDERS: &str = include_str!("../../bor/src/order_service.rs");
const LATENCY: &str = include_str!("../../dashboard-admin/src/latency.rs");
const ANALYTICS: &str = include_str!("../../analytics/src/service.rs");
const EVENT_GROUPS: &str = include_str!("../../instrument/src/event_groups.rs");

/// Each `from = instance` row, how its store holds it, and the line that
/// shows it: (message, field, held, file, its name, the line).
const STAMPED_HELD: [(&str, &str, Held, &str, &str, &str); 14] = [
    (
        "meridian.v1.CreatePlacementRequest",
        "ems_instance_id",
        Held::Compared,
        BOOK_ORDERS,
        "bor/src/order_service.rs",
        "stamped( envelope.meta.as_ref(), || \"ems_instance_id\".to_string(), Field::Instance(&request.ems_instance_id), )?;",
    ),
    (
        "meridian.v1.DatasetLiveness",
        "instance_id",
        Held::SenderTaken,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "// Whose it is, the lake's word, never the plugin's. alive.instance_id = instance.clone();",
    ),
    (
        "meridian.v1.LatencySnapshot",
        "instance_id",
        Held::SenderTaken,
        LATENCY,
        "dashboard-admin/src/latency.rs",
        "Key { instance: publisher.to_string(), scope, },",
    ),
    (
        "meridian.v1.LinkExternalAccountRequest",
        "plugin_instance_id",
        Held::Compared,
        CONFIG_SERVICE,
        "config/src/service.rs",
        "stamped( envelope.meta.as_ref(), || \"plugin_instance_id\".to_string(), Field::Instance(&request.plugin_instance_id), )?;",
    ),
    (
        "meridian.v1.MapVenueAccountRequest",
        "ems_instance_id",
        Held::Compared,
        CONFIG_SERVICE,
        "config/src/service.rs",
        "stamped( envelope.meta.as_ref(), || \"ems_instance_id\".to_string(), Field::Instance(&request.ems_instance_id), )?;",
    ),
    (
        "meridian.v1.MissingInstrumentDetectedEvent",
        "publisher_instance_id",
        Held::Unchecked,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "MissingInstrumentDetectedEvent::decode(&envelope.payload[..]) { \
         self.miss(&event.publisher_instance_id, now);",
    ),
    (
        "meridian.v1.MissingVenueDetectedEvent",
        "publisher_instance_id",
        Held::Unchecked,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "MissingVenueDetectedEvent::decode(&envelope.payload[..]) { \
         self.miss(&event.publisher_instance_id, now);",
    ),
    (
        "meridian.v1.AnswerPriceBatchRequest",
        "pricing_instance_id",
        Held::Compared,
        ANALYTICS,
        "analytics/src/service.rs",
        "stamped( envelope.meta.as_ref(), || \"pricing_instance_id\".to_string(), Field::Instance(&reply.pricing_instance_id), )?;",
    ),
    (
        "meridian.v1.QualityAssessment",
        "assessed_by_instance_id",
        Held::Compared,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "stamped( envelope.meta.as_ref(), || format!(\"assessments[{i}].assessed_by_instance_id\"), Field::Instance(&assessment.assessed_by_instance_id), )?;",
    ),
    (
        "meridian.v1.QueryLakeRequest",
        "instance_id",
        Held::Compared,
        LAKE_QUERY,
        "lake/src/query.rs",
        "stamped( envelope.meta.as_ref(), || \"instance_id\".to_string(), Field::Instance(&request.instance_id), )?;",
    ),
    (
        "meridian.v1.ReportEventGroupRequest",
        "publisher_instance_id",
        Held::Compared,
        EVENT_GROUPS,
        "instrument/src/event_groups.rs",
        "stamped( envelope.meta.as_ref(), || \"publisher_instance_id\".to_string(), Field::Instance(&request.publisher_instance_id), )?;",
    ),
    (
        "meridian.v1.Source",
        "instance_id",
        Held::Compared,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "stamped( envelope.meta.as_ref(), || format!(\"{at}.meta.source.instance_id\"), Field::Instance(&source.instance_id), )?;",
    ),
    (
        // Contract 32 (M5 3.4 step 6; owed since 31, M5 section 13 item 11).
        "meridian.v1.TakeShardRequest",
        "instance",
        Held::Compared,
        LAKE_SERVICE,
        "lake/src/service.rs",
        "stamped( Some(&meta), || \"instance\".to_string(), Field::Instance(&request.instance), )?;",
    ),
    (
        "meridian.v1.VenueCatalogueEvent",
        "publisher_instance_id",
        Held::SenderTaken,
        CONFIG_CONNECTIVITY,
        "config/src/connectivity.rs",
        "catalogue.connectivity_instance_id = publisher;",
    ),
];

/// Stamped checks (spec 6.2, unit (message, field, store that checks it);
/// the CTO's A1): every `from = instance` row of the bus's tables is a row
/// here, with the store's line that holds it, and every store compare of a
/// payload field with its sender is a row of the tables. Each stamped field
/// no store compares is a pass-1 line, named below.
#[test]
fn each_stamped_instance_field_is_held_by_its_store() {
    let rows: BTreeSet<(&str, &str)> = STAMPED
        .iter()
        .filter(|row| row.from == "instance")
        .map(|row| (row.message, row.field))
        .collect();
    let cited: BTreeSet<(&str, &str)> = STAMPED_HELD
        .iter()
        .map(|(message, field, ..)| (*message, *field))
        .collect();
    assert_eq!(
        rows, cited,
        "the stamped instance fields and the stores' citations"
    );

    for (message, field, held, file, name, line) in STAMPED_HELD {
        // T4: a request's field is held by the one function, and nothing
        // but an event's is left to be read as sent.
        assert_eq!(
            held == Held::Compared,
            line.starts_with("stamped( "),
            "{message}.{field}: held by sender::stamped"
        );
        assert!(
            held == Held::Compared || !message.ends_with("Request"),
            "{message}.{field}: a request's field no store holds to its sender"
        );
        assert!(
            holds(file, line),
            "{message}.{field}: {name} no longer holds {line:?}"
        );
    }

    // Pass 1's lines: each stamped instance field no store compares with
    // its sender. The store takes the sender itself for these, never reading
    // the field:
    let sender_taken = [
        ("meridian.v1.DatasetLiveness", "instance_id"),
        ("meridian.v1.LatencySnapshot", "instance_id"),
        ("meridian.v1.VenueCatalogueEvent", "publisher_instance_id"),
    ];
    // and reads these as sent, with no compare: an event passes no sender
    // check yet, and the stage that gives it one ends both lines (ruling Q5
    // of v32.3's part 2).
    // INTERIM(v32): MissingInstrumentDetectedEvent.publisher_instance_id, security gap to the events' stage of v32.3
    // INTERIM(v32): MissingVenueDetectedEvent.publisher_instance_id, security gap to the events' stage of v32.3
    let unchecked = [
        (
            "meridian.v1.MissingInstrumentDetectedEvent",
            "publisher_instance_id",
        ),
        (
            "meridian.v1.MissingVenueDetectedEvent",
            "publisher_instance_id",
        ),
    ];
    let of = |held: Held| -> Vec<(&'static str, &'static str)> {
        STAMPED_HELD
            .iter()
            .filter(|row| row.2 == held)
            .map(|(message, field, ..)| (*message, *field))
            .collect()
    };
    assert_eq!(
        of(Held::SenderTaken),
        sender_taken,
        "pass 1: taken from the sender"
    );
    assert_eq!(
        of(Held::Unchecked),
        unchecked,
        "pass 1: compared with nothing"
    );

    // Every request's field, held to its sender by its store.
    let compared = of(Held::Compared);
    assert_eq!(
        compared,
        [
            ("meridian.v1.CreatePlacementRequest", "ems_instance_id"),
            (
                "meridian.v1.LinkExternalAccountRequest",
                "plugin_instance_id"
            ),
            ("meridian.v1.MapVenueAccountRequest", "ems_instance_id"),
            ("meridian.v1.AnswerPriceBatchRequest", "pricing_instance_id"),
            ("meridian.v1.QualityAssessment", "assessed_by_instance_id"),
            ("meridian.v1.QueryLakeRequest", "instance_id"),
            (
                "meridian.v1.ReportEventGroupRequest",
                "publisher_instance_id"
            ),
            ("meridian.v1.Source", "instance_id"),
            ("meridian.v1.TakeShardRequest", "instance"),
        ],
        "the stores' compares of a stamped field"
    );
}

/// The dashboard binary answers contract 31's PluginRequestsAgentToken (v32
/// item 19). The dashboard's own test calls `agent_token::serve` itself, so
/// this holds the binary to the call, as the tests above hold the book's
/// and the lake's to their closures: a line of code, not a comment.
#[test]
fn the_dashboard_binary_serves_the_agent_token() {
    let dashboard = include_str!("../../dashboard-bin/src/main.rs");
    let call = squeezed("meridian_dashboard_bin::agent_token::serve(Arc::clone(&app.admin));");
    assert!(
        dashboard.lines().any(|line| squeezed(line) == call),
        "the dashboard binary serves meridian_dashboard_bin::agent_token"
    );
}
