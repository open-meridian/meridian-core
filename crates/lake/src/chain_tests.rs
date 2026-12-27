//! Listed options and futures in the lake (contract v28; ruling 561, G9 to
//! G11; W10.4 to W10.6): a series' terms recorded and read as a chain, never
//! minted; chain quotes keyed by the underlying and the series, answered
//! only to a read that asks for series; statistics per series and trading
//! date, published and read by date; a trade's quote at print; and the
//! refusals W10.4 names. The instrument store and the conductor stood in on
//! the bus, as the lake's other tests stand them in.

use std::sync::Arc;

use meridian_bus::{Bus, Envelope, MemoryBackend, MessageMeta};
use meridian_clock::ManualClock;
use meridian_domain::v1::{
    AssetClass, DatasetEntitlement, DatasetRef, EntitlementsChangedEvent, Identifier,
    InstrumentRecord, InstrumentType, ListSeriesRequest, ListStatisticsRequest, ListedSeries,
    Money, ObservationMeta, Quote, QuoteAtTrade, ResolveIdentifierReply, ResolveIdentifierRequest,
    ResolveInstrumentReply, ResolveInstrumentRequest, Source, Statistic, StatisticKind,
    StatisticsRecordedEvent, SubjectRef, TemplateFieldValue, Trade, TradeAttributes, UnitValue,
    ValueUnit,
};
use meridian_pb::v1::{DatasetDeclaration, Decimal, ObservationMode};
use prost::Message;

use crate::row::{DataType, Observation};
use crate::service::{self, Lake, ReadRequest};

const NOW: i64 = 1_791_417_600_000_000_000; // 2026-10-08T00:00Z
const HOUR: i64 = 3_600 * 1_000_000_000;
pub(crate) const AAPL: &str = "INS-01JC28AAPL000000000000001";
const ES: &str = "INS-01JC28ESZ6000000000000001";
const HELD_CALL: &str = "INS-01JC28AAPLC230000000000001";
pub(crate) const CHAIN: &str = "tradier-1:options";
const OSI_CALL: &str = "AAPL  261120C00230000";
const OSI_PUT: &str = "AAPL  261218P00200000";
const DERIVED: &str = "signal-1:derived";

struct Harness {
    bus: Arc<Bus>,
    lake: Arc<Lake>,
}

fn harness() -> Harness {
    harness_with(Arc::new(crate::MemoryStore::new()))
}

fn harness_with(store: Arc<dyn crate::Store>) -> Harness {
    let clock = Arc::new(ManualClock::at(NOW));
    let bus = Arc::new(Bus::single(
        "lake-1",
        Arc::new(MemoryBackend::new()),
        clock.clone(),
    ));
    bus.serve(service::RESOLVE_INSTRUMENT, |envelope| {
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let held = |class: AssetClass, kind: InstrumentType| {
            Some(InstrumentRecord {
                instrument_id: asked.instrument_id.clone(),
                asset_class: class as i32,
                instrument_type: kind as i32,
                ..Default::default()
            })
        };
        let instrument = match asked.instrument_id.as_str() {
            AAPL => held(AssetClass::Equity, InstrumentType::Unspecified),
            ES => held(AssetClass::Derivative, InstrumentType::Future),
            SPX => held(AssetClass::Referential, InstrumentType::Index),
            HELD_CALL => held(AssetClass::Derivative, InstrumentType::ListedOption),
            _ => None,
        };
        Ok((
            "meridian.v1.ResolveInstrumentReply".into(),
            ResolveInstrumentReply {
                found: instrument.is_some(),
                instrument,
            }
            .encode_to_vec(),
        ))
    });
    // The store holds the call's record by its OSI symbol and nothing for
    // the put; a currency resolves to its cash instrument.
    bus.serve(service::RESOLVE_IDENTIFIER, |envelope| {
        let asked = ResolveIdentifierRequest::decode(&envelope.payload[..]).unwrap();
        let first = asked.identifiers.first().cloned().unwrap_or_default();
        let found = match (first.scheme.as_str(), first.value.as_str()) {
            ("iso4217", _) => Some("INS-USD"),
            ("occ_osi", OSI_CALL) => Some(HELD_CALL),
            _ => None,
        };
        Ok((
            "meridian.v1.ResolveIdentifierReply".into(),
            ResolveIdentifierReply {
                found: found.is_some(),
                instrument_id: found.unwrap_or_default().into(),
                ..Default::default()
            }
            .encode_to_vec(),
        ))
    });
    bus.serve(service::PLUGIN_CATALOGUE, |_| {
        Ok((
            "meridian.v1.PluginCatalogue".into(),
            meridian_domain::v1::PluginCatalogue::default().encode_to_vec(),
        ))
    });
    let lake = service::serve(bus.clone(), store, clock);
    lake.configured(&configuration());
    Harness { bus, lake }
}

/// One options dataset serving a chain's series, quotes, trades and
/// statistics; signal-1 entitled to every field.
pub(crate) fn configuration() -> EntitlementsChangedEvent {
    let (instance, key) = CHAIN.split_once(':').unwrap();
    let derived = DatasetRef {
        dataset: DERIVED.into(),
        instance_id: "signal-1".into(),
        vendor: "Derived".into(),
        declaration: Some(DatasetDeclaration {
            key: "derived".into(),
            vendor: "Derived".into(),
            data_types: vec![
                "meridian.v1.DerivedSeries".into(),
                "meridian.v1.SavedScenario".into(),
            ],
            modes: vec![ObservationMode::Push as i32],
            ..Default::default()
        }),
        ..Default::default()
    };
    EntitlementsChangedEvent {
        datasets: vec![
            derived,
            DatasetRef {
                dataset: CHAIN.into(),
                instance_id: instance.into(),
                vendor: "Tradier".into(),
                declaration: Some(DatasetDeclaration {
                    key: key.into(),
                    vendor: "Tradier".into(),
                    data_types: vec![
                        "meridian.v1.ListedSeries".into(),
                        "meridian.v1.Quote".into(),
                        "meridian.v1.Trade".into(),
                        "meridian.v1.Statistic".into(),
                    ],
                    modes: vec![ObservationMode::Stream as i32],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        licences: vec![],
        entitlements: vec![
            DatasetEntitlement {
                dataset: CHAIN.into(),
                instance_id: "signal-1".into(),
                allowed: true,
                ..Default::default()
            },
            DatasetEntitlement {
                dataset: DERIVED.into(),
                instance_id: "signal-1".into(),
                allowed: true,
                ..Default::default()
            },
        ],
        changed_at_ns: NOW,
    }
}

fn envelope(instance: &str) -> Envelope {
    Envelope {
        meta: Some(MessageMeta {
            publisher_instance_id: instance.into(),
            account_scope_applies: true,
            published_at_ns: NOW,
            ..Default::default()
        }),
        payload_type: String::new(),
        payload: Vec::new(),
    }
}

fn decimal(text: &str) -> Option<Decimal> {
    Some(
        text.parse::<meridian_domain::exact::Exact>()
            .unwrap()
            .to_wire(),
    )
}

fn usd(amount: &str) -> Option<Money> {
    Some(Money {
        amount: decimal(amount),
        currency_code: "USD".into(),
        instrument_id: String::new(),
    })
}

fn osi(value: &str) -> Vec<Identifier> {
    vec![Identifier {
        scheme: "occ_osi".into(),
        value: value.into(),
        ..Default::default()
    }]
}

fn meta(row_key: &str, subject: &str, key: Vec<Identifier>, date: &str) -> Option<ObservationMeta> {
    Some(ObservationMeta {
        row_key: row_key.into(),
        subjects: vec![SubjectRef {
            entity_id: subject.into(),
            ..Default::default()
        }],
        source: Some(Source {
            instance_id: "tradier-1".into(),
            dataset: CHAIN.into(),
            ..Default::default()
        }),
        valid_from_ns: NOW - HOUR,
        business_date: date.into(),
        series_key: key,
        ..Default::default()
    })
}

fn field(path: &str, value: &str) -> TemplateFieldValue {
    TemplateFieldValue {
        path: path.into(),
        value: value.into(),
        ..Default::default()
    }
}

pub(crate) fn series(key: &str, put_or_call: &str, strike: &str, expiration: &str) -> ListedSeries {
    ListedSeries {
        meta: meta(&format!("series:{key}"), AAPL, osi(key), ""),
        template_id: "TPL-LISTED-OPTION".into(),
        template_version: "1".into(),
        fields: vec![
            field("underlying_instrument_id", AAPL),
            field("put_or_call", put_or_call),
            field("strike_price", strike),
            field("expiration_date", expiration),
            field("exercise_style", "american"),
            field("settlement_method", "physical"),
            field("contract_multiplier", "100"),
            field("option_root", "AAPL"),
        ],
        instrument_id: String::new(),
    }
}

pub(crate) fn quote(key: &str, bid: &str, ask: &str, at: i64) -> Quote {
    let mut meta = meta(&format!("quote:{key}"), AAPL, osi(key), "");
    meta.as_mut().unwrap().valid_from_ns = at;
    Quote {
        meta,
        bid: usd(bid),
        ask: usd(ask),
        ..Default::default()
    }
}

fn open_interest(key: &str, date: &str, contracts: &str) -> Statistic {
    Statistic {
        meta: meta(&format!("oi:{key}:{date}"), AAPL, osi(key), date),
        kind: StatisticKind::OpenInterest as i32,
        value: Some(UnitValue {
            value: decimal(contracts),
            unit: ValueUnit::Count as i32,
            ..Default::default()
        }),
    }
}

fn record(h: &Harness, field: &str, rows: Vec<Observation>) -> Result<(u32, u32, u32), String> {
    tokio::task::block_in_place(|| h.lake.record(field, rows, "", &envelope("tradier-1")))
        .map(|reply| (reply.recorded, reply.restated, reply.unchanged))
}

fn read_quotes(h: &Harness, keys: Vec<Identifier>, all: bool) -> Vec<Quote> {
    tokio::task::block_in_place(|| {
        h.lake.read(
            ReadRequest {
                data_type: DataType::Quote,
                subjects: vec![SubjectRef {
                    entity_id: AAPL.into(),
                    ..Default::default()
                }],
                kinds: vec![],
                interval_ns: 0,
                sources: None,
                at_ns: 0,
                business_date: String::new(),
                valid_from_ns: 0,
                valid_until_ns: 0,
                as_of_ns: 0,
                page_size: 0,
                cursor: String::new(),
                after: None,
                tenors: vec![],
                published_as_of_ns: 0,
                series_keys: keys,
                all_series: all,
                dates: None,
                window: Default::default(),
                fields: Vec::new(),
            },
            &envelope("signal-1"),
        )
    })
    .unwrap()
    .rows
    .into_iter()
    .filter_map(|row| match row {
        Observation::Quote(quote) => Some(*quote),
        _ => None,
    })
    .collect()
}

fn subjects(id: &str) -> Vec<SubjectRef> {
    vec![SubjectRef {
        entity_id: id.into(),
        ..Default::default()
    }]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_is_recorded_and_read_by_its_underlying_never_minted() {
    let h = harness();
    let rows = vec![
        Observation::Series(series(OSI_CALL, "call", "230", "2026-11-20")),
        Observation::Series(series(OSI_PUT, "put", "200", "2026-12-18")),
    ];
    assert_eq!(record(&h, "series", rows).unwrap(), (2, 0, 0));
    let list = |request: ListSeriesRequest| {
        tokio::task::block_in_place(|| h.lake.list_series(request, &envelope("signal-1")))
            .unwrap()
            .series
    };
    let chain = list(ListSeriesRequest {
        subjects: subjects(AAPL),
        ..Default::default()
    });
    assert_eq!(chain.len(), 2);
    // The call's record held, matched by its key; the put's not, and not
    // minted.
    let by_key = |key: &str| {
        chain
            .iter()
            .find(|s| s.meta.as_ref().unwrap().series_key == osi(key))
            .unwrap()
            .instrument_id
            .clone()
    };
    assert_eq!(by_key(OSI_CALL), HELD_CALL);
    assert_eq!(by_key(OSI_PUT), "");
    // An expiration window; a type no series of it is; a key.
    let november = list(ListSeriesRequest {
        subjects: subjects(AAPL),
        expiration_from: "2026-11-01".into(),
        expiration_to: "2026-11-30".into(),
        ..Default::default()
    });
    assert_eq!(november.len(), 1);
    assert_eq!(november[0].meta.as_ref().unwrap().series_key, osi(OSI_CALL));
    let futures = list(ListSeriesRequest {
        subjects: subjects(AAPL),
        instrument_type: InstrumentType::Future as i32,
        ..Default::default()
    });
    assert!(futures.is_empty());
    let put = list(ListSeriesRequest {
        subjects: subjects(AAPL),
        series_keys: osi(OSI_PUT),
        ..Default::default()
    });
    assert_eq!(put.len(), 1);
    assert_eq!(put[0].meta.as_ref().unwrap().series_key, osi(OSI_PUT));
    // A window's page is filled after the window is applied: a page of one
    // in November holds the November call, never an empty page with a
    // cursor, though the December put was recorded between them.
    let mut more = Vec::new();
    for strike in ["240", "250", "260"] {
        more.push(Observation::Series(series(
            &format!("AAPL  261218P00{strike}000"),
            "put",
            strike,
            "2026-12-18",
        )));
    }
    more.push(Observation::Series(series(
        "AAPL  261120C00240000",
        "call",
        "240",
        "2026-11-20",
    )));
    assert_eq!(record(&h, "series", more).unwrap(), (4, 0, 0));
    let page = |cursor: &str| {
        tokio::task::block_in_place(|| {
            h.lake.list_series(
                ListSeriesRequest {
                    subjects: subjects(AAPL),
                    expiration_from: "2026-11-01".into(),
                    expiration_to: "2026-11-30".into(),
                    page_size: 1,
                    cursor: cursor.into(),
                    ..Default::default()
                },
                &envelope("signal-1"),
            )
        })
        .unwrap()
    };
    let first = page("");
    assert_eq!(first.series.len(), 1);
    let second = page(&first.next_cursor);
    assert_eq!(second.series.len(), 1, "no short page while rows remain");
    assert_ne!(
        first.series[0].meta.as_ref().unwrap().series_key,
        second.series[0].meta.as_ref().unwrap().series_key
    );
    // An adjustment is the next version of the row key.
    let mut adjusted = series(OSI_CALL, "call", "230", "2026-11-20");
    adjusted.fields[6] = field("contract_multiplier", "150");
    assert_eq!(
        record(&h, "series", vec![Observation::Series(adjusted)]).unwrap(),
        (0, 1, 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn chain_quotes_are_answered_only_to_a_read_asking_for_series() {
    let h = harness();
    let own = Quote {
        meta: meta("quote:AAPL", AAPL, vec![], ""),
        bid: usd("227.50"),
        ask: usd("227.52"),
        ..Default::default()
    };
    let rows = vec![
        Observation::Quote(Box::new(own)),
        Observation::Quote(Box::new(quote(OSI_CALL, "4.10", "4.20", NOW - HOUR))),
        Observation::Quote(Box::new(quote(OSI_PUT, "1.05", "1.10", NOW - HOUR))),
    ];
    assert_eq!(record(&h, "quotes", rows).unwrap(), (3, 0, 0));
    // A v27 reader of the underlying hears its own quote alone.
    let plain = read_quotes(&h, vec![], false);
    assert_eq!(plain.len(), 1);
    assert!(plain[0].meta.as_ref().unwrap().series_key.is_empty());
    // Every series beside it: the latest per series, never one for both.
    assert_eq!(read_quotes(&h, vec![], true).len(), 3);
    let call = read_quotes(&h, osi(OSI_CALL), false);
    assert_eq!(call.len(), 2);
    assert!(call
        .iter()
        .any(|q| q.meta.as_ref().unwrap().series_key == osi(OSI_CALL)));
}

/// The underlying's own quotes in a dataset of their own, before the
/// chain's in the default order (alphabetical, no priority set).
const LIVE: &str = "tradier-1:live";

/// Found on dev 2026-10-26: the underlying's own quote in
/// tradier:live_delayed hid every series quote in tradier:options_delayed,
/// the default read taking the first dataset with any row for the subject.
/// A read that asks for series chooses its source per series: one source
/// per series, never mixed within one (the intent's Q4).
#[tokio::test(flavor = "multi_thread")]
async fn a_default_read_of_a_chain_chooses_its_source_per_series() {
    let h = harness();
    let mut c = configuration();
    let mut live = c.datasets[1].clone();
    live.dataset = LIVE.into();
    if let Some(declaration) = live.declaration.as_mut() {
        declaration.key = "live".into();
    }
    c.datasets.push(live);
    c.entitlements.push(DatasetEntitlement {
        dataset: LIVE.into(),
        instance_id: "signal-1".into(),
        allowed: true,
        ..Default::default()
    });
    h.lake.configured(&c);
    let mut own_meta = meta("quote:AAPL", AAPL, vec![], "");
    if let Some(source) = own_meta.as_mut().and_then(|m| m.source.as_mut()) {
        source.dataset = LIVE.into();
    }
    let own = Quote {
        meta: own_meta,
        bid: usd("227.50"),
        ask: usd("227.52"),
        ..Default::default()
    };
    assert_eq!(
        record(&h, "quotes", vec![Observation::Quote(Box::new(own))]).unwrap(),
        (1, 0, 0)
    );
    let chain = vec![
        Observation::Quote(Box::new(quote(OSI_CALL, "4.10", "4.20", NOW - HOUR))),
        Observation::Quote(Box::new(quote(OSI_PUT, "1.05", "1.10", NOW - HOUR))),
    ];
    assert_eq!(record(&h, "quotes", chain).unwrap(), (2, 0, 0));

    let every = read_quotes(&h, vec![], true);
    assert_eq!(every.len(), 3, "the underlying's quote and each series'");
    let from = |quote: &Quote| {
        quote
            .meta
            .as_ref()
            .unwrap()
            .source
            .as_ref()
            .unwrap()
            .dataset
            .clone()
    };
    for quote in &every {
        let keyed = !quote.meta.as_ref().unwrap().series_key.is_empty();
        assert_eq!(from(quote), if keyed { CHAIN } else { LIVE });
    }
    // A v27 reader of the underlying still hears its own quote alone.
    let plain = read_quotes(&h, vec![], false);
    assert_eq!(plain.len(), 1);
    assert_eq!(from(&plain[0]), LIVE);
    // One series by its key, beside the underlying's own.
    let call = read_quotes(&h, osi(OSI_CALL), false);
    assert_eq!(call.len(), 2);
    assert!(call
        .iter()
        .any(|q| q.meta.as_ref().unwrap().series_key == osi(OSI_CALL) && from(q) == CHAIN));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statistic_is_recorded_per_series_and_date_heard_and_read() {
    let h = harness();
    let mut heard = h
        .bus
        .subscribe_every(&format!("platform.lake.{CHAIN}.event.statistics-recorded"));
    let rows = vec![
        Observation::Statistic(open_interest(OSI_CALL, "2026-10-06", "1200")),
        Observation::Statistic(open_interest(OSI_CALL, "2026-10-07", "1350")),
        Observation::Statistic(open_interest(OSI_PUT, "2026-10-07", "800")),
    ];
    assert_eq!(record(&h, "statistics", rows).unwrap(), (3, 0, 0));
    let event =
        StatisticsRecordedEvent::decode(&heard.recv().await.unwrap().envelope.payload[..]).unwrap();
    assert_eq!(
        event.statistic.unwrap().kind,
        StatisticKind::OpenInterest as i32
    );
    let list = |request: ListStatisticsRequest| {
        tokio::task::block_in_place(|| h.lake.list_statistics(request, &envelope("signal-1")))
    };
    let on_the_seventh = list(ListStatisticsRequest {
        subjects: subjects(AAPL),
        business_date: "2026-10-07".into(),
        all_series: true,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(on_the_seventh.statistics.len(), 2);
    let calls = list(ListStatisticsRequest {
        subjects: subjects(AAPL),
        from_date: "2026-10-01".into(),
        to_date: "2026-10-07".into(),
        series_keys: osi(OSI_CALL),
        kinds: vec![StatisticKind::OpenInterest as i32],
        ..Default::default()
    })
    .unwrap();
    assert_eq!(calls.statistics.len(), 2);
    // No series asked: the chain's statistics are left out.
    let none = list(ListStatisticsRequest {
        subjects: subjects(AAPL),
        business_date: "2026-10-07".into(),
        ..Default::default()
    })
    .unwrap();
    assert!(none.statistics.is_empty());
    assert!(list(ListStatisticsRequest {
        subjects: subjects(AAPL),
        business_date: "2026-10-07".into(),
        from_date: "2026-10-01".into(),
        ..Default::default()
    })
    .unwrap_err()
    .contains("at most one"));
}

#[tokio::test(flavor = "multi_thread")]
async fn short_interest_and_fails_to_deliver_are_recorded_and_read_by_kind() {
    // Contract 32, row 9: the two kinds, accepted and served, nothing else.
    let h = harness();
    let of = |kind: StatisticKind, date: &str| Statistic {
        kind: kind as i32,
        meta: meta(
            &format!("{}:{date}", kind.as_str_name()),
            AAPL,
            vec![],
            date,
        ),
        ..open_interest(OSI_CALL, date, "1000")
    };
    let rows = vec![
        Observation::Statistic(of(StatisticKind::ShortInterest, "2026-10-07")),
        Observation::Statistic(of(StatisticKind::FailsToDeliver, "2026-10-07")),
    ];
    assert_eq!(record(&h, "statistics", rows).unwrap(), (2, 0, 0));
    for kind in [StatisticKind::ShortInterest, StatisticKind::FailsToDeliver] {
        let read = tokio::task::block_in_place(|| {
            h.lake.list_statistics(
                ListStatisticsRequest {
                    subjects: subjects(AAPL),
                    business_date: "2026-10-07".into(),
                    kinds: vec![kind as i32],
                    ..Default::default()
                },
                &envelope("signal-1"),
            )
        })
        .unwrap();
        assert_eq!(read.statistics.len(), 1, "{kind:?}");
        assert_eq!(read.statistics[0].kind, kind as i32);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trade_keeps_the_quote_in_force_at_its_print() {
    let h = harness();
    let trade = Trade {
        meta: meta("trade:1", AAPL, osi(OSI_CALL), ""),
        price: usd("4.15"),
        quantity: decimal("10"),
        attributes: Some(TradeAttributes::default()),
        quote_at_trade: Some(QuoteAtTrade {
            bid: usd("4.10"),
            ask: usd("4.20"),
            source_time_ns: NOW - HOUR - 5,
            as_last_received: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        record(&h, "trades", vec![Observation::Trade(Box::new(trade))]).unwrap(),
        (1, 0, 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn what_w10_4_refuses_of_a_chain_is_refused_naming_the_field() {
    let h = harness();
    // A key on a row about the series' own record.
    let mut on_held = quote(OSI_CALL, "4.10", "4.20", NOW - HOUR);
    on_held.meta.as_mut().unwrap().subjects = subjects(HELD_CALL);
    let said = record(&h, "quotes", vec![Observation::Quote(Box::new(on_held))]).unwrap_err();
    assert!(said.contains("meta.series_key"), "{said}");
    assert!(said.contains("own record"), "{said}");
    // A futures key in the third amendment's spelling, a symbol beside a
    // MIC as two identifiers; a MIC alone; a ticker with no MIC in source
    // (DESIGN28's sixth amendment: one ticker carrying its venue).
    let keyed = |key: Vec<Identifier>| {
        let mut row = quote(OSI_CALL, "4.10", "4.20", NOW - HOUR);
        row.meta.as_mut().unwrap().series_key = key;
        record(&h, "quotes", vec![Observation::Quote(Box::new(row))]).unwrap_err()
    };
    let identifier = |scheme: &str, value: &str, source: &str| Identifier {
        scheme: scheme.into(),
        value: value.into(),
        source: source.into(),
        ..Default::default()
    };
    let said = keyed(vec![
        identifier("symbol", "ESZ6", ""),
        identifier("iso10383", "XCME", ""),
    ]);
    assert!(
        said.contains("meta.series_key: names 2; one identifier"),
        "{said}"
    );
    let said = keyed(vec![identifier("mic", "XCME", "")]);
    assert!(said.contains("meta.series_key[0].scheme"), "{said}");
    let said = keyed(vec![identifier("ticker", "ESZ6", "")]);
    assert!(said.contains("meta.series_key[0].source"), "{said}");
    // A series with no key; one naming its record.
    let mut keyless = series(OSI_CALL, "call", "230", "2026-11-20");
    keyless.meta.as_mut().unwrap().series_key.clear();
    let said = record(&h, "series", vec![Observation::Series(keyless)]).unwrap_err();
    assert!(
        said.contains("series[0].meta.series_key is required"),
        "{said}"
    );
    let mut named = series(OSI_CALL, "call", "230", "2026-11-20");
    named.instrument_id = HELD_CALL.into();
    let said = record(&h, "series", vec![Observation::Series(named)]).unwrap_err();
    assert!(said.contains("series[0].instrument_id"), "{said}");
    // A statistic with no trading date; a negative count.
    let mut undated = open_interest(OSI_CALL, "2026-10-07", "10");
    undated.meta.as_mut().unwrap().business_date.clear();
    let said = record(&h, "statistics", vec![Observation::Statistic(undated)]).unwrap_err();
    assert!(said.contains("business_date is required"), "{said}");
    let negative = open_interest(OSI_CALL, "2026-10-07", "-1");
    let said = record(&h, "statistics", vec![Observation::Statistic(negative)]).unwrap_err();
    assert!(said.contains("never negative"), "{said}");
    // A futures option's chain keyed under its future, by its ticker
    // carrying the venue's MIC.
    let mut future_chain = quote(OSI_CALL, "12.5", "12.75", NOW - HOUR);
    let m = future_chain.meta.as_mut().unwrap();
    m.subjects = subjects(ES);
    m.series_key = vec![Identifier {
        scheme: "ticker".into(),
        value: "ESZ6 C5800".into(),
        source: "XCME".into(),
        ..Default::default()
    }];
    assert_eq!(
        record(
            &h,
            "quotes",
            vec![Observation::Quote(Box::new(future_chain))]
        )
        .unwrap(),
        (1, 0, 0)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_signal_plugins_derived_series_and_saved_scenarios_are_kept_and_read() {
    // Contract v28, track B (W10.4, W10.6, W12.8; rulings 566, 581 to 584).
    use meridian_domain::v1::{
        DerivedInput, DerivedSeries, ListDerivedSeriesRequest, ListScenariosRequest, MeasureRef,
        SavedScenario, Scenario, ScenarioAxis, ScenarioSet, Shock, ShockForm, ShockObject,
        ShockTarget, ShockUnit,
    };
    let h = harness();
    let own = |row_key: &str, date: &str, subjects: &[&str]| {
        Some(ObservationMeta {
            row_key: row_key.into(),
            subjects: subjects
                .iter()
                .map(|s| SubjectRef {
                    entity_id: s.to_string(),
                    ..Default::default()
                })
                .collect(),
            source: Some(Source {
                instance_id: "signal-1".into(),
                dataset: DERIVED.into(),
                ..Default::default()
            }),
            valid_from_ns: NOW - HOUR,
            business_date: date.into(),
            ..Default::default()
        })
    };
    let iv30 = |date: &str, value: &str| DerivedSeries {
        meta: own(&format!("iv30:{date}"), date, &[AAPL]),
        series: "iv30".into(),
        value: Some(UnitValue {
            value: decimal(value),
            unit: ValueUnit::Percent as i32,
            ..Default::default()
        }),
        rule: Some(MeasureRef {
            definition: "implied_vol_30d".into(),
            version: 1,
            ..Default::default()
        }),
        inputs: vec![DerivedInput {
            dataset: CHAIN.into(),
            as_of_ns: NOW - HOUR,
        }],
        published_by: String::new(),
        ..Default::default()
    };
    let record_as = |field: &str, rows: Vec<Observation>| {
        tokio::task::block_in_place(|| h.lake.record(field, rows, "", &envelope("signal-1")))
            .map(|reply| (reply.recorded, reply.restated, reply.unchanged))
    };
    assert_eq!(
        record_as(
            "values",
            vec![
                Observation::Derived(Box::new(iv30("2026-10-06", "27.4"))),
                Observation::Derived(Box::new(iv30("2026-10-07", "28.1"))),
            ]
        )
        .unwrap(),
        (2, 0, 0)
    );
    let mut ruleless = iv30("2026-10-07", "28.1");
    ruleless.rule = None;
    assert!(
        record_as("values", vec![Observation::Derived(Box::new(ruleless))])
            .unwrap_err()
            .contains("values[0].rule")
    );
    // Contract 28, amended 2026-10-31 (ruling 955): a publisher's figure
    // says whose and may name no input; a value the plugin derived names
    // its inputs; whose is at most 64 characters.
    let mut published = iv30("2026-10-05", "16.42");
    published.inputs.clear();
    published.published_by = "Cboe".into();
    assert_eq!(
        record_as(
            "values",
            vec![Observation::Derived(Box::new(published.clone()))]
        )
        .unwrap(),
        (1, 0, 0)
    );
    let mut unnamed = published.clone();
    unnamed.published_by = String::new();
    assert!(
        record_as("values", vec![Observation::Derived(Box::new(unnamed))])
            .unwrap_err()
            .contains("values[0].inputs")
    );
    let mut wordy = published;
    wordy.published_by = "x".repeat(65);
    assert!(
        record_as("values", vec![Observation::Derived(Box::new(wordy))])
            .unwrap_err()
            .contains("values[0].published_by")
    );
    // Contract v29 (638): an amount of money in money_value, naming its
    // currency, value unset; both set, or a Money naming no currency or
    // cash record, refused.
    let mut moved = iv30("2026-10-04", "0");
    moved.series = "expected_move".into();
    moved.value = None;
    moved.money_value = Some(meridian_domain::v1::Money {
        amount: decimal("6.12"),
        currency_code: "USD".into(),
        instrument_id: String::new(),
    });
    assert_eq!(
        record_as(
            "values",
            vec![Observation::Derived(Box::new(moved.clone()))]
        )
        .unwrap(),
        (1, 0, 0)
    );
    assert_eq!(
        record_as(
            "values",
            vec![Observation::Derived(Box::new(moved.clone()))]
        )
        .unwrap(),
        (0, 0, 1),
        "the same amount again is unchanged"
    );
    let mut both = moved.clone();
    both.value = iv30("2026-10-04", "1").value;
    assert!(
        record_as("values", vec![Observation::Derived(Box::new(both))])
            .unwrap_err()
            .contains("values[0].value")
    );
    let mut nameless = moved;
    nameless.money_value.as_mut().unwrap().currency_code = String::new();
    assert!(
        record_as("values", vec![Observation::Derived(Box::new(nameless))])
            .unwrap_err()
            .contains("values[0].money_value")
    );
    let listed = tokio::task::block_in_place(|| {
        h.lake.list_derived_series(
            ListDerivedSeriesRequest {
                subjects: subjects(AAPL),
                series: vec!["iv30".into()],
                from_date: "2026-10-07".into(),
                to_date: String::new(),
            },
            &envelope("signal-1"),
        )
    })
    .unwrap();
    assert_eq!(listed.values.len(), 1);
    assert_eq!(
        listed.values[0].meta.as_ref().unwrap().business_date,
        "2026-10-07"
    );
    // A scenario set: spot by +-10% against vol by +-5 points.
    let shock = |object: ShockObject, form: ShockForm, unit: ShockUnit, value: &str| Shock {
        object: object as i32,
        target: Some(ShockTarget {
            subject_id: AAPL.into(),
            every: false,
        }),
        form: form as i32,
        unit: unit as i32,
        value: decimal(value),
        buckets: vec![],
    };
    let step = |name: &str, shocks: Vec<Shock>| Scenario {
        name: name.into(),
        shocks,
    };
    let grid = SavedScenario {
        meta: own("grid-1", "", &[]),
        scenario: None,
        scenario_set: Some(ScenarioSet {
            name: "Spot by vol".into(),
            axes: vec![
                ScenarioAxis {
                    name: "spot".into(),
                    steps: ["-10", "0", "10"]
                        .iter()
                        .map(|v| {
                            step(
                                v,
                                vec![shock(
                                    ShockObject::Spot,
                                    ShockForm::Relative,
                                    ShockUnit::Percent,
                                    v,
                                )],
                            )
                        })
                        .collect(),
                },
                ScenarioAxis {
                    name: "vol".into(),
                    steps: ["-5", "5"]
                        .iter()
                        .map(|v| {
                            step(
                                v,
                                vec![shock(
                                    ShockObject::VolSurface,
                                    ShockForm::Parallel,
                                    ShockUnit::VolPoints,
                                    v,
                                )],
                            )
                        })
                        .collect(),
                },
            ],
        }),
        description: "The scenario grid's default".into(),
    };
    assert_eq!(
        record_as("scenarios", vec![Observation::Scenario(grid.clone())]).unwrap(),
        (1, 0, 0)
    );
    // A spot shock in basis points, and an object not held, are refused.
    let mut wrong = grid.clone();
    wrong.scenario_set = None;
    wrong.scenario = Some(step(
        "bad",
        vec![shock(
            ShockObject::Spot,
            ShockForm::Relative,
            ShockUnit::BasisPoints,
            "1",
        )],
    ));
    assert!(
        record_as("scenarios", vec![Observation::Scenario(wrong.clone())])
            .unwrap_err()
            .contains("scenarios[0].scenario.shocks[0].form and unit")
    );
    let mut unheld = shock(
        ShockObject::Spot,
        ShockForm::Relative,
        ShockUnit::Percent,
        "1",
    );
    unheld.target = Some(ShockTarget {
        subject_id: "INS-NOT-HELD".into(),
        every: false,
    });
    wrong.scenario = Some(step("unheld", vec![unheld]));
    assert!(record_as("scenarios", vec![Observation::Scenario(wrong)])
        .unwrap_err()
        .contains("target.subject_id"));
    let saved = tokio::task::block_in_place(|| {
        h.lake.list_scenarios(
            ListScenariosRequest {
                row_keys: vec!["grid-1".into()],
                version: 0,
            },
            &envelope("signal-1"),
        )
    })
    .unwrap();
    assert_eq!(saved.scenarios.len(), 1);
    assert_eq!(
        saved.scenarios[0].scenario_set.as_ref().unwrap().axes.len(),
        2
    );
    // An edit is the next version of its key; a job may name either.
    let mut edited = grid.clone();
    edited.scenario_set.as_mut().unwrap().axes.pop();
    assert_eq!(
        record_as("scenarios", vec![Observation::Scenario(edited)]).unwrap(),
        (0, 1, 0)
    );
    let at = |version: u64| {
        tokio::task::block_in_place(|| {
            h.lake.list_scenarios(
                ListScenariosRequest {
                    row_keys: vec!["grid-1".into()],
                    version,
                },
                &envelope("signal-1"),
            )
        })
        .unwrap()
        .scenarios
    };
    let axes = |rows: &[SavedScenario]| rows[0].scenario_set.as_ref().unwrap().axes.len();
    assert_eq!(axes(&at(0)), 1, "the latest");
    assert_eq!(axes(&at(1)), 2, "the version asked, though not the latest");
    assert_eq!(axes(&at(2)), 1);
    assert!(at(3).is_empty());
}

/// Rulings 798, 808: a read in pages answers its whole answer once, at the
/// first page, and cuts each page after it from that answer, held until the
/// last page is read; the pages are the answer a single read gives. A change
/// to the configuration between pages is answered afresh, never from what
/// was held under the old one: a cursor whose rows it took away is refused,
/// and the read asked again answers none of them.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_in_pages_is_answered_once_and_held_until_its_last_page() {
    let h = harness();
    let keys: Vec<String> = (0..250)
        .map(|i| format!("AAPL  261120C{:08}", 100_000 + i * 1000))
        .collect();
    let rows: Vec<Observation> = keys
        .iter()
        .map(|key| Observation::Quote(Box::new(quote(key, "1.00", "1.10", NOW - HOUR))))
        .collect();
    for chunk in rows.chunks(100) {
        record(&h, "quotes", chunk.to_vec()).unwrap();
    }
    let asked = |cursor: &str, size: u32| {
        tokio::task::block_in_place(|| {
            h.lake.read(
                ReadRequest {
                    data_type: DataType::Quote,
                    subjects: subjects(AAPL),
                    kinds: vec![],
                    interval_ns: 0,
                    sources: None,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: 0,
                    page_size: size,
                    cursor: cursor.into(),
                    after: None,
                    tenors: vec![],
                    published_as_of_ns: 0,
                    series_keys: vec![],
                    all_series: true,
                    dates: None,
                    window: Default::default(),
                    fields: Vec::new(),
                },
                &envelope("signal-1"),
            )
        })
    };
    let page = |cursor: &str, size: u32| asked(cursor, size).unwrap();
    let key_of = |row: &Observation| row.meta().series_key[0].value.clone();
    let whole: Vec<String> = page("", 500).rows.iter().map(key_of).collect();
    assert_eq!(whole.len(), 250);
    assert_eq!(h.lake.held_pages(), 0, "one page: nothing held");
    let first = page("", 100);
    assert_eq!(h.lake.held_pages(), 1, "held for the pages after it");
    // Recorded past the pages' cut-off: no page holds it, and none says so.
    let late = quote("AAPL  261120P00100000", "1.00", "1.10", NOW - HOUR);
    record(&h, "quotes", vec![Observation::Quote(Box::new(late))]).unwrap();
    let second = page(&first.next_cursor, 100);
    assert_eq!(second.watermark, first.watermark, "a later page's mark");
    assert_eq!(h.lake.held_pages(), 1);
    let third = page(&second.next_cursor, 100);
    assert!(third.next_cursor.is_empty());
    assert_eq!(h.lake.held_pages(), 0, "the last page read: let go");
    let paged: Vec<String> = [first.rows, second.rows, third.rows]
        .iter()
        .flatten()
        .map(key_of)
        .collect();
    assert_eq!(paged, whole, "the pages are the one answer");
    // A change to the entitlements between pages: what was held is not
    // served; the page is answered afresh under the change.
    let first = page("", 100);
    let mut withdrawn = configuration();
    withdrawn.entitlements.retain(|e| e.dataset != CHAIN);
    h.lake.configured(&withdrawn);
    let refused = asked(&first.next_cursor, 100).unwrap_err();
    assert!(
        refused.contains("ask again from the first page"),
        "not entitled now: nothing served from the held answer: {refused}"
    );
    assert!(page("", 100).rows.is_empty(), "not entitled now");
}

/// Step 3b (ruling 1062's carried item 3): core#67's hold is the record's.
/// The same read answered from the hot layer is not held between pages:
/// each page is answered again from memory at the cursor's cut-off, and the
/// pages are still the one answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_in_pages_from_memory_is_not_held() {
    let kept: Arc<crate::MemoryStore> = Arc::new(crate::MemoryStore::new());
    let hot = crate::hot::HotStore::new(kept.clone(), crate::hot::Bounds::DEFAULT);
    let h = harness_with(hot.clone());
    let keys: Vec<String> = (0..250)
        .map(|i| format!("AAPL  261120C{:08}", 100_000 + i * 1000))
        .collect();
    let rows: Vec<Observation> = keys
        .iter()
        .map(|key| Observation::Quote(Box::new(quote(key, "1.00", "1.10", NOW - HOUR))))
        .collect();
    for chunk in rows.chunks(100) {
        record(&h, "quotes", chunk.to_vec()).unwrap();
    }
    let page = |cursor: &str, size: u32| {
        tokio::task::block_in_place(|| {
            crate::hot::noted::begin();
            let answered = h.lake.read(
                ReadRequest {
                    data_type: DataType::Quote,
                    subjects: subjects(AAPL),
                    kinds: vec![],
                    interval_ns: 0,
                    sources: None,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: 0,
                    page_size: size,
                    cursor: cursor.into(),
                    after: None,
                    tenors: vec![],
                    published_as_of_ns: 0,
                    series_keys: vec![],
                    all_series: true,
                    dates: None,
                    window: Default::default(),
                    fields: Vec::new(),
                },
                &envelope("signal-1"),
            );
            (answered.unwrap(), crate::hot::noted::take().0)
        })
    };
    let key_of = |row: &Observation| row.meta().series_key[0].value.clone();
    // Read once from the record, which asks the layer to load the key.
    let (whole, _) = page("", 500);
    let whole: Vec<String> = whole.rows.iter().map(key_of).collect();
    hot.load_wanted();
    let (first, memory) = page("", 100);
    assert!(memory, "answered from memory once loaded");
    assert_eq!(h.lake.held_pages(), 0, "from memory: nothing held");
    let (second, _) = page(&first.next_cursor, 100);
    let (third, _) = page(&second.next_cursor, 100);
    assert!(third.next_cursor.is_empty());
    assert_eq!(h.lake.held_pages(), 0);
    let paged: Vec<String> = [first.rows, second.rows, third.rows]
        .iter()
        .flatten()
        .map(key_of)
        .collect();
    assert_eq!(paged, whole, "the pages are the one answer");
}

/// A chain's quotes read in pages of 100, as of a cut-off (0: now).
fn quotes_page(h: &Harness, as_of_ns: i64, cursor: &str) -> service::ReadAnswer {
    quotes_asked(h, as_of_ns, cursor).unwrap()
}

fn quotes_asked(h: &Harness, as_of_ns: i64, cursor: &str) -> Result<service::ReadAnswer, String> {
    h.lake
        .read(quotes_request(as_of_ns, cursor), &envelope("signal-1"))
}

/// A page of the quotes of every series of AAPL's chain.
pub(crate) fn quotes_request(as_of_ns: i64, cursor: &str) -> ReadRequest {
    ReadRequest {
        data_type: DataType::Quote,
        subjects: subjects(AAPL),
        kinds: vec![],
        interval_ns: 0,
        sources: None,
        at_ns: 0,
        business_date: String::new(),
        valid_from_ns: 0,
        valid_until_ns: 0,
        as_of_ns,
        page_size: 100,
        cursor: cursor.into(),
        after: None,
        tenors: vec![],
        published_as_of_ns: 0,
        series_keys: vec![],
        all_series: true,
        dates: None,
        window: Default::default(),
        fields: Vec::new(),
    }
}

fn a_chain_of(h: &Harness, series: usize) {
    let rows: Vec<Observation> = (0..series)
        .map(|i| {
            let key = format!("AAPL  261120C{:08}", 100_000 + i * 1000);
            Observation::Quote(Box::new(quote(&key, "1.00", "1.10", NOW - HOUR)))
        })
        .collect();
    for chunk in rows.chunks(100) {
        record(h, "quotes", chunk.to_vec()).unwrap();
    }
}

/// Ruling 957: an answer another reader's pushed out is answered again
/// once and held again, not answered again at every page after; and its
/// pages are still the one answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_reader_costs_the_first_one_answer_again_not_one_a_page() {
    let h = harness();
    a_chain_of(&h, 450);
    let key_of = |row: &Observation| row.meta().series_key[0].value.clone();
    tokio::task::block_in_place(|| {
        quotes_page(&h, NOW, "");
        // Room for one of the two answers, not both.
        h.lake.hold_within(h.lake.held_bytes() * 3 / 2);
        let first = quotes_page(&h, NOW, "");
        let built = h.lake.answers_built();
        // A second reader, at its own cut-off, pushes the first's out.
        let other = quotes_page(&h, NOW + 1, "");
        assert!(!other.next_cursor.is_empty());
        assert_eq!(h.lake.answers_built(), built + 1);
        assert_eq!(h.lake.held_pages(), 1, "one answer fits");
        let mut paged: Vec<String> = first.rows.iter().map(key_of).collect();
        let mut cursor = first.next_cursor.clone();
        while !cursor.is_empty() {
            let page = quotes_page(&h, 0, &cursor);
            paged.extend(page.rows.iter().map(key_of));
            cursor = page.next_cursor;
        }
        assert_eq!(
            h.lake.answers_built(),
            built + 2,
            "the first reader's answer built again once, for its four pages after"
        );
        assert_eq!(paged.len(), 450);
        let mut once = paged.clone();
        once.sort();
        once.dedup();
        assert_eq!(
            once.len(),
            450,
            "the pages are the one answer, each row once"
        );
    });
}

/// Rulings 957, 958: however many read at once, no more whole answers are
/// built at once than lake.maxConcurrentAnswers says, and every read is
/// answered whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_more_whole_answers_are_built_at_once_than_the_chart_says() {
    for most in [1, 2] {
        let h = Arc::new(harness());
        a_chain_of(&h, 450);
        h.lake.build_at_most(most);
        let readers: Vec<_> = (0..8)
            .map(|reader: i64| {
                let h = Arc::clone(&h);
                tokio::task::spawn_blocking(move || {
                    let mut rows = 0;
                    let mut cursor = String::new();
                    loop {
                        let page = quotes_page(&h, NOW + reader, &cursor);
                        rows += page.rows.len();
                        cursor = page.next_cursor;
                        if cursor.is_empty() {
                            return rows;
                        }
                    }
                })
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.await.unwrap(), 450, "each read answered whole");
        }
        assert!(
            (1..=most).contains(&h.lake.most_built_at_once()),
            "at most {most} at once, {} were",
            h.lake.most_built_at_once()
        );
    }
}

/// The resilience spec's section 10a, "overload answered" (the product
/// owner's rule: a refusal with a retry-after, never a timeout): a read
/// admitted while every place to build a whole answer is taken waits its
/// while, counted from when it came, then is refused for load with a
/// retry-after. It waited with no end before, its turn held, however long
/// the answers ahead of it took: sixteen turns over two places, and its
/// caller heard nothing until its own deadline (PR CI 44417302659, the
/// tolerant profile's memory-pressure: 463 reads given up, none refused).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_no_answer_is_built_for_within_its_wait_is_refused_with_a_retry_after() {
    let h = Arc::new(harness());
    a_chain_of(&h, 450);
    h.lake.build_at_most(1);
    let process = meridian_budget::Process::unbounded(16);
    // The one place taken, as an answer being built takes it.
    let taken = h.lake.building().enter();
    let came = std::time::Instant::now();
    let admitted = process
        .admit(meridian_budget::Class::Rest, "signal-1", 0, "a read")
        .await
        .unwrap();
    let (says, said) = std::sync::mpsc::channel();
    let reading = {
        let h = Arc::clone(&h);
        std::thread::spawn(move || {
            let answered = admitted.within(|| quotes_asked(&h, NOW, ""));
            let _ = says.send(answered.map(|page| page.rows.len()));
        })
    };
    let heard = said.recv_timeout(meridian_budget::WAIT + std::time::Duration::from_secs(2));
    let waited = came.elapsed();
    drop(taken);
    reading.join().unwrap();
    let refused = heard
        .expect("neither answered nor refused: still waiting for a place, past its wait")
        .expect_err("no place was free: refused, never answered");
    assert_eq!(
        meridian_bus::read_refusal(&refused).map(|(reason, _)| reason),
        Some(meridian_pb::v1::RefusalReason::Overloaded as i32),
        "{refused}"
    );
    assert!(
        meridian_bus::refusal_retry_after(&refused).is_some_and(|seconds| seconds >= 1),
        "{refused}"
    );
    assert!(
        waited >= meridian_budget::WAIT - std::time::Duration::from_millis(100),
        "it waits its while first: {waited:?}"
    );
    // The place free again: the same read asked again is answered.
    let admitted = process
        .admit(meridian_budget::Class::Rest, "signal-1", 0, "a read")
        .await
        .unwrap();
    assert_eq!(
        admitted
            .within(|| quotes_asked(&h, NOW, ""))
            .unwrap()
            .rows
            .len(),
        100
    );
}

/// A whole answer is made after a read too (a page asked again, one of its
/// rows removed since): its wait for a place is what its request has left
/// of its waits, what it did between them left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_after_long_work_waits_for_a_place_what_its_request_has_left() {
    let h = Arc::new(harness());
    a_chain_of(&h, 450);
    h.lake.build_at_most(1);
    let process = meridian_budget::Process::unbounded(16);
    let admitted = process
        .admit(meridian_budget::Class::Rest, "signal-1", 0, "a read")
        .await
        .unwrap();
    let reading = {
        let h = Arc::clone(&h);
        std::thread::spawn(move || {
            admitted.within(|| {
                quotes_asked(&h, NOW, "")?;
                std::thread::sleep(meridian_budget::WAIT);
                let taken = h.lake.building().enter();
                std::thread::scope(|threads| {
                    threads.spawn(move || {
                        std::thread::sleep(std::time::Duration::from_millis(100));
                        drop(taken);
                    });
                    quotes_asked(&h, NOW + 1, "")
                })
            })
        })
    };
    let page = reading.join().unwrap().expect("the place came in time");
    assert_eq!(page.rows.len(), 100);
}

/// Ruling 957 (b): the sweep hands freed memory back only while no whole
/// answer is being built.
#[tokio::test(flavor = "multi_thread")]
async fn freed_memory_is_returned_only_while_nothing_is_built() {
    let h = harness();
    let building = h.lake.building().enter();
    assert!(!h.lake.return_freed(), "an answer being built");
    drop(building);
    assert!(h.lake.return_freed(), "nothing being built");
}

/// A read over the bus as core reads, every field entitled: the handler's
/// own checks and narrowing (contract v28, amended 2026-10-28).
async fn asked<Q: Message, R: Message + Default>(
    h: &Harness,
    topic: &str,
    kind: &str,
    request: Q,
) -> Result<R, String> {
    h.bus
        .call(topic, kind, request.encode_to_vec(), None, None)
        .await
        .map(|(_, payload)| R::decode(&payload[..]).unwrap())
        .map_err(|failed| failed.to_string())
}

fn refused_naming(said: &str) -> Vec<String> {
    let at = said.find("[refusal-status").expect(said);
    meridian_bus::read_refusal_status(&said[at..])
        .map(|(_, fields, _)| fields)
        .unwrap_or_default()
}

const OSI_UNLISTED: &str = "AAPL  261120P00210000";

/// Rulings 821, 833 and 835 to 838 (spec/one-data-access-model, step 1): a
/// chain read names its expiration window, answered from the lake's listing,
/// and the fields it shows; the envelope always, a field not asked unset and
/// never named unanswered; a window only with all_series and never beside
/// series_keys; a field of another message refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_read_names_its_window_and_its_fields() {
    let h = harness();
    let listed = vec![
        Observation::Series(series(OSI_CALL, "call", "230", "2026-11-20")),
        Observation::Series(series(OSI_PUT, "put", "200", "2026-12-18")),
    ];
    assert_eq!(record(&h, "series", listed).unwrap(), (2, 0, 0));
    let sized = |key: &str| {
        let mut q = quote(key, "4.10", "4.20", NOW - HOUR);
        q.bid_quantity = decimal("10");
        q.ask_quantity = decimal("12");
        Observation::Quote(Box::new(q))
    };
    let own = Quote {
        meta: meta("quote:AAPL", AAPL, vec![], ""),
        bid: usd("227.50"),
        ask: usd("227.52"),
        ..Default::default()
    };
    let quotes = vec![
        Observation::Quote(Box::new(own)),
        sized(OSI_CALL),
        sized(OSI_PUT),
        sized(OSI_UNLISTED),
    ];
    assert_eq!(record(&h, "quotes", quotes).unwrap(), (4, 0, 0));
    let november = |fields: Vec<&str>| meridian_domain::v1::ListQuotesRequest {
        subjects: subjects(AAPL),
        all_series: true,
        expiration_from: "2026-11-20".into(),
        expiration_to: "2026-11-20".into(),
        fields: fields.into_iter().map(String::from).collect(),
        ..Default::default()
    };
    let reply: meridian_domain::v1::ListQuotesReply = asked(
        &h,
        service::LIST_QUOTES,
        "meridian.v1.ListQuotesRequest",
        november(vec!["meridian.v1.Quote.bid", "meridian.v1.Quote.ask"]),
    )
    .await
    .unwrap();
    // The underlying's own quote and the November call; never the December
    // put, nor the November put the listing does not hold.
    let keys: Vec<Vec<Identifier>> = reply
        .quotes
        .iter()
        .map(|q| q.meta.as_ref().unwrap().series_key.clone())
        .collect();
    assert_eq!(keys.len(), 2, "{keys:?}");
    assert!(keys.contains(&vec![]));
    assert!(keys.contains(&osi(OSI_CALL)));
    for q in &reply.quotes {
        assert!(q.meta.is_some(), "the envelope always");
        assert!(q.bid.is_some() && q.ask.is_some());
        assert!(q.bid_quantity.is_none() && q.ask_quantity.is_none());
    }
    assert!(
        reply.unanswered.iter().all(|u| u.field.is_empty()),
        "a field not asked is not unanswered: {:?}",
        reply.unanswered
    );
    // Every field, none asked; the unlisted series by its key alone.
    let whole: meridian_domain::v1::ListQuotesReply = asked(
        &h,
        service::LIST_QUOTES,
        "meridian.v1.ListQuotesRequest",
        november(vec![]),
    )
    .await
    .unwrap();
    assert!(whole.quotes.iter().any(|q| q.bid_quantity.is_some()));
    let unlisted: meridian_domain::v1::ListQuotesReply = asked(
        &h,
        service::LIST_QUOTES,
        "meridian.v1.ListQuotesRequest",
        meridian_domain::v1::ListQuotesRequest {
            subjects: subjects(AAPL),
            series_keys: osi(OSI_UNLISTED),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(unlisted
        .quotes
        .iter()
        .any(|q| q.meta.as_ref().unwrap().series_key == osi(OSI_UNLISTED)));
    // The refusals, each naming its field.
    let refused = |request: meridian_domain::v1::ListQuotesRequest| {
        let h = &h;
        async move {
            asked::<_, meridian_domain::v1::ListQuotesReply>(
                h,
                service::LIST_QUOTES,
                "meridian.v1.ListQuotesRequest",
                request,
            )
            .await
            .unwrap_err()
        }
    };
    let mut no_all = november(vec![]);
    no_all.all_series = false;
    assert_eq!(refused_naming(&refused(no_all).await), ["expiration_from"]);
    let mut keyed = november(vec![]);
    keyed.series_keys = osi(OSI_CALL);
    assert_eq!(refused_naming(&refused(keyed).await), ["series_keys"]);
    let other = november(vec!["meridian.v1.Trade.price"]);
    assert_eq!(refused_naming(&refused(other).await), ["fields"]);
    let mut backwards = november(vec![]);
    backwards.expiration_from = "2026-12-01".into();
    assert_eq!(refused_naming(&refused(backwards).await), ["expiration_to"]);
    // A chain's trades refuse a window without all_series as quotes do.
    let said = asked::<_, meridian_domain::v1::ListTradesReply>(
        &h,
        service::LIST_TRADES,
        "meridian.v1.ListTradesRequest",
        meridian_domain::v1::ListTradesRequest {
            subjects: subjects(AAPL),
            valid_from_ns: NOW - 2 * HOUR,
            valid_until_ns: NOW,
            expiration_from: "2026-11-20".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(refused_naming(&said), ["expiration_from"]);
    // A chain's statistics, one expiration's.
    let stats = vec![
        Observation::Statistic(open_interest(OSI_CALL, "2026-10-07", "1200")),
        Observation::Statistic(open_interest(OSI_PUT, "2026-10-07", "800")),
    ];
    assert_eq!(record(&h, "statistics", stats).unwrap(), (2, 0, 0));
    let reply: meridian_domain::v1::ListStatisticsReply = asked(
        &h,
        service::LIST_STATISTICS,
        "meridian.v1.ListStatisticsRequest",
        ListStatisticsRequest {
            subjects: subjects(AAPL),
            all_series: true,
            expiration_to: "2026-11-30".into(),
            fields: vec!["meridian.v1.Statistic.value".into()],
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(reply.statistics.len(), 1);
    let only = &reply.statistics[0];
    assert_eq!(only.meta.as_ref().unwrap().series_key, osi(OSI_CALL));
    assert!(only.value.is_some());
    assert_eq!(only.kind, 0, "the kind not asked is left unset");
}

/// A field asked and not entitled is answered as before: unset and named
/// NOT_ENTITLED; one not entitled and not asked is not named.
#[tokio::test(flavor = "multi_thread")]
async fn a_field_asked_and_not_entitled_is_named_one_not_asked_is_not() {
    let h = harness();
    let mut configuration = configuration();
    configuration.entitlements[0].fields = vec![
        "meridian.v1.Quote.meta".into(),
        "meridian.v1.Quote.bid".into(),
    ];
    h.lake.configured(&configuration);
    let mut q = quote(OSI_CALL, "4.10", "4.20", NOW - HOUR);
    q.bid_quantity = decimal("10");
    assert_eq!(
        record(&h, "quotes", vec![Observation::Quote(Box::new(q))]).unwrap(),
        (1, 0, 0)
    );
    let answer = tokio::task::block_in_place(|| {
        h.lake.read(
            ReadRequest {
                data_type: DataType::Quote,
                subjects: subjects(AAPL),
                kinds: vec![],
                interval_ns: 0,
                sources: None,
                at_ns: 0,
                business_date: String::new(),
                valid_from_ns: 0,
                valid_until_ns: 0,
                as_of_ns: 0,
                page_size: 0,
                cursor: String::new(),
                after: None,
                tenors: vec![],
                published_as_of_ns: 0,
                series_keys: vec![],
                all_series: true,
                dates: None,
                window: Default::default(),
                fields: vec![
                    "meridian.v1.Quote.bid".into(),
                    "meridian.v1.Quote.ask".into(),
                ],
            },
            &envelope("signal-1"),
        )
    })
    .unwrap();
    let Observation::Quote(answered) = &answer.rows[0] else {
        panic!("a quote")
    };
    assert!(answered.bid.is_some());
    assert!(answered.ask.is_none() && answered.bid_quantity.is_none());
    let named: Vec<&str> = answer.unanswered.iter().map(|u| u.field.as_str()).collect();
    assert_eq!(named, ["meridian.v1.Quote.ask"], "{:?}", answer.unanswered);
}

/// A listing read names its terms by template path (ruling 836), and a page
/// asked no size is filled to about 512 KiB (rulings 816 and 823): a chain
/// in a few pages, each within the budget, every series once.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_read_names_its_paths_and_fills_its_pages() {
    let h = harness();
    let mut rows = Vec::new();
    for expiry in 0..10 {
        for strike in 0..300 {
            let key = format!("AAPL  2612{:02}C00{:03}000", expiry + 1, 100 + strike);
            let date = format!("2026-12-{:02}", expiry + 1);
            rows.push(Observation::Series(series(
                &key,
                "call",
                &strike.to_string(),
                &date,
            )));
        }
    }
    for batch in rows.chunks(500) {
        record(&h, "series", batch.to_vec()).unwrap();
    }
    let list = |page_size: u32, cursor: &str, paths: Vec<&str>| {
        tokio::task::block_in_place(|| {
            h.lake.list_series(
                ListSeriesRequest {
                    subjects: subjects(AAPL),
                    page_size,
                    cursor: cursor.into(),
                    paths: paths.into_iter().map(String::from).collect(),
                    ..Default::default()
                },
                &envelope("signal-1"),
            )
        })
        .unwrap()
    };
    // Named paths: those terms alone, the rest always.
    let named = list(
        5,
        "",
        vec!["put_or_call", "strike_price", "expiration_date"],
    );
    assert_eq!(named.series.len(), 5);
    for s in &named.series {
        let paths: Vec<&str> = s.fields.iter().map(|f| f.path.as_str()).collect();
        assert_eq!(paths, ["put_or_call", "strike_price", "expiration_date"]);
        assert!(s.meta.is_some() && !s.template_id.is_empty() && !s.template_version.is_empty());
    }
    // Asked no size: filled to the budget.
    let (mut cursor, mut pages, mut seen) = (String::new(), 0, std::collections::BTreeSet::new());
    loop {
        let page = list(0, &cursor, vec![]);
        pages += 1;
        assert!(
            page.encoded_len() <= 512 * 1024,
            "page {pages}: {} bytes",
            page.encoded_len()
        );
        for s in &page.series {
            assert!(
                seen.insert(s.meta.as_ref().unwrap().row_key.clone()),
                "once each"
            );
        }
        cursor = page.next_cursor;
        if cursor.is_empty() {
            break;
        }
    }
    assert_eq!(seen.len(), 3_000);
    assert!(pages <= 4, "{pages} pages");
    assert!(pages > 1, "the budget ends a page");
    // Asked a size: that many, never past 500.
    assert_eq!(list(100, "", vec![]).series.len(), 100);
    assert_eq!(list(900, "", vec![]).series.len(), 500);
    // Its line names the whole answer and the rows this page carries, never
    // an inner page's alone (found on dev 2026-10-30: "rows=90 of=1090").
    let first = list(0, "", vec![]);
    assert_eq!(
        service::last_noted(),
        Some((DataType::Series, 3_000, first.series.len()))
    );
    // An underlying's expirations: the listing's rows counted and the dates
    // answered, never "rows=0 of=0".
    let expirations = tokio::task::block_in_place(|| {
        h.lake.list_expirations(
            meridian_domain::v1::ListExpirationsRequest {
                underlying_id: AAPL.into(),
                ..Default::default()
            },
            &envelope("signal-1"),
        )
    })
    .unwrap();
    assert_eq!(expirations.expirations.len(), 10);
    assert_eq!(service::last_noted(), Some((DataType::Series, 3_000, 10)));
}

async fn next_want(
    wanted: &mut meridian_bus::Subscription,
) -> Option<meridian_domain::v1::ObservationsWantedEvent> {
    tokio::time::timeout(std::time::Duration::from_millis(500), wanted.recv())
        .await
        .ok()
        .flatten()
        .map(|delivered| {
            meridian_domain::v1::ObservationsWantedEvent::decode(&delivered.envelope.payload[..])
                .unwrap()
        })
}

/// A want made from a chain read carries its window and all_series, told
/// apart from the underlying's own quote want (ruling 821, the v29 plan's
/// item E9); a reader asking outside it widens it to the union, asked again
/// under the same want.
#[tokio::test(flavor = "multi_thread")]
async fn a_chain_want_carries_its_window_and_is_told_apart() {
    let h = harness();
    let mut wanted = h.bus.subscribe_every(service::OBSERVATIONS_WANTED);
    let read = |all_series: bool, from: &str, to: &str| {
        tokio::task::block_in_place(|| {
            h.lake.read(
                ReadRequest {
                    data_type: DataType::Quote,
                    subjects: subjects(ES),
                    kinds: vec![],
                    interval_ns: 0,
                    sources: None,
                    at_ns: 0,
                    business_date: String::new(),
                    valid_from_ns: 0,
                    valid_until_ns: 0,
                    as_of_ns: 0,
                    page_size: 0,
                    cursor: String::new(),
                    after: None,
                    tenors: vec![],
                    published_as_of_ns: 0,
                    series_keys: vec![],
                    all_series,
                    dates: None,
                    window: crate::read::Window {
                        from: meridian_domain::date::optional("from", from).unwrap(),
                        to: meridian_domain::date::optional("to", to).unwrap(),
                    },
                    fields: Vec::new(),
                },
                &envelope("signal-1"),
            )
        })
        .unwrap()
    };
    read(true, "2026-12-18", "2026-12-18");
    let chain = next_want(&mut wanted).await.expect("a chain want");
    assert!(chain.all_series);
    assert_eq!(
        (chain.expiration_from.as_str(), chain.expiration_to.as_str()),
        ("2026-12-18", "2026-12-18")
    );
    read(false, "", "");
    let own = next_want(&mut wanted)
        .await
        .expect("the underlying's own want");
    assert!(!own.all_series && own.expiration_from.is_empty());
    assert_ne!(own.want_id, chain.want_id, "told apart");
    // The same window again: coalesced, nothing published.
    read(true, "2026-12-18", "2026-12-18");
    assert!(next_want(&mut wanted).await.is_none());
    // A wider one: the same want, its window the union.
    read(true, "2026-11-20", "2026-11-20");
    let widened = next_want(&mut wanted).await.expect("the want asked again");
    assert_eq!(widened.want_id, chain.want_id);
    assert_eq!(
        (
            widened.expiration_from.as_str(),
            widened.expiration_to.as_str()
        ),
        ("2026-11-20", "2026-12-18")
    );
}

const SPX: &str = "INS-01JC28SPX0000000000000001";

/// A listed series under `underlying`, keyed by `key` and expiring on
/// `date`: a future where it names its product code (its last trade date
/// its expiry), else an option.
fn listed(underlying: &str, key: Vec<Identifier>, date: &str, future: bool) -> Observation {
    let row_key = format!(
        "series:{}",
        key.iter().map(|k| k.value.as_str()).collect::<String>()
    );
    let mut fields = vec![field("underlying_instrument_id", underlying)];
    if future {
        fields.push(field("product_code", "ES"));
        fields.push(field("last_trade_date", date));
    } else {
        fields.push(field("put_or_call", "call"));
        fields.push(field("expiration_date", date));
    }
    Observation::Series(ListedSeries {
        meta: meta(&row_key, underlying, key, ""),
        template_id: "TPL-LISTED".into(),
        template_version: "1".into(),
        fields,
        instrument_id: String::new(),
    })
}

fn ticker(value: &str) -> Vec<Identifier> {
    vec![Identifier {
        scheme: "ticker".into(),
        value: value.into(),
        source: "XCME".into(),
        ..Default::default()
    }]
}

/// Rulings 856, 858 and 859: an underlying's expirations read from the
/// lake's listing alone, each date once in date order with its series
/// counted; narrowed by window and listed type -- a future by its product
/// code, an option on a future record a future option; an adjustment
/// counted at its new expiry only; refused naming the field; a reader not
/// entitled named in unanswered; nothing listed answered as ListSeries
/// answers, its source asked.
#[tokio::test(flavor = "multi_thread")]
async fn an_underlyings_expirations_are_read_from_the_listing() {
    use meridian_domain::v1::{ListExpirationsReply, ListExpirationsRequest, UnansweredReason};
    let h = harness();
    let mut rows = Vec::new();
    for (day, strikes) in [("2026-11-20", 3), ("2026-12-18", 2), ("2027-01-15", 1)] {
        for strike in 0..strikes {
            let key = format!(
                "AAPL  {}C00{:03}000",
                &day[2..].replace('-', ""),
                200 + strike
            );
            rows.push(listed(AAPL, osi(&key), day, false));
        }
    }
    rows.push(listed(SPX, ticker("ESZ6"), "2026-12-18", true));
    rows.push(listed(SPX, ticker("ESH7"), "2027-03-19", true));
    rows.push(listed(
        SPX,
        osi("SPX   261218C05000000"),
        "2026-12-18",
        false,
    ));
    rows.push(listed(ES, ticker("ESZ6 C5000"), "2026-12-18", false));
    assert_eq!(record(&h, "series", rows).unwrap(), (10, 0, 0));
    // An adjustment: the next version of a November series' key, now
    // expiring in December, counted there alone.
    let moved = listed(AAPL, osi("AAPL  261120C00202000"), "2026-12-18", false);
    assert_eq!(record(&h, "series", vec![moved]).unwrap(), (0, 1, 0));

    let list = |underlying: &str, kind: InstrumentType, from: &str, to: &str, by: &str| {
        tokio::task::block_in_place(|| {
            h.lake.list_expirations(
                ListExpirationsRequest {
                    underlying_id: underlying.into(),
                    instrument_type: kind as i32,
                    expiration_from: from.into(),
                    expiration_to: to.into(),
                },
                &envelope(by),
            )
        })
        .unwrap()
    };
    let dates = |reply: &ListExpirationsReply| -> Vec<(String, u32)> {
        reply
            .expirations
            .iter()
            .map(|e| (e.expiration_date.clone(), e.series_count))
            .collect()
    };
    let every = list(AAPL, InstrumentType::Unspecified, "", "", "signal-1");
    assert_eq!(
        dates(&every),
        [
            ("2026-11-20".to_string(), 2),
            ("2026-12-18".to_string(), 3),
            ("2027-01-15".to_string(), 1)
        ]
    );
    assert!(every.unanswered.is_empty());
    assert_eq!(every.datasets.len(), 1);
    assert_eq!(every.datasets[0].dataset, CHAIN);
    assert!(every.watermark.is_some());
    // A window, inclusive.
    let december = list(
        AAPL,
        InstrumentType::ListedOption,
        "2026-12-01",
        "2026-12-31",
        "signal-1",
    );
    assert_eq!(dates(&december), [("2026-12-18".to_string(), 3)]);
    // A window with series listed only outside it: none, nothing unanswered.
    let empty = list(
        AAPL,
        InstrumentType::Unspecified,
        "2028-01-01",
        "",
        "signal-1",
    );
    assert!(empty.expirations.is_empty() && empty.unanswered.is_empty());
    // By type: the index's futures apart from its options; an option on a
    // future record is a future option.
    let futures = list(SPX, InstrumentType::Future, "", "", "signal-1");
    assert_eq!(
        dates(&futures),
        [("2026-12-18".to_string(), 1), ("2027-03-19".to_string(), 1)]
    );
    let options = list(SPX, InstrumentType::ListedOption, "", "", "signal-1");
    assert_eq!(dates(&options), [("2026-12-18".to_string(), 1)]);
    let on_es = list(ES, InstrumentType::FutureOption, "", "", "signal-1");
    assert_eq!(dates(&on_es), [("2026-12-18".to_string(), 1)]);
    assert!(list(ES, InstrumentType::ListedOption, "", "", "signal-1")
        .expirations
        .is_empty());
    assert!(list(AAPL, InstrumentType::Future, "", "", "signal-1")
        .expirations
        .is_empty());
    // A reader entitled to no dataset of series: named, never an empty list.
    let other = list(AAPL, InstrumentType::Unspecified, "", "", "other-1");
    assert!(other.expirations.is_empty());
    assert_eq!(other.unanswered.len(), 1);
    assert_eq!(
        other.unanswered[0].reason,
        UnansweredReason::NotEntitled as i32
    );

    // Refused naming the field, over the bus as a plugin's sidecar asks.
    let refused = |request: ListExpirationsRequest| {
        let h = &h;
        async move {
            asked::<_, ListExpirationsReply>(
                h,
                service::LIST_EXPIRATIONS,
                "meridian.v1.ListExpirationsRequest",
                request,
            )
            .await
            .map(|_| ())
            .map_err(|said| refused_naming(&said))
        }
    };
    assert_eq!(
        refused(ListExpirationsRequest::default()).await,
        Err(vec!["underlying_id".to_string()])
    );
    assert_eq!(
        refused(ListExpirationsRequest {
            underlying_id: AAPL.into(),
            instrument_type: InstrumentType::Index as i32,
            ..Default::default()
        })
        .await,
        Err(vec!["instrument_type".to_string()])
    );
    assert_eq!(
        refused(ListExpirationsRequest {
            underlying_id: AAPL.into(),
            expiration_from: "2026-12-18".into(),
            expiration_to: "2026-11-20".into(),
            ..Default::default()
        })
        .await,
        Err(vec!["expiration_to".to_string()])
    );
    assert_eq!(
        refused(ListExpirationsRequest {
            underlying_id: AAPL.into(),
            expiration_from: "2026-13-01".into(),
            ..Default::default()
        })
        .await,
        Err(vec!["expiration_from".to_string()])
    );
}

/// Nothing listed for the underlying: answered as ListSeries answers it,
/// its source asked for the chain (W10.7, ruling 856).
#[tokio::test(flavor = "multi_thread")]
async fn nothing_listed_is_answered_as_list_series_answers_it() {
    use meridian_domain::v1::ListExpirationsRequest;
    let h = harness();
    let mut wanted = h.bus.subscribe_every(service::OBSERVATIONS_WANTED);
    let reply = tokio::task::block_in_place(|| {
        h.lake.list_expirations(
            ListExpirationsRequest {
                underlying_id: AAPL.into(),
                ..Default::default()
            },
            &envelope("signal-1"),
        )
    })
    .unwrap();
    assert!(reply.expirations.is_empty());
    assert!(
        reply.unanswered.iter().any(|u| u.dataset == CHAIN),
        "{:?}",
        reply.unanswered
    );
    let want = next_want(&mut wanted)
        .await
        .expect("the chain asked of its source");
    assert!(want.all_series);
}

/// Contract v28, amended 2026-10-30 (W10.5; rulings 847 and 886): a listed
/// series recorded is published on its dataset's subject, so a copy of a
/// chain follows its listing; its record's ID is a read's to fill.
#[tokio::test(flavor = "multi_thread")]
async fn a_listed_series_recorded_is_heard_on_its_datasets_subject() {
    let h = harness();
    let mut heard = h
        .bus
        .subscribe_every(&format!("platform.lake.{CHAIN}.event.series-recorded"));
    record(
        &h,
        "series",
        vec![Observation::Series(series(
            OSI_CALL,
            "call",
            "230",
            "2026-11-20",
        ))],
    )
    .unwrap();
    let event = meridian_domain::v1::SeriesRecordedEvent::decode(
        &tokio::time::timeout(std::time::Duration::from_secs(2), heard.recv())
            .await
            .unwrap()
            .unwrap()
            .envelope
            .payload[..],
    )
    .unwrap();
    let listed = event.series.unwrap();
    assert_eq!(listed.meta.as_ref().unwrap().series_key, osi(OSI_CALL));
    assert!(listed.meta.unwrap().sequence > 0, "as recorded, sequenced");
}

/// Step 3a: a chain's listing per underlying and dataset, from the hot layer
/// once loaded, the same as the record's, and again after a series is
/// recorded (which evicts the key until it is loaded again).
#[tokio::test(flavor = "multi_thread")]
async fn a_chains_listing_from_memory_is_the_records() {
    let record: Arc<crate::MemoryStore> = Arc::new(crate::MemoryStore::new());
    let hot = crate::hot::HotStore::new(record.clone(), crate::hot::Bounds::DEFAULT);
    let h = harness_with(hot.clone());
    record_rows(
        &h,
        vec![Observation::Series(series(
            OSI_CALL,
            "call",
            "230",
            "2026-11-20",
        ))],
    );
    let datasets = [CHAIN.to_string()];
    let subjects = [AAPL.to_string()];
    let sorted = |mut listed: Vec<crate::store::Listed>| {
        listed.sort_by(|a, b| (&a.dataset, &a.series).cmp(&(&b.dataset, &b.series)));
        format!("{listed:?}")
    };
    let read =
        |from: &dyn crate::store::Store| sorted(from.listing(&datasets, &subjects, 0).unwrap());
    crate::hot::noted::begin();
    assert_eq!(read(hot.as_ref()), read(record.as_ref()));
    assert_eq!(crate::hot::noted::take(), (false, "record"));
    hot.load_wanted();
    assert_eq!(read(hot.as_ref()), read(record.as_ref()));
    assert_eq!(crate::hot::noted::take(), (true, "listings"));
    record_rows(
        &h,
        vec![Observation::Series(series(
            OSI_PUT,
            "put",
            "200",
            "2026-12-18",
        ))],
    );
    assert_eq!(read(hot.as_ref()), read(record.as_ref()));
    hot.load_wanted();
    crate::hot::noted::begin();
    assert_eq!(read(hot.as_ref()), read(record.as_ref()));
    assert!(crate::hot::noted::take().0, "loaded again: memory answers");
}

fn record_rows(h: &Harness, rows: Vec<Observation>) {
    record(h, "series", rows).unwrap();
}
