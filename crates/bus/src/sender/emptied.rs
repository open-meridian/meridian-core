//! The fields of a request's own message a sidecar always clears, refused
//! where a plugin's request sets one (M5 3.4, step 5; 3.5): the `empty` rows
//! of [`crate::bus_tables::STAMPED`]. Core alone says when an identifier
//! holds, which version of a plugin sent a row, and when.
//!
//! One impl a request that carries one, here; conductor-bin's parity test
//! walks the contract's descriptors and holds each to it and to its store's
//! call.

use meridian_domain::v1::{
    Identifier, ListQuotesRequest, ListSeriesRequest, ListStatisticsRequest, ListTradesRequest,
    ObservationMeta, Party, ProposeOrderRequest, RecordAccountFiguresRequest, RecordBreakRequest,
    RecordHoldingRequest, RecordHoldingsStatementRequest, RenewWantsRequest,
    ReportExecutionRequest, RequestSeriesRecordsRequest, ResolveCompanyRequest,
    ResolveIdentifierRequest, ResolveVenueRequest, RunJobRequest, StatementFigures,
};

use super::{stamped, Field};

/// A message carrying fields its sidecar always clears.
pub trait Emptied {
    /// The first of them that is set, by its path in the message; no path is
    /// made where none is.
    fn set(&self) -> Option<String>;
}

/// Whether a plugin's request leaves empty every field its sidecar clears,
/// `meta` its envelope's; else its refusal, naming the first set one by its
/// path and no value, counted as the envelope's core-only fields are
/// ([`Field::Empty`]). A component's request passes.
///
/// Asked once the message is decoded and before anything of it is looked up
/// or recorded; a batch is one message, asked whole.
pub fn emptied(meta: Option<&crate::MessageMeta>, message: &impl Emptied) -> Result<(), String> {
    match message.set() {
        None => Ok(()),
        Some(path) => stamped(meta, || path, Field::Empty { set: true }),
    }
}

/// The first of `items` holding a set field, as `list[i].path`.
pub fn first_in<'a, T: Emptied + 'a>(
    list: &str,
    items: impl IntoIterator<Item = &'a T>,
) -> Option<String> {
    let mut items = items.into_iter().enumerate();
    items.find_map(|(i, item)| item.set().map(|path| format!("{list}[{i}].{path}")))
}

impl Emptied for Identifier {
    fn set(&self) -> Option<String> {
        let field = match (self.valid_from_ns, self.valid_until_ns) {
            (0, 0) => return None,
            (0, _) => "valid_until_ns",
            _ => "valid_from_ns",
        };
        Some(field.to_string())
    }
}

impl Emptied for ObservationMeta {
    fn set(&self) -> Option<String> {
        if self.sent_at_ns != 0 {
            return Some("sent_at_ns".to_string());
        }
        let source = self.source.as_ref();
        if source.is_some_and(|source| !source.plugin_version.is_empty()) {
            return Some("source.plugin_version".to_string());
        }
        first_in("series_key", &self.series_key)
    }
}

impl Emptied for Party {
    fn set(&self) -> Option<String> {
        first_in("identifiers", &self.identifiers)
    }
}

impl Emptied for StatementFigures {
    fn set(&self) -> Option<String> {
        let mut held = self.collateral.iter().enumerate();
        held.find_map(|(i, held)| {
            first_in("unresolved_identifiers", &held.unresolved_identifiers)
                .map(|path| format!("collateral[{i}].{path}"))
        })
    }
}

/// The requests whose one list of identifiers is at their top.
macro_rules! identifiers_of {
    ($($request:ident . $list:ident),* $(,)?) => {$(
        impl Emptied for $request {
            fn set(&self) -> Option<String> {
                first_in(stringify!($list), &self.$list)
            }
        }
    )*};
}

identifiers_of! {
    ListQuotesRequest.series_keys,
    ListSeriesRequest.series_keys,
    ListStatisticsRequest.series_keys,
    ListTradesRequest.series_keys,
    ProposeOrderRequest.parties,
    RecordBreakRequest.unresolved_identifiers,
    RecordHoldingRequest.unresolved_identifiers,
    RecordHoldingsStatementRequest.figures,
    ResolveCompanyRequest.identifiers,
    ResolveIdentifierRequest.identifiers,
    ResolveVenueRequest.identifiers,
}

impl Emptied for RenewWantsRequest {
    fn set(&self) -> Option<String> {
        let mut wants = self.wants.iter().enumerate();
        wants.find_map(|(i, want)| {
            first_in("series_keys", &want.series_keys).map(|path| format!("wants[{i}].{path}"))
        })
    }
}

impl Emptied for RequestSeriesRecordsRequest {
    fn set(&self) -> Option<String> {
        let mut series = self.series.iter().enumerate();
        series.find_map(|(i, want)| {
            first_in("series_key", &want.series_key).map(|path| format!("series[{i}].{path}"))
        })
    }
}

impl Emptied for RunJobRequest {
    fn set(&self) -> Option<String> {
        let mut chains = self.job.iter().flat_map(|job| &job.chains).enumerate();
        chains.find_map(|(i, chain)| {
            first_in("series_keys", &chain.series_keys)
                .map(|path| format!("job.chains[{i}].{path}"))
        })
    }
}

impl Emptied for ReportExecutionRequest {
    fn set(&self) -> Option<String> {
        let counterparty = self.counterparty.as_ref().and_then(Party::set);
        counterparty
            .map(|path| format!("counterparty.{path}"))
            .or_else(|| first_in("parties", &self.parties))
    }
}

impl Emptied for RecordAccountFiguresRequest {
    fn set(&self) -> Option<String> {
        let mut agreements = self.agreements.iter().enumerate();
        agreements.find_map(|(i, agreement)| {
            let path = agreement.figures.as_ref().and_then(StatementFigures::set)?;
            Some(format!("agreements[{i}].figures.{path}"))
        })
    }
}
