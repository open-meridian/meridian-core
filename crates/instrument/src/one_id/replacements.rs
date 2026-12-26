//! The replacements as every role hears and reads them (W3.8, W3.22).

use meridian_changes::PAGE_MOST;
use meridian_domain::v1::{InstrumentRecord, InstrumentReplacedEvent, ListReplacementsReply};
use prost::Message;

use crate::record::to_wire;
use crate::store::{ReplacementKept, Result, Store};

/// A replacement as every role hears and reads it (W3.8, W3.22): the record
/// it became as it stands now.
pub fn replacement_event(
    store: &dyn Store,
    kept: &ReplacementKept,
) -> Result<InstrumentReplacedEvent> {
    let became = crate::replace::current(store, &kept.replaced_by)?;
    let instrument = store.by_id(&became)?.map(|record| to_wire(&record));
    Ok(InstrumentReplacedEvent {
        replaced_instrument_id: kept.replaced_id.clone(),
        instrument: instrument.or_else(|| {
            Some(InstrumentRecord {
                instrument_id: became,
                ..Default::default()
            })
        }),
        replaced_at_ns: kept.replaced_at_ns,
        cause: kept.cause,
        sequence: kept.sequence,
    })
}

/// The most replacements of a page, whatever their size: a reader waits for
/// an answer a few seconds, the lake three, and each record this store does
/// not hold is read for it, at some twelve round trips to its database.
const MOST: usize = 100;

/// W3.22: the replacements after a sequence, a page at most, and the sequence
/// of the last sent: what a reader asks after next. Each carries its whole
/// record, so a page ends at [`PAGE_MOST`] encoded too, which the bus
/// carries, and holds at least one whatever its size.
pub fn list_replacements(store: &dyn Store, after_sequence: i64) -> Result<ListReplacementsReply> {
    let mut page = ListReplacementsReply {
        sequence: after_sequence.max(0),
        ..Default::default()
    };
    // The sequence, then each event: a tag and a length before its own bytes.
    let mut encoded = 11;
    for kept in store.replacements_after(page.sequence, MOST)? {
        let event = replacement_event(store, &kept)?;
        encoded += event.encoded_len() + 6;
        if encoded > PAGE_MOST && !page.replacements.is_empty() {
            break;
        }
        page.sequence = kept.sequence;
        page.replacements.push(event);
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use crate::one_id::version_of;
    use crate::store::{Asked, Field, Identifier, Instrument, Offer, Source};

    /// A record of several identifiers, a source to each value, and offers.
    fn full(id: &str) -> Instrument {
        let schemes = ["share_class_figi", "isin", "cusip", "ticker", "lei"];
        let asked = |scheme: &str| Asked {
            scheme: scheme.into(),
            value: format!("{scheme}-{id}"),
            source: "reference-data-1".into(),
        };
        let source = |field, identifier| Source {
            field,
            identifier,
            source: "reported by reference-data-1".into(),
            person: String::new(),
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            instance_id: "reference-data-1".into(),
            recorded_at_ns: 1,
            note: String::new(),
        };
        let identifiers = schemes.map(|scheme| Identifier {
            scheme: scheme.into(),
            value: format!("{scheme}-{id}"),
            source: "reference-data-1".into(),
            valid_from_ns: 1,
            valid_to_ns: None,
            trading_currency: String::new(),
        });
        let mut sources = vec![source(Field::Description, None)];
        sources.extend(schemes.map(|scheme| source(Field::Identifier, Some(asked(scheme)))));
        let offer = |n: usize| Offer {
            field: Field::Description,
            value: format!("{id} AS ITS VENDOR {n} DESCRIBES IT"),
            identifier: None,
            source: format!("reported by reference-data-{n}"),
            instance_id: format!("reference-data-{n}"),
            offered_at_ns: 1,
            valid_until_ns: 0,
            provenance: Vec::new(),
            path: String::new(),
        };
        Instrument {
            instrument_id: id.into(),
            identifiers: identifiers.into(),
            asset_class: "ASSET_CLASS_EQUITY".into(),
            currency: "USD".into(),
            description: format!("{id} HOLDINGS INCORPORATED"),
            version: 1,
            sources,
            offers: (0..5).map(offer).collect(),
            ..Default::default()
        }
    }

    fn held(store: &dyn Store, record: Instrument) {
        let first = version_of(&record, "mint", Vec::new(), "", 1);
        let key = record.instrument_id.clone();
        store.mint(record, &key, first).unwrap();
    }

    /// Every page from the first, as a reader pages on.
    fn pages(store: &dyn Store) -> Vec<ListReplacementsReply> {
        let mut pages: Vec<ListReplacementsReply> = Vec::new();
        loop {
            let after = pages.last().map_or(0, |page| page.sequence);
            let page = list_replacements(store, after).unwrap();
            if page.replacements.is_empty() {
                assert_eq!(page.sequence, after);
                return pages;
            }
            let last = page.replacements.last().unwrap().sequence;
            assert_eq!(page.sequence, last, "that of the last sent");
            pages.push(page);
        }
    }

    fn replaced(pages: &[ListReplacementsReply]) -> Vec<String> {
        let events = pages.iter().flat_map(|page| &page.replacements);
        events.map(|e| e.replaced_instrument_id.clone()).collect()
    }

    #[test]
    fn a_long_list_is_answered_in_pages_the_bus_carries() {
        let store = MemoryStore::new();
        let names: Vec<String> = (0..150).map(|n| format!("LCL-{n:04}")).collect();
        for (n, name) in names.iter().enumerate() {
            let mut stays = full(&format!("INS-{n:04}"));
            // A hundred of these are past what a page may weigh.
            stays.description = "x".repeat(PAGE_MOST / 80);
            store.replace(name, &stays.instrument_id, 1).unwrap();
            held(&store, stays);
        }
        let pages = pages(&store);
        assert!(pages[0].replacements.len() < MOST, "ended by its bytes");
        for page in &pages {
            assert!(page.encoded_len() <= PAGE_MOST, "{}", page.encoded_len());
        }
        assert_eq!(replaced(&pages), names, "each once, to the last");
    }

    #[test]
    fn a_page_holds_a_hundred_at_most_and_one_at_least() {
        let store = MemoryStore::new();
        let names: Vec<String> = (0..101).map(|n| format!("LCL-{n:04}")).collect();
        for name in &names {
            store.replace(name, "INS-BARE", 1).unwrap();
        }
        let bare = pages(&store);
        let sizes = bare.iter().map(|page| page.replacements.len());
        assert_eq!(sizes.collect::<Vec<_>>(), [100, 1]);
        assert_eq!(replaced(&bare), names);
    }

    /// Named as the bound was at first: a hundred is held above. One longer
    /// than a page is sent alone.
    #[test]
    fn a_page_holds_a_thousand_at_most_and_one_at_least() {
        let store = MemoryStore::new();
        let mut long = full("INS-LONG");
        long.description = "x".repeat(PAGE_MOST);
        held(&store, long);
        for name in ["LCL-1", "LCL-2"] {
            store.replace(name, "INS-LONG", 1).unwrap();
        }
        let long = pages(&store);
        assert_eq!(long.len(), 2);
        assert_eq!(replaced(&long), ["LCL-1", "LCL-2"]);
    }
}
