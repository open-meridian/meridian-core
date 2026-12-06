//! Answering instrument questions from the deployment's own records.
//!
//! W3.1 turns a set of identifiers into one record, a record minted for the
//! set, or a miss. W3.6 turns a record's ID into the record, so a holding can
//! be shown with a name and the book can read its asset class and currency.
//! W3.2 lists the conflict a connector reports.
//!
//! # One identifier in common is one security (contract v10)
//!
//! Every record the deployment holds is searched, the records it minted
//! included: a custody plugin's symbol and a market-data plugin's FIGI meet
//! one record once either record carries both. On a match, the set's other
//! identifiers join the record, each with the reporting instance as its
//! source, where no other record carries them. A contradiction -- the set's
//! identifiers meeting two records, by one tier or across tiers -- is not a
//! match: nothing joins, the resolve is a miss, and the conflict is listed for
//! a person, who merges what they say is one security (W3.13). That is the
//! platform's ruled rule brought inside the deployment (the spec's Q4).
//!
//! A set nothing matched is answered with a record minted for it (W3.7), the
//! same one for the same set however often and however concurrently it is
//! asked, so the holding can be recorded and counted at once.
//!
//! # Strongest first, and ambiguity is not a tiebreak
//!
//! A global scheme is tried before a source-scoped symbol, because a brokerage
//! symbol means nothing outside its own namespace. Within a tier, more than one
//! candidate is a miss rather than a choice; an ambiguous tier does not fall
//! through to a weaker one either.
//!
//! # What a source states is offered, never in force
//!
//! An asset class, a currency or a description a plugin sends with its resolve
//! is kept on the record as an offer, with the instance as its source, in force
//! only when a person accepts it (W3.10; the spec's Q6).
//!
//! The instrument picker is not a plugin: a person chose the platform's
//! candidate, and what that candidate states is put in force where the record
//! holds no value for the field, as theirs through the picker; it is offered
//! only where it differs from a value the record already holds (ruling 832).
//!
//! # Every date the store holds (contract v19, decisions/034)
//!
//! Each identifier on a record keeps its window, and one that leaves a record
//! has its window closed, never deleted, so a resolve as of a date answers the
//! record that held the identifier then. One joining a record opens its
//! window where the last window of that identifier on any record closed --
//! from the start where none ever did -- so no date answers two records for
//! one identifier, and none falls between them. A conflict a resolve met is
//! listed with the reason ambiguous, flagged for a person and never escalated
//! (W3.4); asked read-only, as `reporting` asks, nothing is minted, joined,
//! offered or listed (W3.1).

use meridian_domain::v1::{
    AssetClass, MissReason, MissingInstrumentDetectedEvent, ProvisionalReason,
    ResolveIdentifierReply, ResolveIdentifierRequest, ResolveInstrumentReply,
    ResolveInstrumentRequest,
};

use meridian_symbology::rank;

use crate::ids;
use crate::record::{asked_from_wire, asset_class_name, is_currency, to_wire};
use crate::replace::current;
use crate::store::{
    Asked, Change, Conflict, Field, Identifier, IdentifierSet, Instrument, Offer, Result, Source,
    Stood, Store, Version, Written,
};

/// What a resolve answered, and the record it changed to answer it.
#[derive(Debug, Clone)]
pub struct Resolution {
    pub reply: ResolveIdentifierReply,

    /// The record at its new version, when this resolve minted it, joined an
    /// identifier to it, or kept a new offer on it: the caller announces it
    /// (W3.5). `None` when nothing changed.
    pub changed: Option<Instrument>,
}

/// W3.1 — which record this identifier set meant, on that date; or, when
/// nothing did, a provisional record minted for it (W3.7), the platform not
/// asked -- as a deployment that cannot reach it answers.
///
/// `instance_id` is the plugin instance asking, the source of every
/// identifier it joins and every value it offers. `now_ns` is when, passed in
/// so a test controls time.
pub fn resolve_identifier(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
) -> Result<Resolution> {
    match resolve_matched(store, request, instance_id, now_ns)? {
        Matched::Answered(resolution) => Ok(*resolution),
        Matched::Unmatched(asked) => {
            let list = crate::one_id::licence(store);
            let said = if crate::one_id::sendable(&asked, &list).is_empty() {
                PlatformSaid::NotAsked
            } else {
                PlatformSaid::Unreachable
            };
            resolve_unmatched(store, request, asked, instance_id, now_ns, said)
        }
    }
}

/// The ISO 4217 code a resolve names a currency by, where it names one: the
/// miss the store asks the platform's master about by W3.3 before anything
/// is matched or minted (W3.1, contract v20).
pub fn currency_code(request: &ResolveIdentifierRequest) -> Option<String> {
    request
        .identifiers
        .iter()
        .find(|identifier| identifier.scheme == "iso4217" && !identifier.value.trim().is_empty())
        .map(|identifier| identifier.value.trim().to_uppercase())
}

/// The platform's own ID a resolve names a record the master holds by:
/// the instrument picker's candidate, pulled by it (W3.33, W3.3). Only an
/// `INS-` value with no source is one.
pub fn platform_id(request: &ResolveIdentifierRequest) -> Option<String> {
    request
        .identifiers
        .iter()
        .find(|identifier| {
            identifier.scheme == meridian_symbology::GLOBAL_ID
                && identifier.source.is_empty()
                && identifier.value.trim().starts_with("INS-")
        })
        .map(|identifier| identifier.value.trim().to_string())
}

/// The resolve without the platform's own ID: what is matched, joined and
/// sent on. The ID names the record to pull and is never an identifier of
/// it (the spec's requirement 2).
pub fn without_platform_id(request: &ResolveIdentifierRequest) -> ResolveIdentifierRequest {
    let mut request = request.clone();
    request
        .identifiers
        .retain(|identifier| identifier.scheme != meridian_symbology::GLOBAL_ID);
    request
}

/// The record the deployment holds under an ID, as it is now, answered as
/// held with nothing written; `None` where it holds none.
pub fn held_under(store: &dyn Store, instrument_id: &str) -> Result<Option<Resolution>> {
    let became = current(store, instrument_id)?;
    Ok(store
        .by_id(&became)?
        .map(|record| unchanged(answered(&record, false))))
}

/// A resolve answered not found, nothing written.
pub fn not_found() -> Resolution {
    unchanged(missed(MissReason::NotFound))
}

/// A resolve whose record the platform's master answered before anything
/// was matched or minted -- a currency by its code (W3.1, contract v20): a
/// record the store matches by the set stands; otherwise the master's
/// record is kept under its own ID (W3.5), the set joined to it.
pub fn resolve_pulled(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
    master: &meridian_domain::v1::InstrumentRecord,
) -> Result<Resolution> {
    match resolve_matched(store, request, instance_id, now_ns)? {
        Matched::Answered(answered) => Ok(*answered),
        Matched::Unmatched(asked) => resolve_unmatched(
            store,
            request,
            asked,
            instance_id,
            now_ns,
            PlatformSaid::Record(Box::new(master.clone())),
        ),
    }
}

/// A picker's candidate the master answered by the platform's ID (W3.33,
/// W3.3), kept: its record under its own ID (W3.5), carrying the
/// identifiers the master's record carries and no other -- what the
/// candidate states beside them is not the platform's word, and is neither
/// matched nor joined. One identifier in common is one security: a
/// provisional record of the deployment's holding one of them is resolved
/// to the master's record first, as the platform's answer for it is (W3.8);
/// where another current record holds one, the conflict is listed for a
/// person and nothing is kept. Found, never minted here, as a currency
/// pulled is (W3.7). Beside the answer, what each resolution did, for the
/// caller to announce.
pub fn resolve_pulled_by_id(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
    master: &meridian_domain::v1::InstrumentRecord,
) -> Result<(Resolution, Vec<crate::one_id::Applied>)> {
    let mut met: Vec<String> = Vec::new();
    let mut meeting: Vec<Asked> = Vec::new();
    for identifier in crate::one_id::master_identifiers(master) {
        // On a record now, as a join's check of other holders reads it.
        for record in store.matching(
            &identifier.scheme,
            &identifier.value,
            &identifier.source,
            i64::MAX / 2,
        )? {
            let became = current(store, &record.instrument_id)?;
            if became == master.instrument_id {
                continue;
            }
            if !met.contains(&became) {
                met.push(became);
            }
            if !meeting.contains(&identifier) {
                meeting.push(identifier.clone());
            }
        }
    }
    let mut resolves = true;
    for instrument_id in &met {
        // A provisional record awaiting its migration line waits for the
        // deployment admin, as it does on the platform's answer for it.
        resolves &= store.by_id(instrument_id)?.is_some_and(|record| {
            record.local.provisional && !crate::reask::awaits_its_line(&record)
        });
    }
    if !resolves {
        let mut records = met;
        records.push(master.instrument_id.clone());
        note(
            store,
            meeting,
            records,
            instance_id,
            now_ns,
            MissReason::Ambiguous,
        )?;
        return Ok((unchanged(missed(MissReason::Ambiguous)), Vec::new()));
    }
    let said = PlatformSaid::Record(Box::new(master.clone()));
    let mut applied = Vec::new();
    for instrument_id in &met {
        applied.push(crate::one_id::apply_answer(
            store,
            instrument_id,
            &said,
            now_ns,
        )?);
    }
    let template = stated_template(store, request);
    let (record, _) = crate::one_id::keep_platform_record(
        store,
        &[],
        master,
        template.as_ref().map(|(template, _)| template),
        stated(request, instance_id, now_ns),
        now_ns,
    )?;
    Ok((
        Resolution {
            reply: answered(&record, false),
            changed: Some(record),
        },
        applied,
    ))
}

/// What the platform said of a set nothing matched (contract v24, W3.4).
#[derive(Debug, Clone, PartialEq)]
pub enum PlatformSaid {
    /// Its `INS-` record: a match, a mint from its own source, or a
    /// near-match minted and flagged for its staff.
    Record(Box<meridian_domain::v1::InstrumentRecord>),
    /// The request queued for its staff's review, nothing matched or minted.
    Pending,
    /// Not reached within the bounded ask.
    Unreachable,
    /// Not asked: nothing on the record is in a scheme the licence list
    /// names (W3.25), the current stage's local record.
    NotAsked,
}

/// A resolve's first half: a record matched, a miss, or nothing matched.
#[derive(Debug, Clone)]
pub enum Matched {
    Answered(Box<Resolution>),
    /// Nothing matched: the set, for the platform to be asked about (W3.4)
    /// before [`resolve_unmatched`] keeps its answer or mints.
    Unmatched(Vec<Asked>),
}

/// W3.1 up to the platform: a match joined, a miss listed, or nothing
/// matched -- the store's lock need not be held across the platform's ask.
pub fn resolve_matched(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
) -> Result<Matched> {
    resolve(store, request, instance_id, now_ns, false)
}

/// W3.1's second half, from contract v24 (the spec's requirements 15 to 17;
/// W3.4, W3.7): the platform's `INS-` record kept from the start and
/// answered; otherwise, the source stating the minimum, a provisional `LCL-`
/// record minted naming its template, its reason said; below the minimum,
/// not found and nothing minted.
pub fn resolve_unmatched(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    asked: Vec<Asked>,
    instance_id: &str,
    now_ns: i64,
    said: PlatformSaid,
) -> Result<Resolution> {
    let template = stated_template(store, request);
    if let PlatformSaid::Record(master) = &said {
        let (record, minted) = crate::one_id::keep_platform_record(
            store,
            &asked,
            master,
            template.as_ref().map(|(template, _)| template),
            stated(request, instance_id, now_ns),
            now_ns,
        )?;
        return Ok(Resolution {
            reply: answered(&record, minted),
            changed: Some(record),
        });
    }
    if !crate::one_id::meets_minimum(request) {
        return Ok(unchanged(missed(MissReason::NotFound)));
    }
    let reason = match said {
        PlatformSaid::Pending => ProvisionalReason::AwaitingStaff,
        PlatformSaid::Unreachable => ProvisionalReason::Unreachable,
        _ => ProvisionalReason::Unspecified,
    };
    mint(store, request, asked, instance_id, now_ns, template, reason)
}

/// The template a resolve's statement names (requirement 16): its class's,
/// its type's where the type is stated under that class.
pub fn stated_template(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
) -> Option<(meridian_domain::v1::SecurityTemplate, bool)> {
    let class = AssetClass::try_from(request.stated_asset_class).unwrap_or(AssetClass::Unspecified);
    let kind = meridian_domain::v1::InstrumentType::try_from(request.stated_instrument_type)
        .ok()
        .filter(|kind| meridian_domain::instrument_type::class_of(*kind) == Some(class))
        .unwrap_or(meridian_domain::v1::InstrumentType::Unspecified);
    crate::one_id::pick(&crate::one_id::catalogue(store), class, kind)
}

/// W3.1 asked read-only (contract v19, approved 2026-10-10): the record the
/// store holds for the date, and nothing written. Nothing matched is a miss,
/// not found, never a record minted; several matched is a miss, ambiguous,
/// with no conflict listed; a match joins nothing and keeps no offer.
pub fn resolve_identifier_read_only(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    now_ns: i64,
) -> Result<Resolution> {
    match resolve(store, request, "", now_ns, true)? {
        Matched::Answered(resolution) => Ok(*resolution),
        Matched::Unmatched(_) => Ok(unchanged(missed(MissReason::NotFound))),
    }
}

fn resolve(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
    read_only: bool,
) -> Result<Matched> {
    let asked: Vec<Asked> = IdentifierSet::new(
        request
            .identifiers
            .iter()
            .map(asked_from_wire)
            .filter(|asked| !asked.scheme.is_empty() && !asked.value.is_empty()),
    )
    .members()
    .to_vec();
    if asked.is_empty() {
        return Ok(Matched::Answered(Box::new(unchanged(missed(
            MissReason::NotFound,
        )))));
    }
    // The platform's own ID is matched where a record carries it, and never
    // written as an identifier of one (the spec's requirement 2): not
    // joined to the record matched, not on a record minted for the rest of
    // the set; a set of nothing else mints nothing.
    let writable: Vec<Asked> = asked
        .iter()
        .filter(|each| each.scheme != meridian_symbology::GLOBAL_ID)
        .cloned()
        .collect();

    let mut tiers: Vec<usize> = asked.iter().map(rank_of).collect();
    tiers.sort_unstable();
    tiers.dedup();

    for tier in tiers {
        let in_tier: Vec<&Asked> = asked.iter().filter(|each| rank_of(each) == tier).collect();
        let mut candidates: Vec<String> = Vec::new();
        let mut meeting: Vec<Asked> = Vec::new();

        for identifier in &in_tier {
            for record in matches(store, identifier, request)? {
                // What it has become, before counting: a record merged into
                // another and the one that stays both carry the identifiers,
                // and they are one record. That holds only because an ID is
                // never reused, so equality of the key is equality of the
                // thing.
                let became = current(store, &record.instrument_id)?;
                if !candidates.contains(&became) {
                    candidates.push(became);
                }
                if !meeting.contains(identifier) {
                    meeting.push((*identifier).clone());
                }
            }
        }

        let answered = match candidates.len() {
            0 => continue,
            1 if read_only => {
                let found = candidates.remove(0);
                let provisional = store
                    .by_id(&found)?
                    .is_some_and(|record| record.local.provisional);
                let mut reply = resolved(found, false);
                reply.provisional = provisional;
                unchanged(reply)
            }
            _ if read_only => unchanged(missed(MissReason::Ambiguous)),
            1 => joined(
                store,
                request,
                &writable,
                candidates.remove(0),
                meeting,
                instance_id,
                now_ns,
            )?,
            _ => {
                // A resolve that met several records: flagged for the
                // deployment's own person, never escalated (W3.4, W3.11).
                note(
                    store,
                    meeting,
                    candidates,
                    instance_id,
                    now_ns,
                    MissReason::Ambiguous,
                )?;
                unchanged(missed(MissReason::Ambiguous))
            }
        };
        return Ok(Matched::Answered(Box::new(answered)));
    }
    if writable.is_empty() {
        return Ok(Matched::Answered(Box::new(unchanged(missed(
            MissReason::NotFound,
        )))));
    }
    Ok(Matched::Unmatched(writable))
}

/// An identifier joining a record (contract v19, W3.5): its window opens
/// where the last window it had on any record closed, so a resolve as of a
/// date before answers the record that held it then; from the start where it
/// was never on a record before, since a deployment keeps no effective dating
/// of its own on the day it first hears of one.
pub(crate) fn window_for(store: &dyn Store, asked: &Asked) -> Result<Identifier> {
    let from = store
        .windows(&asked.scheme, &asked.value, &asked.source)?
        .iter()
        .filter_map(|(_, window)| window.valid_to_ns)
        .max()
        .unwrap_or(0);
    Ok(Identifier {
        scheme: asked.scheme.clone(),
        value: asked.value.clone(),
        source: asked.source.clone(),
        valid_from_ns: from,
        valid_to_ns: None,
        trading_currency: String::new(),
    })
}

/// How a record applied from the platform before contract v10 sources what it
/// held, followed by the platform's version: "the platform, record version 3".
pub const FROM_THE_PLATFORM_BEFORE_V10: &str = "the platform, record version ";

/// Windows that open where this store would never have opened them, reopened
/// from the start: once per store, from its migration, and harmless again.
///
/// A record applied from the platform before contract v10 kept each
/// identifier's window as the platform recorded it, from the day the master
/// learnt the identifier rather than when it began to name the security. A
/// report dated before that day -- a custodian's earlier activity, last
/// month's exchange rate -- met no record, and a record was minted beside the
/// one held (the product owner's deployment, 2026-10-05 and 2026-10-10:
/// TCH4, ZZCSKM282, USD). This store opens a window from the start, or where
/// another window of the identifier closed ([`window_for`]); a window that
/// does neither, and that no window of the identifier on another security
/// began before, opens from the start. Windows on one security -- a record
/// and those merged into it -- are not another holder's.
///
/// Each record corrected is a new version, a `migrate` naming each window and
/// the date it replaced (decisions/031): a correction recorded, not history
/// rewritten. Answers how many records it corrected.
pub fn open_the_starts(store: &dyn Store, now_ns: i64) -> Result<usize> {
    // Only a window the platform's record gave: one this store opened is
    // from the start or from a close already, and a record written whole
    // by a test or a tool says nothing of where its dates came from.
    let applied = |record: &Instrument, window: &Identifier| {
        record
            .source_of(Field::Identifier, Some(&window.asked()))
            .is_some_and(|source| source.source.starts_with(FROM_THE_PLATFORM_BEFORE_V10))
    };
    let records = store.all()?;
    let mut security = std::collections::HashMap::new();
    for record in &records {
        security.insert(
            record.instrument_id.clone(),
            current(store, &record.instrument_id)?,
        );
    }
    let of = |id: &str| security.get(id).cloned().unwrap_or_else(|| id.to_string());
    let windows: Vec<(String, &Identifier)> = records
        .iter()
        .flat_map(|record| {
            record
                .identifiers
                .iter()
                .map(move |window| (record.instrument_id.clone(), window))
        })
        .collect();

    let mut corrected = 0;
    for record in records.iter() {
        let opens_late = |window: &Identifier| {
            window.valid_from_ns > 0
                && applied(record, window)
                && !windows.iter().any(|(id, other)| {
                    let same = other.scheme == window.scheme
                        && other.value == window.value
                        && other.source == window.source
                        && !std::ptr::eq(*other, window);
                    same && (other.valid_to_ns == Some(window.valid_from_ns)
                        || (other.valid_from_ns <= window.valid_from_ns
                            && of(id) != of(&record.instrument_id)))
                })
        };
        let late: Vec<(usize, i64)> = record
            .identifiers
            .iter()
            .enumerate()
            .filter(|(_, window)| opens_late(window))
            .map(|(at, window)| (at, window.valid_from_ns))
            .collect();
        if late.is_empty() {
            continue;
        }

        let mut fixed = record.clone();
        let mut changes = Vec::new();
        for (at, was) in &late {
            let window = &mut fixed.identifiers[*at];
            window.valid_from_ns = 0;
            changes.push(identifier_change(
                &window.asked(),
                &format!(
                    "on the record from the start; recorded from {}, the date the platform \
                     learnt it",
                    meridian_domain::instrument_type::utc_minute(*was)
                ),
            ));
        }
        fixed.version = record.version + 1;
        fixed.record_time_ns = now_ns;
        let entry = Version {
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            instrument_id: record.instrument_id.clone(),
            version: fixed.version,
            operation: "migrate".into(),
            changes,
            person: String::new(),
            instance_id: String::new(),
            note: "Corrected, not rewritten: each identifier named here was kept from the \
                   date the platform's record began, which said when the platform learnt it, \
                   not when it began to name this security. It names it from the start now, \
                   so a report dated earlier finds this record. No identifier was added or \
                   removed."
                .into(),
            merged_instrument_id: String::new(),
            record_time_ns: now_ns,
        };
        // Somebody wrote it in between: the next start corrects it.
        if store.write(fixed, record.version, entry)? == Written::Stored {
            corrected += 1;
        }
    }
    Ok(corrected)
}

/// One record matched: join the set's other identifiers to it, unless one of
/// them is another record's, which is a contradiction and a miss.
fn joined(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    asked: &[Asked],
    found: String,
    meeting: Vec<Asked>,
    instance_id: &str,
    now_ns: i64,
) -> Result<Resolution> {
    let Some(mut record) = store.by_id(&found)? else {
        // Replaced into something this store does not hold: answer it as it
        // was answered before v10, the ID alone.
        return Ok(unchanged(resolved(found, false)));
    };

    let mut joining = Vec::new();
    // Joined where the record neither holds it now nor held it on the date
    // asked: a statement of a date it was on the record says nothing new.
    for identifier in asked
        .iter()
        .filter(|each| !record.holds(each) && !record.named_at(each, request.as_of_ns))
    {
        let others = holders(store, identifier, request.as_of_ns, &found)?;
        if !others.is_empty() {
            let mut ids = vec![found.clone()];
            ids.extend(others);
            let mut identifiers = meeting.clone();
            identifiers.push(identifier.clone());
            // The resolve met several records through the identifier it
            // would join: ambiguous, as its answer says.
            note(
                store,
                identifiers,
                ids,
                instance_id,
                now_ns,
                MissReason::Ambiguous,
            )?;
            return Ok(unchanged(missed(MissReason::Ambiguous)));
        }
        joining.push(identifier.clone());
    }

    let expected = record.version;
    let mut changes = Vec::new();
    for identifier in &joining {
        record.identifiers.push(window_for(store, identifier)?);
        record.set_source(Source {
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            field: Field::Identifier,
            identifier: Some(identifier.clone()),
            source: reported_by(instance_id),
            person: String::new(),
            instance_id: instance_id.to_string(),
            recorded_at_ns: now_ns,
            note: String::new(),
        });
        changes.push(identifier_change(identifier, &reported_by(instance_id)));
    }
    let (applied, offered) = take_stated(&mut record, stated(request, instance_id, now_ns), now_ns);
    if joining.is_empty() && applied.is_empty() && !offered {
        return Ok(unchanged(answered(&record, false)));
    }
    let operation = if !joining.is_empty() {
        "join"
    } else if !applied.is_empty() {
        "complete"
    } else {
        "offer"
    };
    changes.extend(applied);

    record.version = expected + 1;
    record.record_time_ns = now_ns;
    let entry = Version {
        acting_through_delegation: String::new(),
        client_name: String::new(),
        prepared_call_id: String::new(),
        instrument_id: record.instrument_id.clone(),
        version: record.version,
        operation: operation.into(),
        changes,
        person: picker_person(instance_id).to_string(),
        instance_id: instance_id.to_string(),
        note: String::new(),
        merged_instrument_id: String::new(),
        record_time_ns: now_ns,
    };
    match store.write(record.clone(), expected, entry)? {
        Written::Stored => Ok(Resolution {
            reply: answered(&record, false),
            changed: Some(record),
        }),
        // Somebody wrote it in between: the match stands, and the identifiers
        // join on the next report rather than over a version not read.
        Written::Stale { .. } | Written::Missing => Ok(unchanged(answered(&record, false))),
    }
}

/// W3.7 — nothing matched and no `INS-` record answered: mint a provisional
/// record for the set naming its template, or answer the one minted for it
/// already.
fn mint(
    store: &dyn Store,
    request: &ResolveIdentifierRequest,
    asked: Vec<Asked>,
    instance_id: &str,
    now_ns: i64,
    template: Option<(meridian_domain::v1::SecurityTemplate, bool)>,
    reason: ProvisionalReason,
) -> Result<Resolution> {
    let set = IdentifierSet::new(asked.clone());
    let instrument_id = ids::local(now_ns);
    let mut candidate = Instrument {
        instrument_id: instrument_id.clone(),
        identifiers: asked
            .iter()
            .map(|identifier| window_for(store, identifier))
            .collect::<Result<Vec<_>>>()?,
        asset_class: String::new(),
        currency: String::new(),
        exchange_mic: String::new(),
        description: String::new(),
        lifecycle_state: "INSTRUMENT_LIFECYCLE_STATE_ACTIVE".into(),
        version: 1,
        valid_from_ns: 0,
        record_time_ns: now_ns,
        instrument_type: String::new(),
        money_market_fund: String::new(),
        binary_event_contract: String::new(),
        listed_terms: String::new(),
        listing_venue_id: String::new(),
        sources: asked
            .iter()
            .map(|identifier| Source {
                acting_through_delegation: String::new(),
                client_name: String::new(),
                prepared_call_id: String::new(),
                field: Field::Identifier,
                identifier: Some(identifier.clone()),
                source: reported_by(instance_id),
                person: String::new(),
                instance_id: instance_id.to_string(),
                recorded_at_ns: now_ns,
                note: String::new(),
            })
            .collect(),
        offers: Vec::new(),
        ..Default::default()
    };
    let (applied, _) = take_stated(&mut candidate, stated(request, instance_id, now_ns), now_ns);
    let proposed = match &template {
        Some((_, true)) => {
            meridian_domain::v1::InstrumentType::try_from(request.stated_instrument_type)
                .map(|kind| meridian_domain::instrument_type::name(kind).to_string())
                .unwrap_or_default()
        }
        _ => String::new(),
    };
    candidate.local =
        crate::one_id::provisional_state(&candidate, template.as_ref(), reason, &proposed, now_ns);
    let first = Version {
        acting_through_delegation: String::new(),
        client_name: String::new(),
        prepared_call_id: String::new(),
        instrument_id: instrument_id.clone(),
        version: 1,
        operation: "mint".into(),
        changes: asked
            .iter()
            .map(|identifier| identifier_change(identifier, &reported_by(instance_id)))
            .chain(applied)
            .collect(),
        person: picker_person(instance_id).to_string(),
        instance_id: instance_id.to_string(),
        note: String::new(),
        merged_instrument_id: String::new(),
        record_time_ns: now_ns,
    };

    // A set given again after its identifiers left the record minted for it
    // (contract v19): a new record, keyed by where its windows open, so it
    // never meets the old one and two racing resolves still meet one.
    let opened = candidate
        .identifiers
        .iter()
        .map(|identifier| identifier.valid_from_ns)
        .max()
        .unwrap_or(0);
    let key = if opened > 0 {
        format!("{}@{opened}", set.key())
    } else {
        set.key()
    };
    let (record, stood) = store.mint(candidate, &key, first)?;
    match stood {
        Stood::Minted => Ok(Resolution {
            reply: answered(&record, true),
            changed: Some(record),
        }),
        Stood::AlreadyHeld => {
            let became = current(store, &record.instrument_id)?;
            let mut reply = resolved(became.clone(), false);
            reply.provisional = store
                .by_id(&became)?
                .is_some_and(|held| held.local.provisional);
            Ok(unchanged(reply))
        }
    }
}

/// W3.2 — a connector reports an ambiguous resolve: list the conflict if its
/// identifiers meet more than one record, and say whether they did.
pub fn conflict_reported(
    store: &dyn Store,
    event: &MissingInstrumentDetectedEvent,
    now_ns: i64,
) -> Result<bool> {
    let mut ids: Vec<String> = Vec::new();
    let mut meeting: Vec<Asked> = Vec::new();
    for identifier in &event.identifiers {
        let asked = asked_from_wire(identifier);
        for record in store.matching(&asked.scheme, &asked.value, &asked.source, event.as_of_ns)? {
            let became = current(store, &record.instrument_id)?;
            if !ids.contains(&became) {
                ids.push(became);
            }
            if !meeting.contains(&asked) {
                meeting.push(asked.clone());
            }
        }
    }
    if ids.len() < 2 {
        return Ok(false);
    }
    // A connector's ambiguous resolve: flagged for a person (W3.2, W3.11).
    note(
        store,
        meeting,
        ids,
        &event.publisher_instance_id,
        if event.observed_at_ns > 0 {
            event.observed_at_ns
        } else {
            now_ns
        },
        MissReason::Ambiguous,
    )?;
    Ok(true)
}

/// W3.6 — the record behind an ID: its values with their sources, and the
/// offers beside them.
///
/// `as_of_ns` does not select which record: an ID is never reused. A record
/// merged into another answers the one that stays, whose `instrument_id` is
/// not the one asked about: that difference is how a reader holding the
/// merged ID learns what it became.
pub fn resolve_instrument(
    store: &dyn Store,
    request: &ResolveInstrumentRequest,
) -> Result<ResolveInstrumentReply> {
    let became = current(store, &request.instrument_id)?;
    let record = store.by_id(&became)?.as_ref().map(to_wire);
    Ok(ResolveInstrumentReply {
        found: record.is_some(),
        instrument: record,
    })
}

/// The records this identifier meets on the date, the request's venue and
/// currency admitting them.
fn matches(
    store: &dyn Store,
    identifier: &Asked,
    request: &ResolveIdentifierRequest,
) -> Result<Vec<Instrument>> {
    Ok(store
        .matching(
            &identifier.scheme,
            &identifier.value,
            &identifier.source,
            request.as_of_ns,
        )?
        .into_iter()
        .filter(|record| qualifies(record, identifier, request))
        .collect())
}

/// The records other than `found`, as they are now, carrying `identifier` on
/// the date.
fn holders(
    store: &dyn Store,
    identifier: &Asked,
    as_of_ns: i64,
    found: &str,
) -> Result<Vec<String>> {
    let mut others = Vec::new();
    for record in store.matching(
        &identifier.scheme,
        &identifier.value,
        &identifier.source,
        as_of_ns,
    )? {
        let became = current(store, &record.instrument_id)?;
        if became != found && !others.contains(&became) {
            others.push(became);
        }
    }
    Ok(others)
}

/// Whether the request's venue and currency admit this match.
///
/// They narrow a source-scoped symbol, the identifier that needs narrowing: the
/// same ticker trades in several places. They do not narrow a global
/// identifier, which is unique already. A record that names no venue or no
/// currency yet -- one this deployment minted, until a person completes it --
/// is not narrowed by what it does not say.
fn qualifies(record: &Instrument, identifier: &Asked, request: &ResolveIdentifierRequest) -> bool {
    if identifier.source.is_empty() {
        return true;
    }
    let venue_ok = request.exchange_mic.is_empty()
        || record.exchange_mic.is_empty()
        || request.exchange_mic == record.exchange_mic;
    let currency_ok = request.currency.is_empty()
        || record.currency.is_empty()
        || request.currency == record.currency;
    venue_ok && currency_ok
}

/// What the plugin's source stated, as offers (the spec's Q6). Only what it
/// can be: a class the enum defines, a currency that is a code. The currency
/// keeps its provenance (contract v23, W3.1): an entry the plugin sent for
/// `stated_currency` is kept with the offer, encoded as it arrived, and the
/// offer's words say how it came -- supplied by the person, derived by the
/// rule -- never presenting it as the source's.
pub(crate) fn stated(
    request: &ResolveIdentifierRequest,
    instance_id: &str,
    now_ns: i64,
) -> Vec<Offer> {
    let words = format!("stated by {instance_id}");
    let offer = |field: Field, value: String| Offer {
        field,
        value,
        identifier: None,
        source: words.clone(),
        instance_id: instance_id.to_string(),
        offered_at_ns: now_ns,
        valid_until_ns: 0,
        provenance: Vec::new(),
        path: String::new(),
    };
    let mut offers = Vec::new();
    if let Ok(class) = AssetClass::try_from(request.stated_asset_class) {
        if class != AssetClass::Unspecified {
            offers.push(offer(Field::AssetClass, asset_class_name(class as i32)));
        }
    }
    let currency = request.stated_currency.trim();
    if is_currency(currency) {
        let mut stated = offer(Field::Currency, currency.to_string());
        if let Some(entry) = request
            .provenance
            .iter()
            .find(|entry| entry.field == STATED_CURRENCY)
        {
            stated.source = provenance_words(entry, instance_id);
            stated.provenance = prost::Message::encode_to_vec(entry);
        }
        offers.push(stated);
    }
    let description = request.stated_description.trim();
    if !description.is_empty() {
        offers.push(offer(Field::Description, description.to_string()));
    }
    // A type, only under the class the source stated beside it (contract
    // v11): a statement that contradicts itself offers nothing a person could
    // accept.
    if let Ok(kind) = meridian_domain::v1::InstrumentType::try_from(request.stated_instrument_type)
    {
        let under = meridian_domain::instrument_type::class_of(kind);
        if under.is_some_and(|class| class as i32 == request.stated_asset_class) {
            offers.push(offer(
                Field::InstrumentType,
                meridian_domain::instrument_type::name(kind).to_string(),
            ));
        }
    }
    // Contract v30 (W3.1; ruling 1035): an event contract's terms as its
    // venue gives them, its payout perhaps unstated; [`take_stated`] records
    // its category the first time and offers the rest.
    if let Some(contract) = request.stated_binary_event_contract.as_ref() {
        offers.push(offer(
            Field::BinaryEventContract,
            meridian_domain::instrument_type::contract_to_text(contract),
        ));
    }
    offers
}

/// The path of the one value a resolve's provenance is for (contract v23).
pub const STATED_CURRENCY: &str = "stated_currency";

/// How a currency the plugin closed came to be, in words a person reads
/// beside the offer: the person who supplied it, the rule that derived it, or
/// the source and record it was read from.
fn provenance_words(entry: &meridian_pb::v1::Provenance, instance_id: &str) -> String {
    use meridian_pb::v1::ProvenanceKind;
    match ProvenanceKind::try_from(entry.kind) {
        Ok(ProvenanceKind::Supplied) => {
            format!("supplied by {} on {instance_id}'s page", entry.person)
        }
        Ok(ProvenanceKind::Derived) => format!("derived by {instance_id}'s rule: {}", entry.rule),
        Ok(ProvenanceKind::SecondSource) => {
            format!("stated by {}, {instance_id}'s second source", entry.source)
        }
        Ok(ProvenanceKind::Reported) => match entry.raw_record.as_ref() {
            Some(record) if !record.key.is_empty() => {
                format!("stated by {instance_id}, in its record {}", record.key)
            }
            _ => format!("stated by {instance_id}"),
        },
        _ => format!("stated by {instance_id}"),
    }
}

/// Keep each offer that says something the record does not, in place of what
/// the same source offered for the field before. `true` when any changed.
///
/// An offer of the value already in force is no offer, and a later offer
/// never touches a value in force (the spec's requirement 11).
pub(crate) fn keep_offers(record: &mut Instrument, offers: Vec<Offer>) -> bool {
    let mut changed = false;
    for offer in offers {
        let in_force = match offer.field {
            // An offer to add one is in force once the record holds it; an
            // offer to end one (contract v19) once it does not.
            Field::Identifier => offer
                .identifier
                .as_ref()
                .is_some_and(|identifier| record.holds(identifier) == (offer.valid_until_ns == 0)),
            // A term offered (W3.23) is in force where the record's terms
            // say the same at its path.
            Field::Term => meridian_domain::instrument_type::read(&record.instrument_type)
                .and_then(|kind| {
                    meridian_domain::debt::term_at(kind, &record.listed_terms, &offer.path)
                })
                .is_some_and(|held| held == offer.value),
            field => record.value(field) == offer.value,
        };
        if in_force || record.offers.iter().any(|held| held.same_as(&offer)) {
            continue;
        }
        if offer.field != Field::Identifier {
            // A plugin's later offer for a field -- a term's at its path --
            // replaces its earlier one,
            // however it said the value came (contract v23); the platform's
            // offers, under no instance, are told apart by their words.
            record.offers.retain(|held| {
                !(held.field == offer.field
                    && held.path == offer.path
                    && held.instance_id == offer.instance_id
                    && (!offer.instance_id.is_empty() || held.source == offer.source))
            });
        }
        record.offers.push(offer);
        changed = true;
    }
    changed
}

/// The person a resolve the instrument picker sent stands for, or nothing
/// for anybody else's.
pub(crate) fn picker_person(instance_id: &str) -> &str {
    instance_id
        .strip_prefix(crate::service::INSTRUMENT_PICKER)
        .and_then(|rest| rest.strip_prefix(" for "))
        .unwrap_or_default()
}

/// The fields a candidate the picker brought in puts in force (ruling 832).
const PICKER_APPLIES: [Field; 3] = [Field::AssetClass, Field::Currency, Field::Description];

/// What a resolve stated, taken onto the record (ruling 832): the instrument
/// picker's -- a person bringing in the platform's candidate -- in force for
/// each field the record holds no value for, sourced to the picker and the
/// person, a change of its version each; everything else, and anything that
/// differs from a value held, kept as offers by [`keep_offers`]. The changes
/// put in force, and whether an offer changed.
pub(crate) fn take_stated(
    record: &mut Instrument,
    offers: Vec<Offer>,
    now_ns: i64,
) -> (Vec<Change>, bool) {
    let mut applied = Vec::new();
    let mut offered = Vec::new();
    for offer in offers {
        if offer.field == Field::BinaryEventContract {
            let (recorded, rest) = take_stated_contract(record, offer, now_ns);
            applied.extend(recorded);
            offered.extend(rest);
            continue;
        }
        let person = picker_person(&offer.instance_id);
        if person.is_empty()
            || !PICKER_APPLIES.contains(&offer.field)
            || !record.value(offer.field).is_empty()
        {
            offered.push(offer);
            continue;
        }
        record.set_value(offer.field, offer.value.clone());
        record.set_source(Source {
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            field: offer.field,
            identifier: None,
            source: offer.source.clone(),
            person: person.to_string(),
            instance_id: offer.instance_id.clone(),
            recorded_at_ns: now_ns,
            note: String::new(),
        });
        applied.push(Change {
            field: offer.field.name().into(),
            scheme: String::new(),
            namespace: String::new(),
            before: String::new(),
            after: crate::record::value_words(offer.field, &offer.value),
            source: offer.source,
        });
    }
    // An offer of what is now in force is an offer no longer.
    if !applied.is_empty() {
        let in_force = record.clone();
        record.offers.retain(|held| {
            held.field == Field::Identifier || in_force.value(held.field) != held.value
        });
    }
    let changed = keep_offers(record, offered);
    (applied, changed)
}

/// An event contract's terms as a data plugin stated them (contract v30,
/// W3.1; ruling 1035, with 954). The store records the venue's `category`
/// the first time it sees the contract: where the record's terms hold none,
/// the stated one is put in force on them, sourced to the plugin, a change
/// of the record's version. Every other term stated, and a category that
/// differs from one held, is kept as an offer, as every stated value is
/// (W3's invariant): the statement's terms over those held, or whole where
/// the record holds none and the statement states a payout. A record's
/// payout is never unset, so a statement of a category alone on a record
/// holding no terms has nothing to record it on, and offers nothing.
fn take_stated_contract(
    record: &mut Instrument,
    mut offer: Offer,
    now_ns: i64,
) -> (Option<Change>, Option<Offer>) {
    use meridian_domain::instrument_type::{
        contract_from_text, contract_stated_over, contract_to_text, stated_contract_from_text,
    };
    let Some(stated) = stated_contract_from_text(&offer.value) else {
        return (None, None);
    };
    let category = stated.category.trim().to_string();
    let mut recorded = None;
    if let Some(mut held) = contract_from_text(&record.binary_event_contract) {
        if held.category.trim().is_empty() && !category.is_empty() {
            let before = record.binary_event_contract.clone();
            held.category = category;
            record.binary_event_contract = contract_to_text(&held);
            record.set_source(Source {
                acting_through_delegation: String::new(),
                client_name: String::new(),
                prepared_call_id: String::new(),
                field: Field::BinaryEventContract,
                identifier: None,
                source: offer.source.clone(),
                person: picker_person(&offer.instance_id).to_string(),
                instance_id: offer.instance_id.clone(),
                recorded_at_ns: now_ns,
                note: String::new(),
            });
            recorded = Some(Change {
                field: Field::BinaryEventContract.name().into(),
                scheme: String::new(),
                namespace: String::new(),
                before: crate::record::value_words(Field::BinaryEventContract, &before),
                after: crate::record::value_words(
                    Field::BinaryEventContract,
                    &record.binary_event_contract,
                ),
                source: offer.source.clone(),
            });
        }
    }
    let offered = match contract_from_text(&record.binary_event_contract) {
        Some(held) => Some(contract_stated_over(&held, &stated)),
        None if stated.payout.is_some() => Some(stated),
        None => None,
    };
    let offered = offered.map(|contract| {
        offer.value = contract_to_text(&contract);
        offer
    });
    (recorded, offered)
}

/// List a conflict for a person, or bring it up to date.
fn note(
    store: &dyn Store,
    identifiers: Vec<Asked>,
    mut instrument_ids: Vec<String>,
    reported_by: &str,
    now_ns: i64,
    reason: MissReason,
) -> Result<()> {
    instrument_ids.sort();
    instrument_ids.dedup();
    tracing::info!(
        records = ?instrument_ids,
        reported_by,
        "identifiers meet more than one record: listed for a person to merge"
    );
    store.note_conflict(Conflict {
        identifiers,
        instrument_ids,
        reported_by: reported_by.to_string(),
        first_seen_ns: now_ns,
        last_seen_ns: now_ns,
        reason: reason as i32,
    })
}

pub(crate) fn reported_by(instance_id: &str) -> String {
    if instance_id.is_empty() {
        "reported by a plugin".into()
    } else {
        format!("reported by {instance_id}")
    }
}

pub(crate) fn identifier_change(identifier: &Asked, source: &str) -> Change {
    Change {
        field: Field::Identifier.name().into(),
        scheme: identifier.scheme.clone(),
        namespace: identifier.source.clone(),
        before: String::new(),
        after: identifier.value.clone(),
        source: source.to_string(),
    }
}

fn rank_of(asked: &Asked) -> usize {
    rank(&crate::record::asked_to_wire(asked))
}

fn unchanged(reply: ResolveIdentifierReply) -> Resolution {
    Resolution {
        reply,
        changed: None,
    }
}

/// The answer for a record held: provisional where it is (contract v24).
fn answered(record: &Instrument, minted: bool) -> ResolveIdentifierReply {
    let mut reply = resolved(record.instrument_id.clone(), minted);
    reply.provisional = record.local.provisional;
    reply
}

fn resolved(instrument_id: String, minted: bool) -> ResolveIdentifierReply {
    ResolveIdentifierReply {
        found: true,
        instrument_id,
        miss_reason: MissReason::Unspecified as i32,
        minted,
        provisional: false,
    }
}

fn missed(reason: MissReason) -> ResolveIdentifierReply {
    ResolveIdentifierReply {
        found: false,
        instrument_id: String::new(),
        miss_reason: reason as i32,
        minted: false,
        provisional: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::Identifier;
    use crate::MemoryStore;
    use meridian_domain::v1::Identifier as PbIdentifier;

    /// The fixture's as-of.
    const AS_OF: i64 = 1_757_289_600_000_000_000;

    /// When a record minted by these tests is minted.
    const NOW: i64 = 1_757_376_000_000_000_000;

    fn resolve(store: &dyn Store, request: &ResolveIdentifierRequest) -> ResolveIdentifierReply {
        resolve_identifier(store, request, "custody-snaptrade-1", NOW)
            .unwrap()
            .reply
    }

    fn asked(scheme: &str, value: &str, source: &str) -> PbIdentifier {
        PbIdentifier {
            scheme: scheme.into(),
            value: value.into(),
            source: source.into(),
            ..Default::default()
        }
    }

    fn request(identifiers: Vec<PbIdentifier>) -> ResolveIdentifierRequest {
        ResolveIdentifierRequest {
            identifiers,
            as_of_ns: AS_OF,
            exchange_mic: "XNAS".into(),
            currency: "USD".into(),
            // The minimum a record needs (contract v24, W3.7).
            stated_description: "a security reported".into(),
            ..Default::default()
        }
    }

    /// A record applied from the platform before v10, as the migration left
    /// it.
    fn platform_record(
        instrument_id: &str,
        identifiers: Vec<(&str, &str, &str, i64)>,
    ) -> Instrument {
        Instrument {
            instrument_id: instrument_id.into(),
            identifiers: identifiers
                .into_iter()
                .map(|(scheme, value, source, from)| Identifier {
                    scheme: scheme.into(),
                    value: value.into(),
                    source: source.into(),
                    valid_from_ns: from,
                    valid_to_ns: None,
                    trading_currency: String::new(),
                })
                .collect(),
            asset_class: "ASSET_CLASS_EQUITY".into(),
            currency: "USD".into(),
            exchange_mic: "XNAS".into(),
            description: "Apple Inc. common stock".into(),
            lifecycle_state: "INSTRUMENT_LIFECYCLE_STATE_ACTIVE".into(),
            version: 4,
            valid_from_ns: 0,
            record_time_ns: 0,
            instrument_type: String::new(),
            money_market_fund: String::new(),
            binary_event_contract: String::new(),
            listed_terms: String::new(),
            listing_venue_id: String::new(),
            sources: Vec::new(),
            offers: Vec::new(),
            ..Default::default()
        }
    }

    fn hold(store: &MemoryStore, record: Instrument) {
        let key = format!("held:{}", record.instrument_id);
        let first = Version {
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            instrument_id: record.instrument_id.clone(),
            version: record.version,
            operation: "migrate".into(),
            changes: Vec::new(),
            person: String::new(),
            instance_id: String::new(),
            note: String::new(),
            merged_instrument_id: String::new(),
            record_time_ns: 0,
        };
        store.mint(record, &key, first).unwrap();
    }

    #[test]
    fn the_fixture_request_resolves_to_the_fixture_record() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record(
                "INS-01J8XQ4M7K0000000000AAPL",
                vec![
                    ("figi", "BBG000B9XRY4", "", 0),
                    ("symbol", "AAPL", "snaptrade", 0),
                ],
            ),
        );
        let reply = resolve(
            &store,
            &request(vec![
                asked("figi", "BBG000B9XRY4", ""),
                asked("symbol", "AAPL", "snaptrade"),
            ]),
        );
        assert!(reply.found);
        assert!(!reply.minted);
        assert_eq!(reply.instrument_id, "INS-01J8XQ4M7K0000000000AAPL");
    }

    #[test]
    fn nothing_matched_mints_a_record_once_and_matches_it_after() {
        let store = MemoryStore::new();
        let set = request(vec![asked("symbol", "ZZTOP", "snaptrade")]);
        let first = resolve_identifier(&store, &set, "custody-snaptrade-1", NOW).unwrap();
        assert!(first.reply.found && first.reply.minted);
        assert!(first.reply.instrument_id.starts_with(ids::LOCAL_PREFIX));
        let minted = first.changed.expect("a minted record is announced");
        assert_eq!(minted.version, 1);
        assert_eq!(minted.sources[0].instance_id, "custody-snaptrade-1");
        assert!(
            minted.asset_class.is_empty(),
            "nothing in force from a resolve"
        );

        let again = resolve(&store, &set);
        assert_eq!(again.instrument_id, first.reply.instrument_id);
        assert!(!again.minted, "matched, not minted, the second time");
        assert_eq!(store.count().unwrap(), 1);
    }

    #[test]
    fn a_second_identifier_joins_the_record_one_in_common_meets() {
        // The spec's Q4: SnapTrade's symbol, then a report carrying the symbol
        // and a FIGI: one record, and the FIGI joins it from the instance.
        let store = MemoryStore::new();
        let first = resolve(
            &store,
            &request(vec![asked("symbol", "SPAXX", "snaptrade")]),
        );
        let joined = resolve_identifier(
            &store,
            &request(vec![
                asked("symbol", "SPAXX", "snaptrade"),
                asked("figi", "BBG000SPAXX1", ""),
            ]),
            "market-data-1",
            NOW + 1,
        )
        .unwrap();
        assert_eq!(joined.reply.instrument_id, first.instrument_id);
        let record = joined.changed.expect("a join is a new version");
        assert_eq!(record.version, 2);
        let figi = record
            .source_of(
                Field::Identifier,
                Some(&Asked {
                    scheme: "figi".into(),
                    value: "BBG000SPAXX1".into(),
                    source: String::new(),
                }),
            )
            .unwrap();
        assert_eq!(figi.instance_id, "market-data-1");
        assert!(figi.person.is_empty());

        // And the FIGI alone now meets it.
        let by_figi = resolve(&store, &request(vec![asked("figi", "BBG000SPAXX1", "")]));
        assert_eq!(by_figi.instrument_id, first.instrument_id);
        assert_eq!(
            store.history(&first.instrument_id).unwrap()[0].operation,
            "join"
        );
    }

    #[test]
    fn identifiers_meeting_two_records_are_a_miss_and_a_conflict_and_join_nothing() {
        let store = MemoryStore::new();
        let by_symbol = resolve(
            &store,
            &request(vec![asked("symbol", "ZZTOP", "snaptrade")]),
        );
        let by_figi = resolve(&store, &request(vec![asked("figi", "BBG000ZZTOP1", "")]));
        assert_ne!(by_symbol.instrument_id, by_figi.instrument_id);

        let both = resolve(
            &store,
            &request(vec![
                asked("symbol", "ZZTOP", "snaptrade"),
                asked("figi", "BBG000ZZTOP1", ""),
            ]),
        );
        assert!(!both.found);
        assert_eq!(both.miss_reason, MissReason::Ambiguous as i32);
        let conflicts = store.conflicts().unwrap();
        assert_eq!(conflicts.len(), 1);
        let mut ids = vec![
            by_symbol.instrument_id.clone(),
            by_figi.instrument_id.clone(),
        ];
        ids.sort();
        assert_eq!(conflicts[0].instrument_ids, ids);
        assert_eq!(conflicts[0].reported_by, "custody-snaptrade-1");
        assert_eq!(
            store
                .by_id(&by_figi.instrument_id)
                .unwrap()
                .unwrap()
                .identifiers
                .len(),
            1,
            "nothing joined either record"
        );
    }

    #[test]
    fn more_than_one_match_in_a_tier_is_a_miss_rather_than_a_guess() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-A", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        hold(
            &store,
            platform_record("INS-B", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        let reply = resolve(&store, &request(vec![asked("figi", "BBG000B9XRY4", "")]));
        assert!(!reply.found);
        assert_eq!(reply.miss_reason, MissReason::Ambiguous as i32);
        assert_eq!(store.count().unwrap(), 2, "ambiguity mints nothing");
    }

    #[test]
    fn a_global_scheme_answers_before_a_brokerage_symbol() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-GLOBAL", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        hold(
            &store,
            platform_record("INS-SCOPED", vec![("symbol", "AAPL", "snaptrade", 0)]),
        );
        // The two disagree; the FIGI decides, and the symbol, carried by
        // another record, is a contradiction rather than a join.
        let reply = resolve(
            &store,
            &request(vec![
                asked("figi", "BBG000B9XRY4", ""),
                asked("symbol", "AAPL", "snaptrade"),
            ]),
        );
        assert!(
            !reply.found,
            "a symbol on another record contradicts the FIGI's"
        );
        let by_figi_alone = resolve(&store, &request(vec![asked("figi", "BBG000B9XRY4", "")]));
        assert_eq!(by_figi_alone.instrument_id, "INS-GLOBAL");
    }

    #[test]
    fn venue_and_currency_narrow_a_symbol_match_once_the_record_says_them() {
        let store = MemoryStore::new();
        let mut cad = platform_record("INS-CAD", vec![("symbol", "AAPL", "snaptrade", 0)]);
        cad.currency = "CAD".into();
        cad.exchange_mic = "XTSE".into();
        hold(&store, cad);
        let reply = resolve(&store, &request(vec![asked("symbol", "AAPL", "snaptrade")]));
        assert!(
            reply.minted,
            "a USD listing in XNAS is not the CAD one in XTSE"
        );
        assert_ne!(reply.instrument_id, "INS-CAD");

        // A minted record says no venue or currency, and is not narrowed by
        // what it does not say.
        let again = resolve(&store, &request(vec![asked("symbol", "AAPL", "snaptrade")]));
        assert_eq!(again.instrument_id, reply.instrument_id);
    }

    #[test]
    fn an_identifier_does_not_resolve_before_the_mapping_existed() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-LATE", vec![("figi", "BBG000LATE01", "", AS_OF + 1)]),
        );
        let reply = resolve(&store, &request(vec![asked("figi", "BBG000LATE01", "")]));
        assert!(reply.minted, "not the record whose mapping began later");
        assert_ne!(reply.instrument_id, "INS-LATE");
    }

    #[test]
    fn what_the_source_states_is_offered_and_never_in_force() {
        let store = MemoryStore::new();
        let mut stating = request(vec![asked("symbol", "SNAP1", "snaptrade")]);
        stating.stated_asset_class = AssetClass::Equity as i32;
        stating.stated_currency = "USD".into();
        stating.stated_description = "Snap One Holdings".into();
        let minted = resolve_identifier(&store, &stating, "custody-snaptrade-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        assert!(minted.asset_class.is_empty() && minted.currency.is_empty());
        assert_eq!(minted.offers.len(), 3);
        assert!(minted
            .offers
            .iter()
            .all(|offer| offer.instance_id == "custody-snaptrade-1"));

        // Stated again, the same: nothing changes.
        let again = resolve_identifier(&store, &stating, "custody-snaptrade-1", NOW + 1).unwrap();
        assert!(again.changed.is_none());

        // A pseudo-currency is no offer.
        let mut base = request(vec![asked("symbol", "SNAP2", "snaptrade")]);
        base.stated_currency = "BASE".into();
        let minted = resolve_identifier(&store, &base, "custody-snaptrade-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        assert!(minted
            .offers
            .iter()
            .all(|offer| offer.field != Field::Currency));
    }

    /// Contract v30 (W3.1; ruling 1035, with 954): a data plugin states an
    /// event contract's terms. The store records `category` the first time
    /// it sees the contract -- on terms held with none -- sourced to the
    /// plugin, a change of the record's version; every other term, and a
    /// category unlike the one held, is kept as an offer. A statement of a
    /// category alone on a record holding no terms offers nothing, and one
    /// stating none resolves as before.
    #[test]
    fn an_event_contracts_category_is_recorded_the_first_time_and_its_terms_offered() {
        use meridian_domain::instrument_type::{contract_from_text, contract_to_text};
        use meridian_domain::v1::{BinaryEventContract, Money};
        let terms = BinaryEventContract {
            payout: Some(Money {
                amount: Some(
                    "1".parse::<meridian_domain::exact::Exact>()
                        .unwrap()
                        .to_wire(),
                ),
                currency_code: "USD".into(),
                instrument_id: "LCL-USD".into(),
            }),
            closes_at_ns: 1_793_548_800_000_000_000,
            ..Default::default()
        };
        let store = MemoryStore::new();
        let mut held = platform_record(
            "INS-01J8XQ4M7K00000000KXCPI",
            vec![("symbol", "KXCPI-26NOV", "kalshi", 0)],
        );
        held.binary_event_contract = contract_to_text(&terms);
        hold(&store, held);
        let stating = |contract: BinaryEventContract| ResolveIdentifierRequest {
            stated_binary_event_contract: Some(contract),
            ..request(vec![asked("symbol", "KXCPI-26NOV", "kalshi")])
        };
        // The first statement naming a category: recorded on the terms held.
        let first = resolve_identifier(
            &store,
            &stating(BinaryEventContract {
                category: "Economics".into(),
                ..Default::default()
            }),
            "data-kalshi-1",
            NOW,
        )
        .unwrap()
        .changed
        .expect("the category recorded");
        let recorded = contract_from_text(&first.binary_event_contract).unwrap();
        assert_eq!(recorded.category, "Economics");
        assert_eq!(
            recorded.payout, terms.payout,
            "the rest of the terms as held"
        );
        let source = first
            .sources
            .iter()
            .find(|s| s.field == Field::BinaryEventContract)
            .unwrap();
        assert_eq!(source.instance_id, "data-kalshi-1");
        assert!(
            first
                .offers
                .iter()
                .all(|o| o.field != Field::BinaryEventContract),
            "no other term stated: no offer of terms"
        );
        let history = store.history(&first.instrument_id).unwrap();
        let completed = history.iter().find(|v| v.version == first.version).unwrap();
        assert_eq!(completed.operation, "complete");
        assert_eq!(completed.changes[0].field, "binary_event_contract");
        assert_eq!(completed.instance_id, "data-kalshi-1");
        // Stated again: nothing changes.
        assert!(resolve_identifier(
            &store,
            &stating(BinaryEventContract {
                category: "Economics".into(),
                ..Default::default()
            }),
            "data-kalshi-1",
            NOW + 1,
        )
        .unwrap()
        .changed
        .is_none());
        // Thereafter a category unlike the one held, and a close, are offers,
        // the terms held in force.
        let later = resolve_identifier(
            &store,
            &stating(BinaryEventContract {
                category: "Inflation".into(),
                closes_at_ns: 1_793_552_400_000_000_000,
                ..Default::default()
            }),
            "data-kalshi-1",
            NOW + 2,
        )
        .unwrap()
        .changed
        .unwrap();
        assert_eq!(
            contract_from_text(&later.binary_event_contract)
                .unwrap()
                .category,
            "Economics"
        );
        let offered: Vec<_> = later
            .offers
            .iter()
            .filter(|o| o.field == Field::BinaryEventContract)
            .collect();
        assert_eq!(offered.len(), 1);
        let offered = contract_from_text(&offered[0].value).unwrap();
        assert_eq!(offered.category, "Inflation");
        assert_eq!(offered.closes_at_ns, 1_793_552_400_000_000_000);
        assert_eq!(offered.payout, terms.payout);

        // A record holding no terms: a category alone offers nothing; terms
        // with a payout are offered whole, nothing in force.
        let bare = request(vec![asked("symbol", "KXRAIN-26NOV", "kalshi")]);
        let alone = resolve_identifier(
            &store,
            &ResolveIdentifierRequest {
                stated_binary_event_contract: Some(BinaryEventContract {
                    category: "Climate".into(),
                    ..Default::default()
                }),
                ..bare.clone()
            },
            "data-kalshi-1",
            NOW,
        )
        .unwrap()
        .changed
        .unwrap();
        assert!(alone.binary_event_contract.is_empty());
        assert!(alone
            .offers
            .iter()
            .all(|o| o.field != Field::BinaryEventContract));
        let whole = resolve_identifier(
            &store,
            &ResolveIdentifierRequest {
                stated_binary_event_contract: Some(BinaryEventContract {
                    category: "Climate".into(),
                    ..terms.clone()
                }),
                ..bare
            },
            "data-kalshi-1",
            NOW + 1,
        )
        .unwrap()
        .changed
        .unwrap();
        assert!(whole.binary_event_contract.is_empty(), "never in force");
        let offered = whole
            .offers
            .iter()
            .find(|o| o.field == Field::BinaryEventContract)
            .unwrap();
        assert_eq!(
            contract_from_text(&offered.value).unwrap().category,
            "Climate"
        );
    }

    #[test]
    fn what_the_picker_brings_in_is_in_force_and_offered_only_against_a_value_held() {
        let store = MemoryStore::new();
        let picker = format!("{} for local|ada", crate::service::INSTRUMENT_PICKER);
        let mut chosen = request(vec![asked("composite_figi", "BBG000BDTBL9", "US")]);
        chosen.stated_asset_class = AssetClass::Fund as i32;
        chosen.stated_currency = "USD".into();
        chosen.stated_description = "SPDR S&P 500 ETF Trust".into();
        let minted = resolve_identifier(&store, &chosen, &picker, NOW)
            .unwrap()
            .changed
            .unwrap();
        // Ruling 832: in force, as the person's through the picker, and no offer.
        assert_eq!(
            minted.asset_class,
            asset_class_name(AssetClass::Fund as i32)
        );
        assert_eq!(minted.currency, "USD");
        assert_eq!(minted.description, "SPDR S&P 500 ETF Trust");
        assert!(minted.offers.is_empty(), "{:?}", minted.offers);
        let source = minted.source_of(Field::Currency, None).unwrap();
        assert_eq!(source.person, "local|ada");
        assert_eq!(source.instance_id, picker);
        let history = store.history(&minted.instrument_id).unwrap();
        let first = &history[0];
        assert_eq!(first.person, "local|ada");
        for field in ["asset_class", "currency", "description"] {
            assert!(
                first.changes.iter().any(|change| change.field == field),
                "{field} is a change of the record's first version: {:?}",
                first.changes
            );
        }

        // A plugin later stating a different currency offers it; the value
        // in force stays.
        let mut other = request(vec![asked("composite_figi", "BBG000BDTBL9", "US")]);
        other.stated_currency = "EUR".into();
        let offered = resolve_identifier(&store, &other, "custody-snaptrade-1", NOW + 1)
            .unwrap()
            .changed
            .unwrap();
        assert_eq!(offered.currency, "USD");
        assert!(offered
            .offers
            .iter()
            .any(|offer| offer.field == Field::Currency && offer.value == "EUR"));

        // Brought in again with a different description: offered, never
        // over the one held.
        let mut again = chosen.clone();
        again.stated_description = "SPDR S&P 500".into();
        let held = resolve_identifier(&store, &again, &picker, NOW + 2)
            .unwrap()
            .changed
            .unwrap();
        assert_eq!(held.description, "SPDR S&P 500 ETF Trust");
        assert!(held
            .offers
            .iter()
            .any(|offer| offer.field == Field::Description && offer.value == "SPDR S&P 500"));
    }

    #[test]
    fn the_picker_fills_what_a_matched_record_lacks_and_a_plugin_still_only_offers() {
        let store = MemoryStore::new();
        // A plugin's record: its statement offered, nothing in force.
        let mut reported = request(vec![asked("composite_figi", "BBG000B9XRY4", "US")]);
        reported.stated_description = "Apple".into();
        let minted = resolve_identifier(&store, &reported, "custody-snaptrade-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        assert!(minted.description.is_empty() && minted.currency.is_empty());
        // The person brings the platform's candidate in: it matches the
        // record, and fills what it lacks; the plugin's matching offer goes.
        let picker = format!("{} for local|ada", crate::service::INSTRUMENT_PICKER);
        let mut chosen = request(vec![asked("composite_figi", "BBG000B9XRY4", "US")]);
        chosen.stated_description = "Apple".into();
        chosen.stated_currency = "USD".into();
        chosen.stated_asset_class = AssetClass::Equity as i32;
        let filled = resolve_identifier(&store, &chosen, &picker, NOW + 1)
            .unwrap()
            .changed
            .unwrap();
        assert_eq!(filled.instrument_id, minted.instrument_id);
        assert_eq!(filled.description, "Apple");
        assert_eq!(filled.currency, "USD");
        assert!(
            filled
                .offers
                .iter()
                .all(|offer| offer.field != Field::Description),
            "an offer of what is now in force is no offer: {:?}",
            filled.offers
        );
        let latest = store.history(&filled.instrument_id).unwrap();
        let latest = latest.iter().max_by_key(|version| version.version).unwrap();
        assert_eq!(latest.operation, "complete");
        assert_eq!(latest.person, "local|ada");
    }

    fn currency_provenance(
        kind: meridian_pb::v1::ProvenanceKind,
        person: &str,
        rule: &str,
    ) -> meridian_pb::v1::Provenance {
        meridian_pb::v1::Provenance {
            field: STATED_CURRENCY.into(),
            kind: kind as i32,
            person: person.into(),
            rule: rule.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_supplied_or_derived_currency_is_offered_with_its_provenance_and_says_how() {
        use meridian_pb::v1::ProvenanceKind;
        let store = MemoryStore::new();
        let mut supplied = request(vec![asked("symbol", "TRD1", "tradier")]);
        supplied.stated_currency = "USD".into();
        let entry = currency_provenance(ProvenanceKind::Supplied, "local|admin", "");
        supplied.provenance = vec![entry.clone()];
        let minted = resolve_identifier(&store, &supplied, "custody-tradier-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        assert!(minted.currency.is_empty(), "offered, never in force");
        let offer = minted
            .offers
            .iter()
            .find(|offer| offer.field == Field::Currency)
            .unwrap();
        assert_eq!(offer.value, "USD");
        assert_eq!(
            offer.source,
            "supplied by local|admin on custody-tradier-1's page"
        );
        assert_eq!(offer.provenance, prost::Message::encode_to_vec(&entry));

        // Said again the same way, nothing changes; derived by a rule now,
        // the plugin's offer is replaced, never kept beside the first.
        let again = resolve_identifier(&store, &supplied, "custody-tradier-1", NOW + 1).unwrap();
        assert!(again.changed.is_none());
        let mut derived = supplied.clone();
        derived.provenance = vec![currency_provenance(
            ProvenanceKind::Derived,
            "",
            "the account's only cash currency",
        )];
        let changed = resolve_identifier(&store, &derived, "custody-tradier-1", NOW + 2)
            .unwrap()
            .changed
            .unwrap();
        let currencies: Vec<_> = changed
            .offers
            .iter()
            .filter(|offer| offer.field == Field::Currency)
            .collect();
        assert_eq!(currencies.len(), 1);
        assert_eq!(
            currencies[0].source,
            "derived by custody-tradier-1's rule: the account's only cash currency"
        );
    }

    #[test]
    fn a_currency_stated_carries_no_provenance_and_one_stated_elsewhere_names_its_record() {
        use meridian_pb::v1::{ProvenanceKind, RawRecordRef};
        let store = MemoryStore::new();
        let mut stated = request(vec![asked("symbol", "SNAP3", "snaptrade")]);
        stated.stated_currency = "USD".into();
        let minted = resolve_identifier(&store, &stated, "custody-snaptrade-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        let offer = minted
            .offers
            .iter()
            .find(|o| o.field == Field::Currency)
            .unwrap();
        assert_eq!(offer.source, "stated by custody-snaptrade-1");
        assert!(offer.provenance.is_empty());

        let mut elsewhere = request(vec![asked("symbol", "SNAP4", "snaptrade")]);
        elsewhere.stated_currency = "USD".into();
        elsewhere.provenance = vec![meridian_pb::v1::Provenance {
            raw_record: Some(RawRecordRef {
                instance_id: "custody-snaptrade-1".into(),
                key: "accounts/SNAP-ACC-1".into(),
            }),
            ..currency_provenance(ProvenanceKind::Reported, "", "")
        }];
        let minted = resolve_identifier(&store, &elsewhere, "custody-snaptrade-1", NOW)
            .unwrap()
            .changed
            .unwrap();
        let offer = minted
            .offers
            .iter()
            .find(|o| o.field == Field::Currency)
            .unwrap();
        assert_eq!(
            offer.source,
            "stated by custody-snaptrade-1, in its record accounts/SNAP-ACC-1"
        );
        assert!(!offer.provenance.is_empty());
    }

    #[test]
    fn a_merged_record_and_the_one_that_stays_are_one_match_and_not_two() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("LCL-MERGED", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        hold(
            &store,
            platform_record("LCL-KEPT", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        store.replace("LCL-MERGED", "LCL-KEPT", NOW).unwrap();
        let reply = resolve(&store, &request(vec![asked("figi", "BBG000B9XRY4", "")]));
        assert_eq!(reply.instrument_id, "LCL-KEPT");
    }

    #[test]
    fn a_request_carrying_no_identifiers_is_a_miss() {
        let store = MemoryStore::new();
        let reply = resolve(&store, &request(vec![]));
        assert!(!reply.found);
        assert_eq!(reply.miss_reason, MissReason::NotFound as i32);
        assert_eq!(store.count().unwrap(), 0);
    }

    #[test]
    fn a_record_resolves_with_its_sources_and_a_merged_one_answers_what_stays() {
        let store = MemoryStore::new();
        let minted = resolve(&store, &request(vec![asked("iso4217", "USD", "")]));
        let reply = resolve_instrument(
            &store,
            &ResolveInstrumentRequest {
                instrument_id: minted.instrument_id.clone(),
                as_of_ns: AS_OF,
            },
        )
        .unwrap();
        let record = reply.instrument.unwrap();
        assert_eq!(record.version, 1);
        assert_eq!(record.sources.len(), 1);
        assert_eq!(
            record
                .offers
                .iter()
                .filter(|offer| offer.instance_id.is_empty())
                .count(),
            2,
            "ISO 4217 offers cash in USD"
        );

        hold(&store, platform_record("LCL-KEPT", vec![]));
        store
            .replace(&minted.instrument_id, "LCL-KEPT", NOW)
            .unwrap();
        let after = resolve_instrument(
            &store,
            &ResolveInstrumentRequest {
                instrument_id: minted.instrument_id,
                as_of_ns: AS_OF,
            },
        )
        .unwrap();
        assert_eq!(after.instrument.unwrap().instrument_id, "LCL-KEPT");

        let unheld = resolve_instrument(
            &store,
            &ResolveInstrumentRequest {
                instrument_id: "LCL-NONE".into(),
                as_of_ns: AS_OF,
            },
        )
        .unwrap();
        assert!(!unheld.found);
    }

    #[test]
    fn a_reported_conflict_is_listed_only_where_the_identifiers_meet_two_records() {
        let store = MemoryStore::new();
        let a = resolve(
            &store,
            &request(vec![asked("symbol", "ZZTOP", "snaptrade")]),
        );
        let event = MissingInstrumentDetectedEvent {
            source: "snaptrade".into(),
            identifiers: vec![
                asked("symbol", "ZZTOP", "snaptrade"),
                asked("figi", "BBG000ZZTOP1", ""),
            ],
            as_of_ns: AS_OF,
            publisher_instance_id: "custody-snaptrade-1".into(),
            reason: MissReason::Ambiguous as i32,
            observed_at_ns: NOW,
            ..Default::default()
        };
        assert!(!conflict_reported(&store, &event, NOW).unwrap());
        let b = resolve(&store, &request(vec![asked("figi", "BBG000ZZTOP1", "")]));
        assert_ne!(a.instrument_id, b.instrument_id);
        assert!(conflict_reported(&store, &event, NOW).unwrap());
        assert_eq!(store.conflicts().unwrap().len(), 1);
    }

    #[test]
    fn a_stated_type_is_offered_only_under_its_stated_class() {
        // Contract v11: a sweep fund stated as a money market fund under fund
        // is offered; a type off the class stated beside it offers nothing.
        let store = MemoryStore::new();
        let mut stating = ResolveIdentifierRequest {
            identifiers: vec![meridian_domain::v1::Identifier {
                scheme: "symbol".into(),
                value: "SPAXX".into(),
                source: "snaptrade".into(),
                ..Default::default()
            }],
            as_of_ns: 1,
            stated_asset_class: AssetClass::Fund as i32,
            stated_instrument_type: meridian_domain::v1::InstrumentType::MoneyMarketFund as i32,
            stated_description: "a sweep fund".into(),
            currency: "USD".into(),
            ..Default::default()
        };
        let minted = resolve_identifier(&store, &stating, "custody-snaptrade-1", 1)
            .unwrap()
            .reply
            .instrument_id;
        let held = store.by_id(&minted).unwrap().unwrap();
        assert!(held
            .offers
            .iter()
            .any(|offer| offer.field == Field::InstrumentType
                && offer.value == "INSTRUMENT_TYPE_MONEY_MARKET_FUND"));
        assert!(held.instrument_type.is_empty(), "offered, not in force");

        stating.identifiers[0].value = "OTHER".into();
        stating.stated_asset_class = AssetClass::Equity as i32;
        let minted = resolve_identifier(&store, &stating, "custody-snaptrade-1", 2)
            .unwrap()
            .reply
            .instrument_id;
        let held = store.by_id(&minted).unwrap().unwrap();
        assert!(!held
            .offers
            .iter()
            .any(|offer| offer.field == Field::InstrumentType));
    }

    #[test]
    fn asked_read_only_nothing_is_minted_joined_offered_or_listed() {
        // Contract v19: `reporting` resolves its reporting currency.
        let store = MemoryStore::new();
        let eur = resolve(&store, &request(vec![asked("iso4217", "EUR", "")])).instrument_id;
        let mut stating = request(vec![
            asked("iso4217", "EUR", ""),
            asked("figi", "BBG000EUR001", ""),
        ]);
        stating.stated_description = "Euro".into();
        let found = resolve_identifier_read_only(&store, &stating, NOW + 1).unwrap();
        assert_eq!(found.reply.instrument_id, eur);
        assert!(found.changed.is_none());
        let held = store.by_id(&eur).unwrap().unwrap();
        assert_eq!(held.identifiers.len(), 1, "nothing joined");
        assert!(
            held.offers.iter().all(|o| o.value != "Euro"),
            "nothing offered from a read-only statement"
        );

        let none = resolve_identifier_read_only(
            &store,
            &request(vec![asked("iso4217", "CHF", "")]),
            NOW + 2,
        )
        .unwrap();
        assert!(!none.reply.found);
        assert_eq!(none.reply.miss_reason, MissReason::NotFound as i32);
        assert_eq!(store.count().unwrap(), 1, "nothing minted");

        hold(
            &store,
            platform_record("INS-A", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        hold(
            &store,
            platform_record("INS-B", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        let two = resolve_identifier_read_only(
            &store,
            &request(vec![asked("figi", "BBG000B9XRY4", "")]),
            NOW + 3,
        )
        .unwrap();
        assert_eq!(two.reply.miss_reason, MissReason::Ambiguous as i32);
        assert!(store.conflicts().unwrap().is_empty(), "nothing listed");
    }

    #[test]
    fn a_resolves_conflict_is_flagged_ambiguous() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-A", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        hold(
            &store,
            platform_record("INS-B", vec![("figi", "BBG000B9XRY4", "", 0)]),
        );
        resolve(&store, &request(vec![asked("figi", "BBG000B9XRY4", "")]));
        let listed = store.conflicts().unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].reason, MissReason::Ambiguous as i32);
        let wire = to_wire(&store.by_id("INS-A").unwrap().unwrap());
        assert_eq!(wire.identifiers[0].valid_until_ns, 0, "on the record");
    }

    // ── Windows kept from the platform's date (the product owner's
    // deployment, 2026-10-05 and 2026-10-10) ─────────────────────────────

    /// The day the platform learnt the identifiers, after the report's date.
    const LEARNT: i64 = AS_OF + 86_400_000_000_000;

    /// A record applied from the platform before v10, each identifier
    /// sourced as the migration sourced it.
    fn applied(mut record: Instrument) -> Instrument {
        for window in record.identifiers.clone() {
            record.set_source(Source {
                acting_through_delegation: String::new(),
                client_name: String::new(),
                prepared_call_id: String::new(),
                field: Field::Identifier,
                identifier: Some(window.asked()),
                source: format!("{FROM_THE_PLATFORM_BEFORE_V10}{}", record.version),
                person: String::new(),
                instance_id: String::new(),
                recorded_at_ns: 0,
                note: String::new(),
            });
        }
        record
    }

    #[test]
    fn an_earlier_dated_report_minted_beside_a_record_kept_from_the_platforms_date() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-TCH4", vec![("symbol", "TCH4", "snaptrade", LEARNT)]),
        );
        let reply = resolve(&store, &request(vec![asked("symbol", "TCH4", "snaptrade")]));
        assert!(reply.minted, "the duplicate as it was seen");
        assert_ne!(reply.instrument_id, "INS-TCH4");
    }

    #[test]
    fn opened_from_the_start_an_earlier_dated_report_resolves_to_the_record_held() {
        let store = MemoryStore::new();
        hold(
            &store,
            applied(platform_record(
                "INS-USD",
                vec![
                    ("iso4217", "USD", "", LEARNT),
                    ("symbol", "USD", "fed-h10", LEARNT),
                ],
            )),
        );
        assert_eq!(open_the_starts(&store, NOW).unwrap(), 1);

        let held = store.by_id("INS-USD").unwrap().unwrap();
        assert!(held.identifiers.iter().all(|w| w.valid_from_ns == 0));
        assert_eq!(held.version, 5);
        let entry = &store.history("INS-USD").unwrap()[0];
        assert_eq!(entry.operation, "migrate");
        assert_eq!(entry.changes.len(), 2);
        assert!(entry.changes[0]
            .source
            .contains("recorded from 2025-09-09 00:00 UTC"));

        // As of the day before the platform learnt it, and as of the epoch,
        // as a plugin that states no date asks.
        for as_of_ns in [AS_OF, 0] {
            let reply = resolve(
                &store,
                &ResolveIdentifierRequest {
                    as_of_ns,
                    ..request(vec![asked("iso4217", "USD", "")])
                },
            );
            assert_eq!(reply.instrument_id, "INS-USD");
            assert!(!reply.minted, "no record minted beside it");
        }
        assert_eq!(store.count().unwrap(), 1);
        assert_eq!(
            open_the_starts(&store, NOW + 1).unwrap(),
            0,
            "run again, nothing"
        );
    }

    #[test]
    fn a_window_the_platform_did_not_give_is_left_as_it_is() {
        let store = MemoryStore::new();
        hold(
            &store,
            platform_record("INS-LATE", vec![("figi", "BBG000LATE01", "", LEARNT)]),
        );
        assert_eq!(open_the_starts(&store, NOW).unwrap(), 0);
    }

    #[test]
    fn a_window_opened_where_another_closed_stays() {
        let store = MemoryStore::new();
        let mut old = platform_record("INS-OLD", vec![("symbol", "ZZ", "snaptrade", 0)]);
        old.identifiers[0].valid_to_ns = Some(LEARNT);
        hold(&store, applied(old));
        hold(
            &store,
            applied(platform_record(
                "INS-NEW",
                vec![("symbol", "ZZ", "snaptrade", LEARNT)],
            )),
        );
        assert_eq!(open_the_starts(&store, NOW).unwrap(), 0);
        let reply = resolve(&store, &request(vec![asked("symbol", "ZZ", "snaptrade")]));
        assert_eq!(
            reply.instrument_id, "INS-OLD",
            "a reused symbol keeps its dates"
        );
    }

    #[test]
    fn a_stub_minted_beside_it_waits_for_a_merge_and_then_it_opens() {
        let store = MemoryStore::new();
        hold(
            &store,
            applied(platform_record(
                "INS-ZZC",
                vec![("symbol", "ZZCSKM282", "snaptrade", LEARNT)],
            )),
        );
        let stub = resolve(
            &store,
            &request(vec![asked("symbol", "ZZCSKM282", "snaptrade")]),
        );
        assert!(stub.minted);
        // Another security holds it from the start: widening would only
        // widen the conflict a person settles by merging.
        assert_eq!(open_the_starts(&store, NOW).unwrap(), 0);

        let mut merged = store.by_id(&stub.instrument_id).unwrap().unwrap();
        let version = merged.version;
        merged.close(&merged.identifiers[0].asked(), NOW + 5);
        merged.version += 1;
        let entry = Version {
            acting_through_delegation: String::new(),
            client_name: String::new(),
            prepared_call_id: String::new(),
            instrument_id: merged.instrument_id.clone(),
            version: merged.version,
            operation: "merged-into".into(),
            changes: Vec::new(),
            person: "local|someone".into(),
            instance_id: String::new(),
            note: String::new(),
            merged_instrument_id: "INS-ZZC".into(),
            record_time_ns: NOW + 5,
        };
        assert_eq!(
            store.write(merged, version, entry).unwrap(),
            Written::Stored
        );
        store
            .replace(&stub.instrument_id, "INS-ZZC", NOW + 5)
            .unwrap();

        assert_eq!(open_the_starts(&store, NOW + 6).unwrap(), 1);
        let held = store.by_id("INS-ZZC").unwrap().unwrap();
        assert_eq!(held.identifiers[0].valid_from_ns, 0);
    }
}
