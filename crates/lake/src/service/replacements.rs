//! The replacements of one instrument record by another, kept as aliases.
//!
//! A replacement is announced once, by an event no one answers and nothing
//! sends again. One announced while no writer ran, or while database 0 did
//! not take it, is asked of the instrument store, which lists every one in
//! sequence: from the first at a writer's start and at a take-over, then
//! after the last one kept, by the sweep that runs already. How far is held
//! in memory alone: read again from the first, it also covers a lake
//! database restored to an earlier time.

use std::sync::Mutex;

use meridian_domain::v1::{
    InstrumentRecord, InstrumentReplacedEvent, ListReplacementsReply, ListReplacementsRequest,
};

use super::{Lake, LIST_REPLACEMENTS};

/// The epoch the list was read under, and the last sequence kept of it. A
/// take-over, or a database's new timeline, raises the epoch: from the first
/// again.
#[derive(Default)]
pub(super) struct Listed(Mutex<(u64, i64)>);

/// The record replaced and the one that stays: none where the event names
/// only one.
fn named(event: InstrumentReplacedEvent) -> Option<(String, InstrumentRecord)> {
    let (replaced, record) = (event.replaced_instrument_id, event.instrument?);
    let stays = &record.instrument_id;
    let two = !replaced.is_empty() && !stays.is_empty() && replaced != *stays;
    two.then_some((replaced, record))
}

impl Lake {
    /// A replacement heard. One not kept now is asked for at the next sweep.
    pub(super) fn heard_replaced(&self, event: InstrumentReplacedEvent) {
        match self.take_replaced(event) {
            Ok(()) if self.keeps() => self.publish_control(),
            Ok(()) => {}
            Err(failed) => {
                tracing::warn!(%failed, "a replacement was not kept; the next sweep asks for it again");
            }
        }
    }

    /// One heard: every member remembers the record that stays as the store
    /// said it, and the writer that keeps the aliases keeps this one, the
    /// first of a record standing.
    fn take_replaced(&self, event: InstrumentReplacedEvent) -> crate::store::Result<()> {
        let Some((replaced, record)) = named(event) else {
            return Ok(());
        };
        let now = self.clock.now_ns();
        let kept = if self.keeps() {
            let stays = &record.instrument_id;
            self.store.keep_alias(&replaced, stays, now)
        } else {
            Ok(())
        };
        self.remember(&record.instrument_id, &record, now);
        kept
    }

    /// The replacements listed after the last one kept, kept a page at a
    /// time. The first the store does not take ends the round, and so does
    /// an ask not answered: the next sweep goes on from there.
    pub fn keep_listed(&self) {
        if !self.keeps() {
            return;
        }
        let epoch = self.store.epoch();
        let held = *self.listed.0.lock().expect("listed poisoned");
        let mut after = if held.0 == epoch { held.1 } else { 0 };
        let mut aliases = None;
        loop {
            let from = after;
            let asked = ListReplacementsRequest {
                after_sequence: from,
            };
            let kind = "meridian.v1.ListReplacementsRequest";
            let page: ListReplacementsReply = match self.ask(LIST_REPLACEMENTS, kind, asked) {
                Ok(page) => page,
                Err(failed) => {
                    tracing::warn!(%failed, after = from, "the instrument store did not list its replacements; asked again at the next sweep");
                    return;
                }
            };
            if page.replacements.is_empty() {
                return;
            }
            // Those kept already, read once a round: a start passes over
            // every one without a transaction each.
            let known = match aliases.take().map_or_else(|| self.store.aliases(), Ok) {
                Ok(known) => known,
                Err(failed) => {
                    tracing::warn!(%failed, after = from, "the aliases kept were not read; tried again at the next sweep");
                    return;
                }
            };
            // Dated when the lake took them, never `replaced_at_ns`: the
            // time is the control change's commit time too, which one listed
            // a month late would otherwise put before the changes it
            // follows. No read goes by it.
            let now = self.clock.now_ns();
            let (mut missed, mut records) = (Vec::new(), Vec::new());
            for event in page.replacements {
                let sequence = event.sequence;
                after = after.max(sequence);
                let passed = known.contains_key(&event.replaced_instrument_id);
                if let Some((replaced, record)) = named(event).filter(|_| !passed) {
                    missed.push((replaced, record.instrument_id.clone(), now));
                    records.push((sequence, record));
                }
            }
            let (kept, refused) = self.store.keep_aliases(&missed);
            for (_, record) in &records[..kept] {
                self.remember(&record.instrument_id, record, now);
            }
            // Up to the one refused, which the next sweep asks for again.
            if let Some((sequence, _)) = refused.as_ref().and(records.get(kept)) {
                after = sequence - 1;
            }
            *self.listed.0.lock().expect("listed poisoned") = (epoch, after);
            aliases = Some(known);
            self.publish_control();
            if let Some(failed) = refused {
                tracing::warn!(%failed, after, "a replacement was not kept; tried again at the next sweep");
                return;
            }
            // A page past none of the sequence would be asked for ever.
            if after == from {
                return;
            }
        }
    }
}
