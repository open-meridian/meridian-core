//! The replacements of one instrument record by another, kept as aliases.
//!
//! A replacement is announced once, by an event no one answers and nothing
//! sends again. One announced while no writer ran, or while database 0 did
//! not take it, is asked of the instrument store, which lists every one in
//! sequence: from the first at a writer's start and at a take-over, then
//! after the last one kept, by the sweep that runs already. How far is held
//! in memory alone: read again from the first, it also covers a lake
//! database restored to an earlier time.

use std::sync::{Mutex, MutexGuard};

use meridian_domain::v1::{
    InstrumentRecord, InstrumentReplacedEvent, ListReplacementsReply, ListReplacementsRequest,
};

use super::{Lake, LIST_REPLACEMENTS};
use crate::aliases::leads_to;

/// How far the list is read.
#[derive(Default)]
pub(super) struct Listed(Mutex<Read>);

/// The epoch the list was read under, and the last sequence kept of it. A
/// take-over, or a database's new timeline, raises the epoch: from the first
/// again.
#[derive(Default)]
struct Read {
    epoch: u64,
    after: i64,
    /// Those passed whose record that stays the aliases kept did not lead
    /// to then: the list names it as it is now, and a later one may complete
    /// the way. Looked at again as the list ends.
    unled: Vec<(String, String)>,
}

impl Listed {
    /// How far under `epoch`: from the first where it was read under another.
    fn under(&self, epoch: u64) -> MutexGuard<'_, Read> {
        let mut read = self.0.lock().expect("listed poisoned");
        if read.epoch != epoch {
            *read = Read {
                epoch,
                ..Read::default()
            };
        }
        read
    }
}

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
        if self.keeps() && self.keep_pages() {
            self.warn_unled();
        }
    }

    /// Whether the list was read to its end.
    fn keep_pages(&self) -> bool {
        let epoch = self.store.epoch();
        let mut after = self.listed.under(epoch).after;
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
                    return false;
                }
            };
            if page.replacements.is_empty() {
                return true;
            }
            // Those kept already, read once a round: a start passes over
            // every one without a transaction each.
            let known = match aliases.take().map_or_else(|| self.store.aliases(), Ok) {
                Ok(known) => known,
                Err(failed) => {
                    tracing::warn!(%failed, after = from, "the aliases kept were not read; tried again at the next sweep");
                    return false;
                }
            };
            // Dated when the lake took them, never `replaced_at_ns`: the
            // time is the control change's commit time too, which one listed
            // a month late would otherwise put before the changes it
            // follows. No read goes by it.
            let now = self.clock.now_ns();
            let (mut missed, mut records) = (Vec::new(), Vec::new());
            let mut listed = Vec::new();
            for event in page.replacements {
                let sequence = event.sequence;
                after = after.max(sequence);
                let replaced = event.replaced_instrument_id.clone();
                let passed = known.contains_key(&replaced);
                if let Some(stays) = event.instrument.as_ref().map(|r| r.instrument_id.clone()) {
                    listed.push((sequence, (replaced, stays)));
                }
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
            let mut unled = Vec::new();
            for (_, two) in listed.into_iter().filter(|(at, _)| *at <= after) {
                let (replaced, stays) = &two;
                if replaced == stays {
                    tracing::warn!(%replaced, "the instrument store lists a record as replaced by itself; no alias is kept of it");
                } else if !leads_to(&known, replaced, stays) {
                    unled.push(two);
                }
            }
            let mut read = self.listed.under(epoch);
            read.after = after;
            read.unled.extend(unled);
            drop(read);
            aliases = Some(known);
            self.publish_control();
            if let Some(failed) = refused {
                tracing::warn!(%failed, after, "a replacement was not kept; tried again at the next sweep");
                return false;
            }
            // A page past none of the sequence would be asked for ever.
            if after == from {
                return true;
            }
        }
    }

    /// Each one listed whose record that stays the aliases kept by now do
    /// not lead to, said once: an alias kept is never changed, so none
    /// of these mends itself.
    fn warn_unled(&self) {
        let unled = std::mem::take(&mut self.listed.0.lock().expect("listed poisoned").unled);
        if unled.is_empty() {
            return;
        }
        match self.store.aliases() {
            Ok(kept) => {
                let not_led = |two: &&(String, String)| !leads_to(&kept, &two.0, &two.1);
                for (replaced, stays) in unled.iter().filter(not_led) {
                    let kept = kept.get(replaced);
                    tracing::warn!(%replaced, %stays, ?kept, "the alias kept of a replaced record does not lead to the record the instrument store says stays; a read by that record leaves out the rows recorded under the replaced one");
                }
            }
            Err(failed) => {
                tracing::warn!(%failed, "the aliases kept were not read; the replacements listed are looked at again at the next sweep");
                self.listed.0.lock().expect("listed poisoned").unled = unled;
            }
        }
    }
}
