//! The instrument store's hot layer (step 3a; spec/one-data-access-model
//! section 3, "The hot layer"): records by ID and what each ID became --
//! `resolve-instrument`, asked up to eight times a page -- answered from the
//! store's own memory, Postgres the record.
//!
//! The writer holds the copy: every write passes through this store. A
//! record written or minted is evicted by its ID, and anything else written
//! -- a replacement, a venue, a calendar, a template, a company -- empties
//! the layer, rare beside the reads; an evicted record is read from the
//! record and held again. Bounded by `instrument.hotLayer.recordsMiB`, the
//! least recently read evicted first. A record by ID is the same at any
//! time asked (an ID is never reused), so a held one is always the record's
//! answer until a write evicts it.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use meridian_changes::timeline::raised;
use prost::Message;

use crate::store::*;

/// The default bound: 32 MiB of records, within the store's 256 MiB limit.
pub const DEFAULT_BYTES: usize = 32 * 1024 * 1024;

/// The bound from the chart's value, MiB; the default where unset.
pub fn bytes_from_mib(said: Option<&str>) -> std::result::Result<usize, String> {
    match said {
        None | Some("") => Ok(DEFAULT_BYTES),
        Some(text) => text
            .parse::<usize>()
            .ok()
            .filter(|mib| *mib > 0 && *mib <= 4096)
            .map(|mib| mib * 1024 * 1024)
            .ok_or_else(|| {
                format!("instrument.hotLayer.recordsMiB is {text:?}; a whole number of MiB from 1 to 4096")
            }),
    }
}

#[derive(Default)]
struct Layer {
    records: BTreeMap<String, (Option<Instrument>, usize, u64)>,
    became: BTreeMap<String, (Option<String>, u64)>,
    by_use: BTreeMap<u64, (bool, String)>,
    bytes: usize,
    tick: u64,
    /// Moved by each eviction: a record read from the record while one was
    /// evicted is answered and not held, as it may be older than the write
    /// that evicted it.
    evicted: u64,
    /// The raises on a new database timeline this layer has followed
    /// ([`Layer::follow_timelines`]).
    timelines: u64,
}

impl Layer {
    fn clear(&mut self) {
        *self = Layer {
            evicted: self.evicted + 1,
            timelines: self.timelines,
            ..Layer::default()
        };
    }

    /// Drops everything where a store here raised its epoch on a new
    /// database timeline since, whichever call met it (contract v30, stage
    /// C): the record lost what is held here may hold. The raise is counted
    /// before the look that made it settles, and every connection taken on
    /// the new timeline waits for that: no read there comes before the count.
    fn follow_timelines(&mut self) {
        let raised = raised();
        if self.timelines != raised {
            self.timelines = raised;
            self.clear();
        }
    }

    fn touch(&mut self, record: bool, id: &str) -> u64 {
        self.tick += 1;
        self.by_use.insert(self.tick, (record, id.to_string()));
        self.tick
    }

    fn trim(&mut self, bound: usize) {
        while self.bytes > bound {
            let Some((_, (record, id))) = self.by_use.pop_first() else {
                break;
            };
            self.forget(record, &id);
        }
    }

    fn forget(&mut self, record: bool, id: &str) {
        if record {
            if let Some((_, size, used)) = self.records.remove(id) {
                self.bytes -= size;
                self.by_use.remove(&used);
            }
        } else if let Some((_, used)) = self.became.remove(id) {
            self.bytes -= id.len() + 96;
            self.by_use.remove(&used);
        }
    }
}

/// The instrument store, with its hot layer in front.
pub struct HotStore {
    inner: Arc<dyn Store>,
    layer: Mutex<Layer>,
    bound: usize,
    /// M2 section 5 rule 5's bound on a writer's held records
    /// ([`HotStore::held_to`]); unset, as a reader's, unbounded.
    held_bound: std::sync::OnceLock<meridian_changes::held::Bound>,
}

impl HotStore {
    pub fn new(inner: Arc<dyn Store>, bound: usize) -> Self {
        Self {
            inner,
            layer: Mutex::new(Layer::default()),
            bound,
            held_bound: std::sync::OnceLock::new(),
        }
    }

    fn layer(&self) -> std::sync::MutexGuard<'_, Layer> {
        let mut layer = self.layer.lock().expect("the hot layer is poisoned");
        layer.follow_timelines();
        layer
    }

    /// Hold a writer's records to M2 section 5 rule 5's bound, its seat's
    /// over the instrument store's database: a record or replacement held
    /// answers from memory only while that database confirmed its token
    /// within one lease duration ([`meridian_changes::held::Bound`]); each
    /// commit through it confirms. A reader member's layer is never held to
    /// one (rules 6 and 7). Set once; a second is ignored.
    pub fn held_to(&self, bound: meridian_changes::held::Bound) {
        let _ = self.held_bound.set(bound);
    }

    /// Taken before a commit is sent: what it confirms if it is admitted.
    fn sending(&self) -> Option<meridian_changes::held::Sending> {
        self.held_bound
            .get()
            .map(meridian_changes::held::Bound::sending)
    }

    /// A commit sent at `sending` was admitted, where `wrote`: only an
    /// outcome that wrote the seat's captured row compared its token at the
    /// database (review-b2-part1 F1). A stale or missing write, a key
    /// already held, a replacement already recorded or a merge that changed
    /// nothing wrote none, and confirms nothing.
    fn confirmed(&self, sending: Option<meridian_changes::held::Sending>, wrote: bool) {
        if let (Some(bound), Some(sending), true) = (self.held_bound.get(), sending, wrote) {
            bound.confirmed(sending);
        }
    }

    /// The last check before an answer from memory of what was taken there
    /// once the layer had followed `timelines` raises. A head showing a
    /// higher token drops everything held first (review-b2-part1 F3). The
    /// bound's own read of the head can meet a new database timeline:
    /// nothing taken before it is answered.
    fn answers_from_memory(&self, timelines: u64) -> bool {
        use meridian_changes::held::Answer;
        match self
            .held_bound
            .get()
            .map(meridian_changes::held::Bound::answers)
        {
            None | Some(Answer::Memory) => timelines == raised(),
            Some(Answer::Record) => false,
            Some(Answer::Dropped) => {
                self.clear();
                false
            }
        }
    }

    /// How many records and replacements it holds, and their bytes.
    pub fn held(&self) -> (usize, usize, usize) {
        let layer = self.layer();
        (layer.records.len(), layer.became.len(), layer.bytes)
    }

    fn clear(&self) {
        self.layer().clear();
    }

    fn evict(&self, id: &str) {
        let mut layer = self.layer();
        layer.forget(true, id);
        layer.forget(false, id);
        layer.evicted += 1;
    }

    /// A reader member's following (contract v30, stage B): any change the
    /// writer committed empties the layer, as any write but a record's own
    /// does on the writer; a record read again is held again.
    pub fn follow(&self) {
        self.clear();
    }
}

impl Store for HotStore {
    fn by_id(&self, instrument_id: &str) -> Result<Option<Instrument>> {
        let held = {
            let mut layer = self.layer();
            if let Some((held, _, used)) = layer.records.get(instrument_id) {
                let (held, used) = (held.clone(), *used);
                layer.by_use.remove(&used);
                let tick = layer.touch(true, instrument_id);
                if let Some(entry) = layer.records.get_mut(instrument_id) {
                    entry.2 = tick;
                }
                Some((held, layer.timelines))
            } else {
                None
            }
        };
        if let Some((held, timelines)) = held {
            if self.answers_from_memory(timelines) {
                return Ok(held);
            }
        }
        let before = self.layer().evicted;
        let read = self.inner.by_id(instrument_id)?;
        let size = read
            .as_ref()
            .map_or(0, |record| crate::record::to_wire(record).encoded_len() * 2)
            + instrument_id.len()
            + 160;
        let mut layer = self.layer();
        if layer.evicted != before {
            return Ok(read);
        }
        layer.forget(true, instrument_id);
        let tick = layer.touch(true, instrument_id);
        layer.bytes += size;
        layer
            .records
            .insert(instrument_id.to_string(), (read.clone(), size, tick));
        layer.trim(self.bound);
        Ok(read)
    }

    fn replacement_of(&self, instrument_id: &str) -> Result<Option<String>> {
        let held = {
            let mut layer = self.layer();
            if let Some((held, used)) = layer.became.get(instrument_id) {
                let (held, used) = (held.clone(), *used);
                layer.by_use.remove(&used);
                let tick = layer.touch(false, instrument_id);
                if let Some(entry) = layer.became.get_mut(instrument_id) {
                    entry.1 = tick;
                }
                Some((held, layer.timelines))
            } else {
                None
            }
        };
        if let Some((held, timelines)) = held {
            if self.answers_from_memory(timelines) {
                return Ok(held);
            }
        }
        let before = self.layer().evicted;
        let read = self.inner.replacement_of(instrument_id)?;
        let mut layer = self.layer();
        if layer.evicted != before {
            return Ok(read);
        }
        layer.forget(false, instrument_id);
        let tick = layer.touch(false, instrument_id);
        layer.bytes += instrument_id.len() + 96;
        layer
            .became
            .insert(instrument_id.to_string(), (read.clone(), tick));
        layer.trim(self.bound);
        Ok(read)
    }

    fn write(&self, record: Instrument, expected: i64, entry: Version) -> Result<Written> {
        let id = record.instrument_id.clone();
        let sending = self.sending();
        let written = self.inner.write(record, expected, entry);
        self.confirmed(sending, matches!(written, Ok(Written::Stored)));
        self.evict(&id);
        written
    }

    fn mint(
        &self,
        candidate: Instrument,
        set_key: &str,
        first: Version,
    ) -> Result<(Instrument, Stood)> {
        let id = candidate.instrument_id.clone();
        let sending = self.sending();
        let minted = self.inner.mint(candidate, set_key, first);
        self.confirmed(sending, matches!(minted, Ok((_, Stood::Minted))));
        self.evict(&id);
        if let Ok((held, _)) = &minted {
            self.evict(&held.instrument_id);
        }
        minted
    }

    fn windows(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
    ) -> Result<Vec<(String, Identifier)>> {
        self.inner.windows(scheme, value, source)
    }

    fn matching(
        &self,
        scheme: &str,
        value: &str,
        source: &str,
        as_of_ns: i64,
    ) -> Result<Vec<Instrument>> {
        self.inner.matching(scheme, value, source, as_of_ns)
    }

    fn all(&self) -> Result<Vec<Instrument>> {
        self.inner.all()
    }

    fn each(&self, every: &mut dyn FnMut(Instrument) -> Result<bool>) -> Result<()> {
        self.inner.each(every)
    }

    fn count(&self) -> Result<usize> {
        self.inner.count()
    }

    fn history(&self, instrument_id: &str) -> Result<Vec<Version>> {
        self.inner.history(instrument_id)
    }

    fn note_conflict(&self, conflict: Conflict) -> Result<()> {
        let done = self.inner.note_conflict(conflict);
        self.clear();
        done
    }

    fn conflicts(&self) -> Result<Vec<Conflict>> {
        self.inner.conflicts()
    }

    fn replace(&self, replaced_id: &str, replaced_by: &str, now_ns: i64) -> Result<Replaced> {
        let sending = self.sending();
        let done = self.inner.replace(replaced_id, replaced_by, now_ns);
        self.confirmed(sending, matches!(done, Ok(Replaced::Recorded)));
        self.clear();
        done
    }

    fn replace_because(
        &self,
        replaced_id: &str,
        replaced_by: &str,
        cause: i32,
        now_ns: i64,
    ) -> Result<Replaced> {
        let sending = self.sending();
        let done = self
            .inner
            .replace_because(replaced_id, replaced_by, cause, now_ns);
        self.confirmed(sending, matches!(done, Ok(Replaced::Recorded)));
        self.clear();
        done
    }

    fn write_merge(&self, merge: MergeWrite) -> Result<bool> {
        let sending = self.sending();
        let written = self.inner.write_merge(merge);
        self.confirmed(sending, matches!(written, Ok(true)));
        self.clear();
        written
    }

    fn replacement_record(&self, replaced_id: &str) -> Result<Option<ReplacementKept>> {
        self.inner.replacement_record(replaced_id)
    }

    fn replacements_after(&self, sequence: i64, limit: usize) -> Result<Vec<ReplacementKept>> {
        self.inner.replacements_after(sequence, limit)
    }

    fn keep_template(
        &self,
        template: &meridian_domain::v1::SecurityTemplate,
        now_ns: i64,
    ) -> Result<bool> {
        let done = self.inner.keep_template(template, now_ns);
        self.clear();
        done
    }

    fn templates(&self) -> Result<Vec<meridian_domain::v1::SecurityTemplate>> {
        self.inner.templates()
    }

    fn keep_licence_list(
        &self,
        list: &meridian_domain::v1::LicenceList,
        now_ns: i64,
    ) -> Result<bool> {
        let done = self.inner.keep_licence_list(list, now_ns);
        self.clear();
        done
    }

    fn licence_list(&self) -> Result<Option<meridian_domain::v1::LicenceList>> {
        self.inner.licence_list()
    }

    fn state(&self, key: &str) -> Result<Option<String>> {
        self.inner.state(key)
    }

    fn set_state(&self, key: &str, value: &str) -> Result<()> {
        let done = self.inner.set_state(key, value);
        self.clear();
        done
    }

    fn keep_venue(&self, venue: &meridian_domain::v1::VenueRecord, now_ns: i64) -> Result<bool> {
        let done = self.inner.keep_venue(venue, now_ns);
        self.clear();
        done
    }

    fn venues(&self) -> Result<Vec<meridian_domain::v1::VenueRecord>> {
        self.inner.venues()
    }

    fn keep_calendar(
        &self,
        record: &meridian_domain::v1::CalendarRecord,
        now_ns: i64,
    ) -> Result<bool> {
        let done = self.inner.keep_calendar(record, now_ns);
        self.clear();
        done
    }

    fn keep_date_rule(
        &self,
        rule: &meridian_domain::v1::DateRuleVersion,
        now_ns: i64,
    ) -> Result<bool> {
        let done = self.inner.keep_date_rule(rule, now_ns);
        self.clear();
        done
    }

    fn calendar_versions(&self) -> Result<Vec<KeptCalendar>> {
        self.inner.calendar_versions()
    }

    fn date_rule_versions(&self) -> Result<Vec<KeptDateRule>> {
        self.inner.date_rule_versions()
    }

    fn keep_event_group(
        &self,
        group: &meridian_domain::v1::EventGroup,
        now_ns: i64,
    ) -> Result<Option<meridian_domain::v1::EventGroup>> {
        let done = self.inner.keep_event_group(group, now_ns);
        self.clear();
        done
    }

    fn event_groups(&self) -> Result<Vec<meridian_domain::v1::EventGroup>> {
        self.inner.event_groups()
    }

    fn keep_company(
        &self,
        company: &meridian_domain::v1::CompanyRecord,
        now_ns: i64,
    ) -> Result<bool> {
        let done = self.inner.keep_company(company, now_ns);
        self.clear();
        done
    }

    fn company(&self, company_id: &str) -> Result<Option<meridian_domain::v1::CompanyRecord>> {
        self.inner.company(company_id)
    }

    fn companies_with(
        &self,
        scheme: &str,
        value: &str,
    ) -> Result<Vec<meridian_domain::v1::CompanyRecord>> {
        self.inner.companies_with(scheme, value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;

    fn record(instrument_id: &str, symbol: &str, version: i64) -> Instrument {
        let identifier = Identifier {
            scheme: "symbol".into(),
            value: symbol.into(),
            source: "snaptrade".into(),
            valid_from_ns: 0,
            valid_to_ns: None,
            trading_currency: String::new(),
        };
        Instrument {
            instrument_id: instrument_id.into(),
            identifiers: vec![identifier],
            description: format!("{symbol} v{version}"),
            lifecycle_state: "INSTRUMENT_LIFECYCLE_STATE_ACTIVE".into(),
            version,
            record_time_ns: 100,
            ..Default::default()
        }
    }

    fn entry(instrument_id: &str, version: i64) -> Version {
        Version {
            prepared_call_id: Default::default(),
            acting_through_delegation: String::new(),
            client_name: String::new(),
            instrument_id: instrument_id.into(),
            version,
            operation: "mint".into(),
            changes: Vec::new(),
            person: String::new(),
            instance_id: "custody-1".into(),
            note: String::new(),
            merged_instrument_id: String::new(),
            record_time_ns: 100 + version,
        }
    }

    /// M2 section 5 rule 5's bound (P-7 (b)): the writer's held records
    /// answer from memory only within one lease duration of its database's
    /// last confirmation, a commit of its seat counted from the send. A
    /// raise elsewhere and the new owner's write, then the bound passing:
    /// the record's version, where the held one answered without limit.
    #[test]
    fn a_deposed_writers_held_records_answer_only_within_a_lease_duration_of_its_last_commit() {
        use meridian_changes::token::Token;
        use meridian_clock::{Clock, ManualClock};
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let hot = HotStore::new(Arc::clone(&primary), DEFAULT_BYTES);
        let held = Token {
            generation: 1,
            epoch: 5,
        };
        let head = Arc::new(std::sync::Mutex::new(held));
        let clock = Arc::new(ManualClock::at(1_700_000_000_000_000_000));
        hot.held_to(meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            move || held,
            {
                let head = head.clone();
                move |held| {
                    Ok(meridian_changes::held::Shown::of(
                        *head.lock().unwrap(),
                        held,
                    ))
                }
            },
        ));
        let id = minted(&hot, 1);
        assert_eq!(hot.by_id(&id).unwrap().unwrap().version, 1);
        assert_eq!(hot.held().0, 1, "held");
        // Another takes the seat, raises the head and writes.
        *head.lock().unwrap() = Token {
            generation: 1,
            epoch: 9,
        };
        primary
            .write(record(&id, "S1", 2), 1, entry(&id, 2))
            .unwrap();
        clock.advance(6_000_000_000 - 1);
        assert_eq!(
            hot.by_id(&id).unwrap().unwrap().version,
            1,
            "within one lease duration of its commit's send: held, M2 6.3's limit"
        );
        clock.advance(1);
        assert_eq!(
            hot.by_id(&id).unwrap().unwrap().version,
            2,
            "past it, its head raised: the record's"
        );
    }

    /// review-b2-part1 F1: only a commit that wrote the seat's captured row
    /// -- compared at the database -- confirms. A stale write, or a mint of a
    /// key already held, compared nothing there: a deposed writer's such
    /// outcome after the raise renews nothing, and past the bound its held
    /// record is the record's to answer.
    #[test]
    fn an_outcome_that_wrote_nothing_confirms_nothing() {
        use meridian_changes::token::Token;
        use meridian_clock::{Clock, ManualClock};
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let hot = HotStore::new(Arc::clone(&primary), DEFAULT_BYTES);
        let held = Token {
            generation: 1,
            epoch: 5,
        };
        let head = Arc::new(std::sync::Mutex::new(held));
        let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let clock = Arc::new(ManualClock::at(1_700_000_000_000_000_000));
        hot.held_to(meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            move || held,
            {
                let (head, reads) = (head.clone(), reads.clone());
                move |held| {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(meridian_changes::held::Shown::of(
                        *head.lock().unwrap(),
                        held,
                    ))
                }
            },
        ));
        let x = minted(&hot, 1);
        let y = minted(&hot, 2);
        assert_eq!(hot.by_id(&y).unwrap().unwrap().version, 1);
        assert_eq!(hot.held().0, 1, "held");
        clock.advance(5_000_000_000);
        // Another takes the seat, raises the head and writes X.
        *head.lock().unwrap() = Token {
            generation: 1,
            epoch: 9,
        };
        primary.write(record(&x, "S1", 2), 1, entry(&x, 2)).unwrap();
        // The deposed writer's own: stale, and a mint of a key held.
        assert!(matches!(
            hot.write(record(&x, "S1", 2), 1, entry(&x, 2)).unwrap(),
            Written::Stale { .. }
        ));
        let key = crate::store::IdentifierSet::new([Asked {
            scheme: "symbol".into(),
            value: "S2".into(),
            source: "snaptrade".into(),
        }])
        .key();
        assert_eq!(
            hot.mint(record("LCL-0009", "S2", 1), &key, entry("LCL-0009", 1))
                .unwrap()
                .1,
            Stood::AlreadyHeld
        );
        assert_eq!(hot.by_id(&y).unwrap().unwrap().version, 1);
        assert_eq!(hot.held().0, 1, "held again");
        clock.advance(2_000_000_000);
        assert_eq!(hot.by_id(&y).unwrap().unwrap().version, 1);
        assert_eq!(
            reads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "seven seconds from the last commit that wrote: past the bound, its head read, then the record"
        );
    }

    /// review-b2-part1 F11: a commit confirms. With the store's head
    /// silent, a held record read within one lease duration of a write's
    /// send is answered from memory, with no head read.
    #[test]
    fn a_commit_confirms_the_held_records_with_the_database_silent() {
        use meridian_changes::token::Token;
        use meridian_clock::{Clock, ManualClock};
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let hot = HotStore::new(Arc::clone(&primary), DEFAULT_BYTES);
        let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let clock = Arc::new(ManualClock::at(1_700_000_000_000_000_000));
        hot.held_to(meridian_changes::held::Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || Token {
                generation: 1,
                epoch: 5,
            },
            {
                let reads = reads.clone();
                move |_| {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err("the database does not answer".to_string())
                }
            },
        ));
        let id = minted(&hot, 1);
        // Past the mint's window by the read: only the write confirms.
        clock.advance(3_000_000_000);
        assert_eq!(
            hot.write(record(&id, "S1", 2), 1, entry(&id, 2)).unwrap(),
            Written::Stored
        );
        assert_eq!(hot.by_id(&id).unwrap().unwrap().version, 2);
        clock.advance(6_000_000_000 - 1);
        assert_eq!(hot.by_id(&id).unwrap().unwrap().version, 2);
        assert_eq!(hot.held().0, 1, "held");
        assert_eq!(
            reads.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the write confirmed it"
        );
    }

    /// review-b2-part1 F11: the window is counted from a write's send,
    /// taken before it goes. Here the write takes four seconds (the layer
    /// under this one stamps its own send four seconds on); two seconds
    /// after it, six from the send, the held record is the record's, after
    /// a head read.
    #[test]
    fn the_window_runs_from_a_writes_send_not_its_commit() {
        use meridian_changes::held::{Bound, Shown};
        use meridian_changes::token::Token;
        use meridian_clock::{Clock, ManualClock};
        const HELD: Token = Token {
            generation: 1,
            epoch: 5,
        };
        let clock = Arc::new(ManualClock::at(1_700_000_000_000_000_000));
        let under = Arc::new(HotStore::new(Arc::new(MemoryStore::new()), DEFAULT_BYTES));
        let slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
        under.held_to(Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            {
                let (clock, slow) = (clock.clone(), slow.clone());
                move || {
                    if slow.swap(false, std::sync::atomic::Ordering::SeqCst) {
                        clock.advance(4_000_000_000);
                    }
                    HELD
                }
            },
            |held| Ok(Shown::of(HELD, held)),
        ));
        let hot = HotStore::new(under as Arc<dyn Store>, DEFAULT_BYTES);
        let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
        hot.held_to(Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || HELD,
            {
                let reads = reads.clone();
                move |_| {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Err("the database does not answer".to_string())
                }
            },
        ));
        let id = minted(&hot, 1);
        clock.advance(3_000_000_000);
        slow.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            hot.write(record(&id, "S1", 2), 1, entry(&id, 2)).unwrap(),
            Written::Stored
        );
        assert!(
            !slow.load(std::sync::atomic::Ordering::SeqCst),
            "the write took its time"
        );
        assert_eq!(hot.by_id(&id).unwrap().unwrap().version, 2);
        clock.advance(2_000_000_000);
        assert_eq!(hot.by_id(&id).unwrap().unwrap().version, 2);
        assert_eq!(
            reads.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "six seconds from the send: the head read, then the record"
        );
    }

    /// review-b2-part1 F3: a head showing a higher token past the bound
    /// drops everything the writer holds, not only the record read: another
    /// holds the seat. The record read is held again from the record.
    #[test]
    fn a_head_raised_past_the_bound_drops_every_record_held() {
        use meridian_changes::held::{Bound, Shown};
        use meridian_changes::token::Token;
        use meridian_clock::{Clock, ManualClock};
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let hot = HotStore::new(Arc::clone(&primary), DEFAULT_BYTES);
        let clock = Arc::new(ManualClock::at(1_700_000_000_000_000_000));
        hot.held_to(Bound::new(
            clock.clone() as Arc<dyn Clock>,
            std::time::Duration::from_secs(6),
            || Token {
                generation: 1,
                epoch: 5,
            },
            |_| Ok(Shown::Higher),
        ));
        let (x, y) = (minted(&hot, 1), minted(&hot, 2));
        hot.by_id(&x).unwrap();
        hot.by_id(&y).unwrap();
        assert_eq!(hot.held().0, 2, "both held");
        // Another takes the seat and writes X.
        primary.write(record(&x, "S1", 2), 1, entry(&x, 2)).unwrap();
        clock.advance(6_000_000_000);
        assert_eq!(hot.by_id(&x).unwrap().unwrap().version, 2, "the record's");
        assert_eq!(hot.held().0, 1, "Y dropped with it; X held again");
    }

    fn minted(store: &dyn Store, n: usize) -> String {
        let id = format!("LCL-{n:04}");
        let key = crate::store::IdentifierSet::new([Asked {
            scheme: "symbol".into(),
            value: format!("S{n}"),
            source: "snaptrade".into(),
        }])
        .key();
        store
            .mint(record(&id, &format!("S{n}"), 1), &key, entry(&id, 1))
            .unwrap();
        id
    }

    /// Contract v30, stage B: a reader's layer is emptied by each change it
    /// follows, so a record the writer wrote is read again, and a reader
    /// writes nothing.
    #[test]
    fn a_readers_layer_follows_the_writers_changes_and_it_writes_nothing() {
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let id = minted(primary.as_ref(), 1);
        let hot = Arc::new(HotStore::new(Arc::clone(&primary), DEFAULT_BYTES));
        let reader = crate::reader::ReaderStore::new(Arc::clone(&hot), Arc::clone(&primary), None);
        assert_eq!(reader.by_id(&id).unwrap().unwrap().version, 1);
        assert_eq!(hot.held().0, 1);
        // The writer writes; held until followed.
        primary
            .write(record(&id, "S1", 2), 1, entry(&id, 2))
            .unwrap();
        assert_eq!(reader.by_id(&id).unwrap().unwrap().version, 1);
        hot.follow();
        assert_eq!(hot.held().0, 0);
        assert_eq!(reader.by_id(&id).unwrap().unwrap().version, 2);
        assert!(reader
            .write(record(&id, "S1", 3), 2, entry(&id, 3))
            .is_err());
        assert!(reader.set_state("k", "v").is_err());
        assert_eq!(primary.by_id(&id).unwrap().unwrap().version, 2);
    }

    /// Contract v30, stage B (the resilience spec's section 5, approved
    /// 2026-11-10): a reader answers at the position it was answered at --
    /// its own applied position from its hot layer, the primary's past its
    /// wait. The instrument store's replies carry no store position of their
    /// own (no reference reply has a watermark; a list's `sequence` is the
    /// last item it read), so what a reply says is the record it answers.
    #[test]
    fn an_instrument_readers_answer_is_at_its_own_position_or_the_primarys_past_its_wait() {
        use meridian_bus::read_after::{Position, Reads};
        use meridian_pb::v1::{PartitionSequence, Watermark};
        struct At(u64);
        impl Position for At {
            fn heads(
                &self,
                _: &[String],
            ) -> std::result::Result<std::collections::HashMap<String, u64>, String> {
                Ok([("instruments".to_string(), self.0)].into())
            }
        }
        let primary: Arc<dyn Store> = Arc::new(MemoryStore::new());
        let id = minted(primary.as_ref(), 1);
        let hot = Arc::new(HotStore::new(Arc::clone(&primary), DEFAULT_BYTES));
        let reader = crate::reader::ReaderStore::new(Arc::clone(&hot), Arc::clone(&primary), None);
        assert_eq!(reader.by_id(&id).unwrap().unwrap().version, 1);
        // The writer writes at 2; the reader has applied to 1.
        primary
            .write(record(&id, "S1", 2), 1, entry(&id, 2))
            .unwrap();
        let reads = Reads::default();
        reads.keep("reference", Arc::new(At(1)));
        reads.keep_primary("reference", Arc::new(At(2)));
        reads.set_bound(std::time::Duration::from_millis(20));
        let at = |sequence| Watermark {
            partitions: vec![PartitionSequence {
                partition: "instruments".into(),
                sequence,
                epoch: 0,
                generation: 0,
            }],
        };
        let version = |asked: u64| {
            reads
                .answer(
                    "platform.reference.query.resolve-instrument",
                    &at(asked),
                    || reader.by_id(&id).map_err(|failed| failed.to_string()),
                )
                .unwrap()
                .unwrap()
                .version
        };
        assert_eq!(version(1), 1, "at its own position: its hot layer's");
        assert_eq!(
            version(2),
            2,
            "past its wait: the primary's, never its own behind it"
        );
    }

    /// Step 3a: the same answer as the record, before and after each write,
    /// under a bound small enough to evict.
    #[test]
    fn records_by_id_and_what_each_became_answer_as_the_record_does() {
        for bound in [DEFAULT_BYTES, 1_500] {
            let inner: Arc<dyn Store> = Arc::new(MemoryStore::new());
            let hot = HotStore::new(Arc::clone(&inner), bound);
            let ids: Vec<String> = (0..12).map(|n| minted(&hot, n)).collect();
            let same = |hot: &HotStore| {
                for id in ids.iter().chain(std::iter::once(&"LCL-NONE".to_string())) {
                    assert_eq!(hot.by_id(id).unwrap(), inner.by_id(id).unwrap(), "{id}");
                    assert_eq!(
                        crate::replace::current(hot, id).unwrap(),
                        crate::replace::current(inner.as_ref(), id).unwrap()
                    );
                }
            };
            same(&hot);
            same(&hot);
            assert!(hot.held().2 <= bound.max(1_500), "held past its bound");
            // A record written, one replaced by another: the next read answers it.
            let mut changed = hot.by_id(&ids[3]).unwrap().unwrap();
            changed.version = 2;
            changed.description = "renamed".into();
            assert_eq!(
                hot.write(changed, 1, entry(&ids[3], 2)).unwrap(),
                Written::Stored
            );
            hot.replace(&ids[5], &ids[6], 200).unwrap();
            same(&hot);
            assert_eq!(hot.by_id(&ids[3]).unwrap().unwrap().description, "renamed");
            assert_eq!(crate::replace::current(&hot, &ids[5]).unwrap(), ids[6]);
        }
    }
}
