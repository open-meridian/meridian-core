//! The book in memory, behind the same trait the Postgres store answers: for
//! the unit tests, which hold the rules to it, and for nothing else. One lock
//! over everything, which is the partition lock and the transaction at once.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use meridian_domain::v1::{AccountAttributes, AccountFigures, BookPosition, Break};

use crate::book::Book;
use crate::journal::Entry;
use crate::order_reads;
use crate::reads::{self, above, position_key};
use crate::store::{
    first_partition_of, is_account, Acted, AttributesRead, BreaksRead, Decide, FiguresRead,
    HistoryRead, InstructionsRead, LocatesRead, Mark, OrdersPage, OrdersRead, Page, PositionsRead,
    Record, Result, Store, StoreError, CONTROL_PARTITION, FIRST_PARTITION,
};

#[derive(Default)]
struct State {
    heads: BTreeMap<String, u64>,
    journals: BTreeMap<String, Vec<Entry>>,
    books: BTreeMap<String, Book>,
    replies: HashMap<String, Vec<u8>>,
    requests: HashMap<String, Vec<u8>>,
    /// Each entry's by (account, sender, message identifier) (M8 3.9).
    by_message: HashMap<(String, String, String), String>,
    /// Each entry's by (account, sender, key) (M8 3.2).
    by_key: HashMap<(String, String, String), String>,
    /// Each entry's actor, as a key's match compares it.
    actors: HashMap<String, String>,
    cash: BTreeMap<String, meridian_domain::money::Resolution>,
    /// Every partition's epoch (step 3a), and each entry's, by its ID.
    epoch: u64,
    epochs: HashMap<String, u64>,
}

pub struct MemoryStore {
    state: Mutex<State>,
    fence: meridian_changes::Fence,
    /// Each plugin shard's highest epoch seen (step 3d, checkpoint 5, item
    /// 32): `book_shard_fence`, as Postgres keeps it.
    shards: meridian_changes::shard_fence::Memory,
    /// Its partitions (step 3d): a new account placed over them by its ID,
    /// as a test double places it; the owner label is the writer's to read.
    partitions: u32,
    /// The integrity findings kept beside the journal (M8 4.3), each once,
    /// with when each was found: `book_integrity_finding`, as Postgres keeps
    /// it, owed to `~control` until journalled.
    findings: Mutex<Vec<(meridian_changes::integrity::Finding, i64)>>,
    /// Who is told of each commit, with the epoch its entry was kept under
    /// ([`Store::on_commit`]).
    committed: Mutex<Option<crate::store::Committed>>,
    /// A test's crash (step 3d's property test): an act it names, by its
    /// account and idempotency key, fails as a writer gone mid-way would.
    #[cfg(test)]
    crash: Mutex<Option<Crash>>,
    /// A test's account written by another writer group: its acts are
    /// refused here naming the group, the request marked to be handed to it.
    #[cfg(test)]
    elsewhere: Mutex<Option<(String, u32)>>,
    /// A test's unreadable book (M8 7.2's fail-closed read): reading the
    /// book this key names fails as an unanswering database's would.
    #[cfg(test)]
    unreadable: Mutex<Option<String>>,
    /// What a test does once an account's book is read, before the reader
    /// has it: what is journalled between two of one pass's reads.
    #[cfg(test)]
    on_read: Mutex<Option<OnRead>>,
    /// The partitions a test has another writer group write: a request
    /// addressed to an owner value about one is that group's.
    #[cfg(test)]
    others: Mutex<Vec<(String, u32)>>,
}

/// The control partition's head, as [`MemoryStore::unreadable`] names it.
#[cfg(test)]
pub(crate) const CONTROL_HEAD: &str = "the control partition's head";

/// Which acts a test's crash fails: by account and idempotency key.
#[cfg(test)]
pub(crate) type Crash = Box<dyn Fn(&str, &str) -> bool + Send>;

/// What a test does at each read of a book, by its account.
#[cfg(test)]
pub(crate) type OnRead = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

impl State {
    /// Its heads as a mark: this store keeps no owner's token.
    fn mark(&self) -> Mark {
        let heads = self.heads.iter();
        heads.map(|(p, at)| (p.clone(), (*at).into())).collect()
    }
}

#[cfg(test)]
impl MemoryStore {
    /// `account` is writer group `group`'s from now, as the record names it:
    /// what a store of several groups says of another's under its lock.
    pub(crate) fn written_by(&self, account: &str, group: u32) {
        *self.elsewhere.lock().expect("unpoisoned") = Some((account.to_string(), group));
    }

    /// Fail each act `crash` names until it is lifted with `None`.
    pub(crate) fn crash_when(&self, crash: Option<Crash>) {
        *self.crash.lock().expect("unpoisoned") = crash;
    }

    /// Fail every read of `key`'s book, or of the account a record of ID
    /// `key` is in, until it is lifted with `None`.
    pub(crate) fn unreadable(&self, key: Option<&str>) {
        *self.unreadable.lock().expect("unpoisoned") = key.map(str::to_string);
    }

    /// Do `then` after each read of a book, until it is lifted with `None`.
    pub(crate) fn on_read(&self, then: Option<OnRead>) {
        *self.on_read.lock().expect("unpoisoned") = then;
    }

    /// `partition` writer group `group`'s, to a request addressed to an
    /// owner value.
    pub(crate) fn anothers(&self, partition: &str, group: u32) {
        let mut others = self.others.lock().expect("unpoisoned");
        others.push((partition.to_string(), group));
    }

    /// `partition`'s head gone, as a database missing its row has it.
    pub(crate) fn forget_head(&self, partition: &str) {
        self.state().heads.remove(partition);
    }

    /// `partition` as a restore to a time leaves it (step 3d; section 6.4):
    /// every entry numbered past `sequence` gone, with what it answered and
    /// the keys it held, and each account it touched replayed from what is
    /// left. Another partition is as it was: a restore across databases
    /// takes each database to its own time.
    pub(crate) fn restore_partition_to(&self, partition: &str, sequence: u64) {
        let mut state = self.state();
        let mut gone: Vec<Entry> = Vec::new();
        for journal in state.journals.values_mut() {
            let (kept, lost): (Vec<Entry>, Vec<Entry>) = journal.drain(..).partition(|entry| {
                entry.partition != partition || entry.first_sequence <= sequence
            });
            *journal = kept;
            gone.extend(lost);
        }
        for entry in &gone {
            state.replies.remove(&entry.entry_id);
            state.requests.remove(&entry.entry_id);
            state.by_message.retain(|_, id| *id != entry.entry_id);
            state.by_key.retain(|_, id| *id != entry.entry_id);
            state.actors.remove(&entry.entry_id);
        }
        let touched: std::collections::BTreeSet<String> =
            gone.iter().map(|entry| entry.account_id.clone()).collect();
        for account in touched {
            let journal = state.journals.get(&account).cloned().unwrap_or_default();
            match journal.first() {
                Some(first) => {
                    let book = Book::replay(&account, &first.partition.clone(), &journal)
                        .expect("a journal replays");
                    state.books.insert(account, book);
                }
                None => {
                    state.books.remove(&account);
                }
            }
        }
        state.heads.insert(partition.to_string(), sequence);
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryStore {
    pub fn new() -> Self {
        let mut state = State::default();
        state.heads.insert(FIRST_PARTITION.to_string(), 0);
        state.heads.insert(CONTROL_PARTITION.to_string(), 0);
        state.epoch = 1;
        MemoryStore {
            state: Mutex::new(state),
            fence: meridian_changes::Fence::new(),
            shards: Default::default(),
            partitions: 1,
            findings: Mutex::new(Vec::new()),
            committed: Mutex::new(None),
            #[cfg(test)]
            crash: Mutex::new(None),
            #[cfg(test)]
            elsewhere: Mutex::new(None),
            #[cfg(test)]
            unreadable: Mutex::new(None),
            #[cfg(test)]
            on_read: Mutex::new(None),
            #[cfg(test)]
            others: Mutex::default(),
        }
    }

    /// The same store over `count` partitions (step 3d), each new account
    /// placed by rendezvous hashing of its ID.
    pub fn with_partitions(mut self, count: u32) -> Self {
        self.partitions = count.max(1);
        let mut state = self.state();
        for n in 0..self.partitions {
            state
                .heads
                .entry(crate::store::partition_named(n))
                .or_insert(0);
        }
        drop(state);
        self
    }

    /// Where a new key starts: an account placed over the partitions.
    fn starts_in(&self, key: &str) -> String {
        if self.partitions > 1 && is_account(key) {
            crate::store::placement_of(key, self.partitions)
        } else {
            first_partition_of(key).to_string()
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("the book's lock is poisoned")
    }
}

/// The actor an entry records, as a key's match compares it (M8 3.2).
fn actor_of(entry: &Entry) -> String {
    entry
        .meta
        .actor
        .as_ref()
        .map(crate::store::actor_key)
        .unwrap_or_else(|| "system".into())
}

impl MemoryStore {
    /// One try of [`Store::act`].
    fn act_once(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        caller: &crate::store::Caller,
        decide: &mut Decide<'_>,
    ) -> Result<Acted> {
        #[cfg(test)]
        if self
            .crash
            .lock()
            .expect("unpoisoned")
            .as_ref()
            .is_some_and(|crash| crash(account_id, idempotency_key))
        {
            return Err(StoreError::Unavailable(format!(
                "the writer stopped before {account_id}'s act {idempotency_key}"
            )));
        }
        let mut state = self.state();
        // A key's scope is (account, sender, key), its actor compared; then
        // the message identifier's, (account, sender, message), its request
        // compared (M8 3.2, 3.9).
        let scoped = |id: &str| {
            (
                account_id.to_string(),
                caller.sender.clone(),
                id.to_string(),
            )
        };
        if let Some(entry_id) = (!idempotency_key.is_empty())
            .then(|| state.by_key.get(&scoped(idempotency_key)))
            .flatten()
        {
            if state.requests[entry_id] != request {
                return Err(StoreError::conflict(idempotency_key, account_id));
            }
            if caller.sender != crate::store::BOOK_SENDER && state.actors[entry_id] != caller.actor
            {
                return Err(StoreError::conflict_of_actor(idempotency_key, account_id));
            }
            return Ok(Acted::Duplicate(state.replies[entry_id].clone()));
        }
        // A key's old form, kept before the cut-over by the same sender at
        // the new form's level, is the new form's act (M8 24.1 item 3;
        // review F9): answered as it was. Part of the key's check, so before
        // the message's (3.9; review F15).
        // INTERIM(v33): the old key forms of a fact key are matched for one release, expand-phase code N+1 drops (M8 24.1 item 3)
        if let Some(entry_id) = caller.old_keys.iter().find_map(|old| {
            state.by_key.get(&scoped(old)).filter(|entry_id| {
                crate::execution_id::held_at_old_forms_level(&state.requests[*entry_id])
            })
        }) {
            return Ok(Acted::Duplicate(state.replies[entry_id].clone()));
        }
        if let Some(entry_id) = (!message_id.is_empty())
            .then(|| state.by_message.get(&scoped(message_id)))
            .flatten()
        {
            if state.requests[entry_id] != request {
                return Err(StoreError::conflict_of_message(message_id, account_id));
            }
            return Ok(Acted::Duplicate(state.replies[entry_id].clone()));
        }
        let mut book = state
            .books
            .get(account_id)
            .cloned()
            .unwrap_or_else(|| Book::new(account_id, &self.starts_in(account_id)));
        let epoch = self.fence.adopt_once(state.epoch);
        // The compare (M2 3.3): lower refused, equal passes, higher raises.
        if let meridian_changes::Admitted::Raises(to) = self.fence.compare(state.epoch)? {
            state.epoch = to.epoch;
        }
        // An account between its move's close and its open is held, but for
        // the open, which is numbered in its new partition (step 3d).
        let acting_in = match moving_to(&book) {
            Some(to) if crate::moves::is_book_open(idempotency_key, &caller.sender) => to,
            Some(to) => {
                return Err(StoreError::Held(format!(
                    "account {account_id} is moving to {to}: ask again in a moment"
                )))
            }
            None => book.partition.clone(),
        };
        let head = state.heads.get(&acting_in).copied().unwrap_or(0);
        // The book holds no entry's body, as a store's never does (contract
        // v26, W9.10): each one a decision asks for is read from the journal,
        // so every test drives the bodies-on-demand path.
        let journal = state.journals.get(account_id);
        let decided = crate::store::with_bodies(
            &mut book,
            |_, ids| {
                Ok(journal
                    .into_iter()
                    .flatten()
                    .filter(|entry| ids.contains(&entry.entry_id))
                    .map(|entry| (entry.entry_id.clone(), entry.body.clone()))
                    .collect())
            },
            |book| decide(book, head),
        )?;
        let entry = decided.entry.clone();
        // Every act any test makes holds the snapshot to the full replay
        // (contract v25, W9.10): the book before it, through a snapshot's
        // bytes, plus this entry, is the book after it.
        #[cfg(test)]
        crate::snapshot::tests::holds_across(&book, &entry, &decided.book);
        state
            .heads
            .insert(entry.partition.clone(), entry.last_sequence);
        state.epochs.insert(entry.entry_id.clone(), epoch);
        state
            .replies
            .insert(entry.entry_id.clone(), decided.reply.clone());
        state
            .requests
            .insert(entry.entry_id.clone(), request.to_vec());
        let scoped = |id: &str| {
            (
                entry.account_id.clone(),
                caller.sender.clone(),
                id.to_string(),
            )
        };
        if !entry.message_id.is_empty() {
            state
                .by_message
                .insert(scoped(&entry.message_id), entry.entry_id.clone());
        }
        if !entry.idempotency_key.is_empty() {
            state
                .by_key
                .insert(scoped(&entry.idempotency_key), entry.entry_id.clone());
        }
        state
            .actors
            .insert(entry.entry_id.clone(), actor_of(&entry));
        state
            .journals
            .entry(account_id.to_string())
            .or_default()
            .push(entry);
        let mut kept = decided.book.clone();
        kept.release_bodies();
        state.books.insert(account_id.to_string(), kept);
        Ok(Acted::Committed(Box::new(decided)))
    }
}

impl Store for MemoryStore {
    /// One store and one group: every partition is its own.
    fn answers_as_routed(&self, _partition: &str) -> Result<()> {
        #[cfg(test)]
        if meridian_bus::routing::asked::now().is_some() {
            let others = self.others.lock().expect("unpoisoned");
            if let Some((partition, group)) = others.iter().find(|(held, _)| held == _partition) {
                return Err(StoreError::NotOwned {
                    partition: partition.clone(),
                    group: *group,
                });
            }
        }
        Ok(())
    }

    fn partition_count(&self) -> u32 {
        self.partitions
    }

    fn keep_finding(
        &self,
        finding: &meridian_changes::integrity::Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        let mut kept = self.findings.lock().expect("unpoisoned");
        // Once by its partition and words (M8 4.3): an act refused again at
        // a later sequence is the same finding.
        let same = |held: &meridian_changes::integrity::Finding| {
            (&held.partition, &held.what) == (&finding.partition, &finding.what)
        };
        if !kept.iter().any(|(held, _)| same(held)) {
            kept.push((finding.clone(), found_at_ns));
        }
        Ok(())
    }

    /// Each finding kept, by its place in the list, as Postgres owes each by
    /// its row; the control journal's own key makes it once.
    fn control_records_owed(&self) -> Result<Vec<crate::control::Owed>> {
        use prost::Message;
        let kept = self.findings.lock().expect("unpoisoned");
        Ok(kept
            .iter()
            .enumerate()
            .map(|(row, (found, found_at_ns))| crate::control::Owed {
                key: format!("control-record:finding:{}", row + 1),
                kind: meridian_changes::records::FINDING,
                body: meridian_changes::records::finding(
                    "bor",
                    crate::conservation::check_of(&found.what),
                    found,
                    *found_at_ns,
                )
                .encode_to_vec(),
                reason: format!("an integrity finding: {}", found.what),
            })
            .collect())
    }

    fn partition_of(&self, account_id: &str) -> Option<String> {
        let state = self.state();
        let book = state.books.get(account_id)?;
        // Between a move's close and its open: its new partition's (step 3d).
        Some(moving_to(book).unwrap_or_else(|| book.partition.clone()))
    }

    fn act_stamped(
        &self,
        account_id: &str,
        message_id: &str,
        idempotency_key: &str,
        request: &[u8],
        caller: &crate::store::Caller,
        shard: Option<&crate::store::ShardStamp>,
        decide: &mut Decide<'_>,
    ) -> Result<Acted> {
        #[cfg(test)]
        if let Some((_, group)) = (self.elsewhere.lock().expect("unpoisoned").as_ref())
            .filter(|(account, _)| account == account_id)
        {
            return Err(StoreError::NotOwned {
                partition: self.partition_of(account_id).unwrap_or_default(),
                group: *group,
            });
        }
        #[cfg(test)]
        if self.unreadable.lock().expect("unpoisoned").as_deref() == Some(account_id) {
            return Err(StoreError::Unavailable(format!(
                "{account_id}'s book did not answer"
            )));
        }
        // Its plugin shard's epoch first (step 3d, checkpoint 5, item 32).
        if let Some(Err(fenced)) = self.shards.check(&[shard]).pop() {
            return Err(StoreError::ShardFenced(fenced));
        }
        // Held while its move is between its close and its open (step 3d;
        // section 6.8): tried again for at most the hold.
        let acted = crate::moves::holding(crate::moves::hold(), || {
            self.act_once(
                account_id,
                message_id,
                idempotency_key,
                request,
                caller,
                decide,
            )
        })?;
        // Told with the epoch its entry was kept under, as the commit kept
        // it: never the fence's, read again after it.
        if let Acted::Committed(decided) = &acted {
            let epoch = self.state().epochs.get(&decided.entry.entry_id).copied();
            let observer = self.committed.lock().expect("unpoisoned");
            if let (Some(epoch), Some(observer)) = (epoch, observer.as_ref()) {
                observer(epoch, &[decided.as_ref()]);
            }
        }
        Ok(acted)
    }

    fn on_commit(&self, observer: crate::store::Committed) -> bool {
        *self.committed.lock().expect("unpoisoned") = Some(observer);
        true
    }

    fn raise_shard(&self, instance: &str, shard: u32, epoch: u64) -> Result<u64> {
        Ok(self.shards.raise_to(instance, shard, epoch))
    }

    fn book(&self, account_id: &str) -> Result<Book> {
        #[cfg(test)]
        if self.unreadable.lock().expect("unpoisoned").as_deref() == Some(account_id) {
            return Err(StoreError::Unavailable(format!(
                "{account_id}'s book did not answer"
            )));
        }
        // Every entry's book is kept, which is a snapshot at every entry.
        let book = self.state().books.get(account_id).cloned();
        #[cfg(test)]
        {
            let then = self.on_read.lock().expect("unpoisoned").clone();
            if let Some(then) = then {
                then(account_id);
            }
        }
        Ok(book.unwrap_or_else(|| Book::new(account_id, &self.starts_in(account_id))))
    }

    fn journal(&self, account_id: &str) -> Result<Vec<Entry>> {
        Ok(crate::journal::in_order(
            self.state()
                .journals
                .get(account_id)
                .cloned()
                .unwrap_or_default(),
        ))
    }

    fn adopt(&self) -> Result<u64> {
        let state = self.state();
        Ok(self.fence.adopt_once(state.epoch))
    }

    fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    fn take_over(&self, _by: &meridian_changes::TookOver) -> Result<u64> {
        let mut state = self.state();
        state.epoch += 1;
        self.fence.adopt(state.epoch);
        Ok(state.epoch)
    }

    fn forget_taken(&self) {
        self.fence.forget_taken();
    }

    fn head_epoch(&self) -> Result<u64> {
        Ok(self.state().epoch)
    }

    /// No generation and no second member here: its epoch at generation 0,
    /// written out, never a trait default (review-b2-part1 F10).
    fn token(&self) -> meridian_changes::token::Token {
        meridian_changes::token::Token {
            generation: 0,
            epoch: self.epoch(),
        }
    }

    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        Ok(meridian_changes::held::Shown::of(
            meridian_changes::token::Token {
                generation: 0,
                epoch: self.head_epoch()?,
            },
            held,
        ))
    }

    /// Every partition is written at its one epoch, and none is let go.
    fn partition_token(&self, _: &str, _: usize) -> meridian_changes::token::Token {
        self.token()
    }

    fn partition_shows(
        &self,
        _: &str,
        _: usize,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        self.head_shows(held)
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        let state = self.state();
        let head = *state
            .heads
            .get(partition)
            .ok_or_else(|| meridian_changes::ReadError::UnknownPartition(partition.to_string()))?;
        let mut entries: Vec<&Entry> = state
            .journals
            .values()
            .flatten()
            .filter(|entry| entry.partition == partition && entry.last_sequence > after)
            .collect();
        entries.sort_by_key(|entry| entry.last_sequence);
        let mut page = meridian_changes::Page::new(most_bytes);
        for entry in entries {
            let epoch = state.epochs.get(&entry.entry_id).copied().unwrap_or(1);
            if !page.take(entry.to_change(epoch, meridian_changes::origin())) {
                break;
            }
        }
        Ok(meridian_changes::ReadChangesReply {
            changes: page.changes,
            head,
            lowest_kept: u64::from(head > 0),
            epoch: state.epoch,
            after_sequence: 0,
        })
    }

    fn accounts(&self) -> Result<Vec<String>> {
        Ok(self
            .state()
            .journals
            .keys()
            .filter(|key| is_account(key))
            .cloned()
            .collect())
    }

    fn heads(&self) -> Result<Mark> {
        Ok(self.state().mark())
    }

    fn accounts_holding(&self, instrument_id: &str) -> Result<Vec<String>> {
        Ok(self
            .state()
            .books
            .iter()
            .filter(|(_, book)| {
                book.positions
                    .iter()
                    .any(|((held, _, _), position)| held == instrument_id && !position.removed)
                    || book
                        .breaks
                        .values()
                        .any(|record| names(record, instrument_id))
            })
            .map(|(account, _)| account.clone())
            .collect())
    }

    fn instruments_held(&self) -> Result<Vec<String>> {
        let state = self.state();
        let mut found = std::collections::BTreeSet::new();
        for book in state.books.values() {
            for ((instrument, _, _), position) in &book.positions {
                if !position.removed {
                    found.insert(instrument.clone());
                }
            }
            for record in book.breaks.values() {
                if let Some(instrument) = open_break_instrument(record) {
                    found.insert(instrument.to_string());
                }
            }
        }
        Ok(found.into_iter().collect())
    }

    fn positions(&self, read: &PositionsRead) -> Result<Page<BookPosition>> {
        read.scope.admit(&read.account_id)?;
        if !read.business_date.is_empty() || read.at.is_some() {
            return reads::positions_as_of(self, read);
        }
        let state = self.state();
        let after = if read.cursor.is_empty() {
            None
        } else {
            Some(reads::from_position_cursor(&read.cursor)?)
        };
        let mut records = Vec::new();
        for (account, book) in &state.books {
            if !read.scope.answers(&read.account_id, account) {
                continue;
            }
            for position in book.positions.values() {
                let record = position.record(account)?;
                let wanted = match &read.since {
                    Some(since) => above(record.last_change.as_ref(), since),
                    None => !record.removed,
                };
                if !wanted
                    || after
                        .as_ref()
                        .is_some_and(|after| position_key(&record) <= *after)
                {
                    continue;
                }
                records.push(record);
            }
        }
        records.sort_by_key(position_key);
        Ok(reads::paged(
            records,
            read.limit,
            reads::position_cursor,
            state.mark(),
        ))
    }

    fn breaks(&self, read: &BreaksRead) -> Result<Page<Break>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let after = if read.cursor.is_empty() {
            None
        } else {
            let held = reads::parts(&read.cursor, 2)?;
            Some((held[0].clone(), held[1].clone()))
        };
        let mut records: Vec<Break> = state
            .books
            .iter()
            .filter(|(account, _)| read.scope.answers(&read.account_id, account))
            .flat_map(|(_, book)| book.breaks.values().cloned())
            .filter(|record| {
                (read.states.is_empty()
                    || read
                        .states
                        .iter()
                        .any(|state| *state as i32 == record.state))
                    && read
                        .since
                        .as_ref()
                        .is_none_or(|since| above(record.last_change.as_ref(), since))
                    && after.as_ref().is_none_or(|after| {
                        (record.account_id.clone(), record.break_id.clone()) > *after
                    })
            })
            .collect();
        records.sort_by(|a, b| (&a.account_id, &a.break_id).cmp(&(&b.account_id, &b.break_id)));
        Ok(reads::paged(
            records,
            read.limit,
            reads::break_cursor,
            state.mark(),
        ))
    }

    fn figures(&self, read: &FiguresRead) -> Result<Page<AccountFigures>> {
        read.scope.admit(&read.account_id)?;
        if read.at.is_some() {
            return reads::figures_as_of(self, read);
        }
        let state = self.state();
        let after = if read.cursor.is_empty() {
            None
        } else {
            let held = reads::parts(&read.cursor, 3)?;
            Some((held[0].clone(), held[1].clone(), held[2].clone()))
        };
        let mut records: Vec<AccountFigures> = state
            .books
            .iter()
            .filter(|(account, _)| read.scope.answers(&read.account_id, account))
            .flat_map(|(_, book)| book.figures.values().cloned())
            .filter(|record| {
                reads::figures_match(record, read)
                    && read
                        .since
                        .as_ref()
                        .is_none_or(|since| above(record.last_change.as_ref(), since))
                    && after
                        .as_ref()
                        .is_none_or(|after| reads::figures_key(record) > *after)
            })
            .collect();
        records.sort_by_key(reads::figures_key);
        Ok(reads::paged(
            records,
            read.limit,
            reads::figures_cursor,
            state.mark(),
        ))
    }

    fn attributes(&self, read: &AttributesRead) -> Result<Page<AccountAttributes>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let after = if read.cursor.is_empty() {
            None
        } else {
            Some(reads::parts(&read.cursor, 1)?.remove(0))
        };
        let records: Vec<AccountAttributes> = state
            .books
            .iter()
            .filter(|(account, _)| read.scope.answers(&read.account_id, account))
            .filter(|(account, _)| after.as_ref().is_none_or(|after| *account > after))
            .filter_map(|(_, book)| book.attributes.clone())
            .filter(|record| {
                read.since
                    .as_ref()
                    .is_none_or(|since| above(record.last_change.as_ref(), since))
            })
            .collect();
        Ok(reads::paged(
            records,
            read.limit,
            reads::attributes_cursor,
            state.mark(),
        ))
    }

    fn rebuild(&self) -> Result<usize> {
        let mut state = self.state();
        let mut books = BTreeMap::new();
        let mut replayed = 0;
        for (account, entries) in &state.journals {
            let partition = entries
                .first()
                .map(|entry| entry.partition.clone())
                .unwrap_or_else(|| self.starts_in(account));
            books.insert(account.clone(), Book::replay(account, &partition, entries)?);
            replayed += entries.len();
        }
        state.books = books;
        Ok(replayed)
    }

    fn cash_instruments(&self) -> Result<Vec<meridian_domain::money::Resolution>> {
        Ok(self.state().cash.values().cloned().collect())
    }

    fn keep_cash_instrument(&self, resolution: &meridian_domain::money::Resolution) -> Result<()> {
        self.state()
            .cash
            .entry(resolution.code.clone())
            .or_insert_with(|| resolution.clone());
        Ok(())
    }

    /// As the trait has it, unless a test holds the head unreadable.
    #[cfg(test)]
    fn control_head(&self) -> Result<Option<u64>> {
        if self.unreadable.lock().expect("unpoisoned").as_deref() == Some(CONTROL_HEAD) {
            return Err(StoreError::Unavailable("the head did not answer".into()));
        }
        Ok(self
            .state()
            .heads
            .get(crate::store::CONTROL_PARTITION)
            .copied())
    }

    fn owner(&self, record: Record, id: &str) -> Result<Option<String>> {
        #[cfg(test)]
        if self.unreadable.lock().expect("unpoisoned").as_deref() == Some(id) {
            return Err(StoreError::Unavailable(format!(
                "where {id} is did not answer"
            )));
        }
        let state = self.state();
        Ok(state
            .books
            .iter()
            .find(|(_, book)| match record {
                Record::Order => book.ledger.orders.contains_key(id),
                Record::Placement => book.ledger.placements.contains_key(id),
                Record::ChangeRequest => book.ledger.changes.contains_key(id),
                Record::Locate => book.ledger.locates.contains_key(id),
                Record::Execution => book.ledger.executions.contains_key(id),
                Record::Booking => book.ledger.bookings.contains_key(id),
                Record::Alert => book.ledger.alerts.contains_key(id),
            })
            .map(|(account, _)| account.clone()))
    }

    fn orders(&self, read: &OrdersRead) -> Result<OrdersPage> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let mut items = Vec::new();
        for (key, book) in &state.books {
            if order_reads::book_answers(&read.scope, &read.account_id, key) {
                items.extend(order_reads::items_of(
                    key,
                    book,
                    &read.since,
                    read.execution_state,
                )?);
            }
        }
        order_reads::orders_page(items, read, state.mark())
    }

    fn order_history(&self, read: &HistoryRead) -> Result<Page<meridian_domain::v1::EntryMeta>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let Some((key, book)) = state.books.iter().find(|(key, book)| {
            book.ledger.orders.contains_key(&read.order_id)
                && order_reads::book_answers(&read.scope, &read.account_id, key)
        }) else {
            return order_reads::history_page(Vec::new(), read);
        };
        let ids = book
            .ledger
            .order_entries
            .get(&read.order_id)
            .cloned()
            .unwrap_or_default();
        let entries = state
            .journals
            .get(key)
            .map(|journal| {
                journal
                    .iter()
                    .filter(|entry| ids.contains(&entry.entry_id))
                    .map(|entry| entry.meta.clone())
                    .collect()
            })
            .unwrap_or_default();
        order_reads::history_page(entries, read)
    }

    fn locates(&self, read: &LocatesRead) -> Result<Page<meridian_domain::v1::Locate>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let mut records = Vec::new();
        for (key, book) in &state.books {
            for locate in order_reads::locates_of(key, book, read)? {
                records.push((format!("{key}\u{1f}{}", locate.locate_record_id), locate));
            }
        }
        order_reads::keyed_page(records, &read.cursor, read.limit, state.mark())
    }

    fn instructions(
        &self,
        read: &InstructionsRead,
    ) -> Result<Page<meridian_domain::v1::TradingInstruction>> {
        let state = self.state();
        let mut records = Vec::new();
        for book in state.books.values() {
            records.extend(order_reads::instructions_of(book, read));
        }
        order_reads::keyed_page(records, &read.cursor, read.limit, state.mark())
    }

    fn expiring(&self, now_ns: i64) -> Result<crate::store::Expiring> {
        let state = self.state();
        let mut out = crate::store::Expiring::default();
        for (key, book) in &state.books {
            out.orders
                .extend(order_reads::expiring_of(key, book, now_ns)?);
        }
        Ok(out)
    }

    fn bookings(
        &self,
        read: &crate::store::BookingsRead,
    ) -> Result<Page<meridian_domain::v1::Booking>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let mut records = Vec::new();
        for (key, book) in &state.books {
            for booking in order_reads::bookings_of(key, book, read)? {
                records.push((format!("{key}\u{1f}{}", booking.booking_id), booking));
            }
        }
        order_reads::keyed_page(records, &read.cursor, read.limit, state.mark())
    }

    fn alerts(&self, read: &crate::store::AlertsRead) -> Result<Page<meridian_domain::v1::Alert>> {
        read.scope.admit(&read.account_id)?;
        let state = self.state();
        let mut records = Vec::new();
        for (key, book) in &state.books {
            for alert in order_reads::alerts_of(key, book, read) {
                records.push((format!("{key}\u{1f}{}", alert.alert_id), alert));
            }
        }
        order_reads::keyed_page(records, &read.cursor, read.limit, state.mark())
    }

    fn blocks_naming(&self, member_order_id: &str) -> Result<Vec<(String, String)>> {
        let state = self.state();
        let mut out = Vec::new();
        for (key, book) in &state.books {
            for (id, held) in &book.ledger.orders {
                if crate::booking::joined_members(&held.order)
                    .iter()
                    .any(|member| member == member_order_id)
                    && book.ledger.order_live(id)?
                {
                    out.push((key.clone(), id.clone()));
                }
            }
        }
        Ok(out)
    }

    fn live_order_instruments(&self) -> Result<Vec<String>> {
        let state = self.state();
        let mut out = Vec::new();
        for (key, book) in &state.books {
            if !is_account(key) {
                continue;
            }
            for (id, held) in &book.ledger.orders {
                if book.ledger.order_live(id)? {
                    out.push(held.order.instrument_id.clone());
                }
            }
        }
        Ok(out)
    }

    fn currency_codes(&self) -> Result<Vec<String>> {
        use meridian_domain::money::{codes, is_iso4217};
        let state = self.state();
        let mut found = std::collections::BTreeSet::new();
        for book in state.books.values() {
            for figures in book.figures.values() {
                found.extend(codes(figures));
            }
            for held in book.breaks.values() {
                found.extend(codes(held));
            }
            if let Some(attributes) = &book.attributes {
                if is_iso4217(&attributes.base_currency_code) {
                    found.insert(attributes.base_currency_code.clone());
                }
            }
        }
        Ok(found.into_iter().collect())
    }
}

/// The instrument an open break names, where it names one.
pub(crate) fn open_break_instrument(record: &Break) -> Option<&str> {
    if record.state != meridian_domain::v1::BreakState::Open as i32 {
        return None;
    }
    match record.subject.as_ref()? {
        meridian_domain::v1::r#break::Subject::Position(key) => Some(key.instrument_id.as_str()),
        meridian_domain::v1::r#break::Subject::Figure(key) => {
            (!key.instrument_id.is_empty()).then_some(key.instrument_id.as_str())
        }
    }
}

fn names(record: &Break, instrument_id: &str) -> bool {
    open_break_instrument(record) == Some(instrument_id)
}

/// Where `book`'s account is moving, where its last entry is a move's close
/// not yet opened (step 3d; the resilience spec's section 6.8).
fn moving_to(book: &Book) -> Option<String> {
    book.moved_to.clone()
}
