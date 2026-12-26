//! What the book's writer does after each commit (step 3a): the entry on its
//! partition's change log's tail, published after commit and at most once,
//! and each account's book at its head held in memory -- the book's hot
//! layer (spec/one-data-access-model section 3).
//!
//! A store wrapped, so no command path can commit without it: every path
//! reaches the journal through [`Store::act`].
//!
//! **Books at their head.** `book(account)` -- what the order path, the
//! booking path and the reads ask before deciding -- is answered from memory
//! once the account's book is held: the book the commit made, which is the
//! journal replayed to that entry, the same the record builds from its
//! snapshot and tail. A book loaded from the record is held only if no
//! later commit of the account was held meanwhile (each book carries the
//! sequence of its last entry). Bounded by `bor.hotLayer.booksMiB`, the
//! least recently read evicted first; a rebuild empties it. Any other read
//! -- as of a time, a page of positions -- is the record's.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use meridian_bus::Bus;
use prost::Message as _;

use meridian_domain::v1::{AccountAttributes, AccountFigures, BookPosition, Break};

use crate::book::{Bodies, Book};
use crate::journal::Entry;
use crate::store::{
    Acted, AlertsRead, AttributesRead, BookingsRead, BreaksRead, Decide, FiguresRead, HistoryRead,
    InstructionsRead, LocatesRead, Mark, OrdersPage, OrdersRead, Page, PositionsRead, Record,
    Result, Store,
};

/// The book's change log's domain in its component topics.
pub const DOMAIN: &str = "book";

/// The topic a command is handed to its partition's writer group on (step
/// 3d; the resilience spec's section 6.7): the public command, unchanged.
pub const INTERNAL_COMMAND: &str = "platform.book.internal.command";

/// Whether `topic` is one of the book's commands, which a member hands to
/// the writer group owning its account's partition.
pub fn is_command(topic: &str) -> bool {
    topic
        .strip_prefix("platform.book.")
        .is_some_and(|rest| rest.starts_with("command."))
}

/// `store`'s position, as a read's `read_after` waits on it: the heads of
/// the partitions the read names, each where the store keeps it (M2 6.2).
pub fn position(store: Arc<dyn Store>) -> Arc<dyn meridian_bus::read_after::Position> {
    let every = Arc::clone(&store);
    Arc::new(meridian_bus::read_after::HeadsOf {
        of: move |partitions: &[String]| {
            store
                .heads_of(partitions)
                .map_err(|failed| failed.to_string())
        },
        all: move || every.heads().map_err(|failed| failed.to_string()),
    })
}

/// The default bound: 128 MiB of books, within the book's 512 MiB.
pub const DEFAULT_BOOKS_BYTES: usize = 128 * 1024 * 1024;

/// The bound from the chart's value, MiB; the default where unset.
pub fn books_bytes_from_mib(said: Option<&str>) -> std::result::Result<usize, String> {
    match said {
        None | Some("") => Ok(DEFAULT_BOOKS_BYTES),
        Some(text) => text
            .parse::<usize>()
            .ok()
            .filter(|mib| *mib > 0 && *mib <= 4096)
            .map(|mib| mib * 1024 * 1024)
            .ok_or_else(|| {
                format!("bor.hotLayer.booksMiB is {text:?}; a whole number of MiB from 1 to 4096")
            }),
    }
}

/// The sequence of a book's last entry: how far into its journal it is.
fn reached(book: &Book) -> u64 {
    book.entries.last().map_or(0, |entry| entry.first.sequence)
}

/// What a book costs held, roughly.
fn cost(book: &Book) -> usize {
    1_024
        + book.positions.len() * 640
        + book.entries.len() * 160
        + book.breaks.len() * 512
        + book.figures.len() * 512
        + book.lifecycle_events.len() * 512
        + (book.ledger.orders.len()
            + book.ledger.placements.len()
            + book.ledger.executions.len()
            + book.ledger.instructions.len())
            * 768
}

#[derive(Default)]
pub(crate) struct Books {
    held: BTreeMap<String, (Book, usize, u64)>,
    /// The store databases each book held was read from or committed in,
    /// where a store over several noted them: what its answer from memory
    /// is gated on ([`meridian_changes::held::Seat`]; verify-b2-part1-fixes
    /// V1).
    from: BTreeMap<String, std::collections::BTreeSet<usize>>,
    by_use: BTreeMap<u64, String>,
    bytes: usize,
    tick: u64,
}

impl Books {
    pub(crate) fn put(&mut self, book: Book, bound: usize) {
        self.put_from(book, std::collections::BTreeSet::new(), bound);
    }

    /// [`Books::put`], the book read from or committed in the store
    /// databases `from`.
    pub(crate) fn put_from(
        &mut self,
        mut book: Book,
        from: std::collections::BTreeSet<usize>,
        bound: usize,
    ) {
        // A book held answers as the record's does: no entry's body in it.
        book.bodies = Bodies::default();
        let account = book.account_id.clone();
        if let Some((held, _, _)) = self.held.get(&account) {
            if reached(held) > reached(&book) {
                return;
            }
        }
        self.forget(&account);
        if !from.is_empty() {
            self.from.insert(account.clone(), from);
        }
        let size = cost(&book);
        self.tick += 1;
        self.bytes += size;
        self.by_use.insert(self.tick, account.clone());
        self.held.insert(account, (book, size, self.tick));
        while self.bytes > bound {
            let Some((_, oldest)) = self.by_use.pop_first() else {
                break;
            };
            if let Some((_, size, _)) = self.held.remove(&oldest) {
                self.bytes -= size;
            }
            self.from.remove(&oldest);
        }
    }

    /// A book a commit decided, under its head's lock (M2 3.3, the
    /// held-state check, both directions; T8): it is held in place of the
    /// copy held before, behind it or not. A copy held further on is kept
    /// only where it holds this commit's entry -- a later commit of the
    /// same history, put first. One that does not is a history the
    /// database no longer holds (a store database that lost a tail), or one
    /// it cannot tell from it: nothing is held, and the next read is the
    /// record's, never folded forward over it.
    /// It came from the store databases `from`, as [`Books::put_from`] keeps
    /// them.
    pub(crate) fn put_decided(
        &mut self,
        book: Book,
        from: std::collections::BTreeSet<usize>,
        bound: usize,
    ) {
        let ahead = self.held.get(&book.account_id).is_some_and(|(held, _, _)| {
            reached(held) > reached(&book)
                && !book.entries.last().is_some_and(|last| {
                    held.entries
                        .iter()
                        .any(|entry| entry.entry_id == last.entry_id)
                })
        });
        if ahead {
            self.forget(&book.account_id);
            return;
        }
        self.put_from(book, from, bound);
    }

    pub(crate) fn get(&mut self, account: &str) -> Option<Book> {
        let (book, _, used) = self.held.get(account)?;
        let (book, used) = (book.clone(), *used);
        self.by_use.remove(&used);
        self.tick += 1;
        self.by_use.insert(self.tick, account.to_string());
        if let Some(held) = self.held.get_mut(account) {
            held.2 = self.tick;
        }
        Some(book)
    }

    /// The store databases the book held of `account` came from.
    pub(crate) fn from(&self, account: &str) -> std::collections::BTreeSet<usize> {
        self.from.get(account).cloned().unwrap_or_default()
    }

    /// How many books it holds, and their bytes.
    pub(crate) fn held(&self) -> (usize, usize) {
        (self.held.len(), self.bytes)
    }

    pub(crate) fn forget(&mut self, account: &str) {
        self.from.remove(account);
        if let Some((_, size, used)) = self.held.remove(account) {
            self.bytes -= size;
            self.by_use.remove(&used);
        }
    }
}

/// A store whose every commit is told on its partition's tail, and whose
/// accounts' books at their head are held in memory.
pub struct Writer {
    inner: Arc<dyn Store>,
    bus: Arc<Bus>,
    books: Mutex<Books>,
    bound: usize,
    /// Whether the store tells each batch's commits itself (step 3d, group
    /// commit): then they are published as the batch's one page, in order,
    /// and not again as each act returns.
    batched: bool,
    stamped: StampedHeld,
    /// The member's view of the writer groups its books are held under
    /// ([`Store::owner_changes`]): every book is dropped when it changes.
    owners: std::sync::atomic::AtomicU64,
    /// M2 section 5 rule 5's bound on its held books ([`Writer::held_to`]);
    /// unset, unbounded.
    held_bound: std::sync::OnceLock<Arc<meridian_changes::held::Seat>>,
}

/// Whether a book writer holds back commands stamped with a plugin shard's
/// epoch: while its start-up raise of its shard fences runs in the
/// background, those alone are refused UNAVAILABLE, "ask again", and every
/// other command is served at once (review c5a3 M2, ruled 2026-11-16).
/// Served unless held.
#[derive(Debug, Clone, Default)]
pub struct StampedHeld(Arc<std::sync::atomic::AtomicBool>);

impl StampedHeld {
    pub fn hold(&self) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn serve(&self) {
        self.0.store(false, std::sync::atomic::Ordering::SeqCst);
    }

    fn held(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// An account's placement key: its owner label when one is set, else its
/// ID (step 3d; section 6.3).
pub fn placement_key_of(account_id: &str, owner: &str) -> String {
    let owner = owner.trim();
    if owner.is_empty() {
        account_id.to_string()
    } else {
        owner.to_string()
    }
}

impl Writer {
    /// The key `account_id` is placed by (step 3d; section 6.3, the source
    /// ruled 2026-11-13): its owner label as the conductor holds it, else
    /// its ID where none is set. Refused UNAVAILABLE, with a retry-after,
    /// where the conductor does not answer or holds no such account yet:
    /// never placed by its ID instead.
    fn placement_key(&self, account_id: &str) -> Result<String> {
        let not_placed = |why: String| {
            crate::store::StoreError::NotPlaced(format!(
                "account {account_id} cannot be placed now: {why}; ask again"
            ))
        };
        let handle = tokio::runtime::Handle::try_current()
            .map_err(|_| not_placed("no runtime to ask the conductor on".into()))?;
        let asked = handle.block_on(self.bus.call(
            crate::store::READ_ACCOUNTS,
            "meridian.v1.ListAccountsRequest",
            meridian_domain::v1::ListAccountsRequest {}.encode_to_vec(),
            None,
            Some(std::time::Duration::from_secs(5)),
        ));
        let (_, body) = asked
            .map_err(|failed| not_placed(format!("the conductor did not answer ({failed})")))?;
        let accounts =
            meridian_domain::v1::Accounts::decode(body.as_slice()).map_err(|failed| {
                not_placed(format!("the conductor's answer did not read ({failed})"))
            })?;
        // Not in the answer yet: refused, never placed by its ID instead,
        // since its placement is fixed at its creation.
        let account = accounts
            .accounts
            .iter()
            .find(|account| account.account_id == account_id)
            .ok_or_else(|| not_placed("the conductor holds no such account yet".into()))?;
        Ok(placement_key_of(account_id, &account.owner))
    }

    pub fn new(inner: Arc<dyn Store>, bus: Arc<Bus>) -> Self {
        Self::bounded(inner, bus, DEFAULT_BOOKS_BYTES)
    }

    /// The same, its books bounded by `bound` bytes.
    pub fn bounded(inner: Arc<dyn Store>, bus: Arc<Bus>, bound: usize) -> Self {
        let telling = Arc::clone(&bus);
        let batched = inner.on_commit(Box::new(move |epoch, decided| {
            let Some(first) = decided.first() else {
                return;
            };
            let changes: Vec<meridian_changes::Change> = decided
                .iter()
                .map(|decided| decided.entry.to_change(epoch, meridian_changes::origin()))
                .collect();
            let after = first.entry.first_sequence.saturating_sub(1);
            meridian_changes::publish(&telling, DOMAIN, after, &changes);
        }));
        let owners = inner.owner_changes().into();
        Self {
            inner,
            bus,
            books: Mutex::new(Books::default()),
            bound,
            batched,
            stamped: StampedHeld::default(),
            owners,
            held_bound: std::sync::OnceLock::new(),
        }
    }

    /// Hold its books to M2 section 5 rule 5's bound, its seat's per store
    /// database: a book held at its head answers from memory only while
    /// those databases confirmed its token within one lease duration
    /// ([`meridian_changes::held::Seat`]). Over one database each act
    /// committed through it confirms; over several, the spread confirms
    /// the database that admitted each (review-b2-part1 F5), given the
    /// same seat. Set once; a second is ignored.
    pub fn held_to(&self, seat: Arc<meridian_changes::held::Seat>) {
        let _ = self.held_bound.set(seat);
    }

    /// Its hold on commands stamped with a plugin shard's epoch.
    pub fn stamped_held(&self) -> StampedHeld {
        self.stamped.clone()
    }

    fn books(&self) -> std::sync::MutexGuard<'_, Books> {
        self.books.lock().expect("the book's hot layer is poisoned")
    }

    /// How many books it holds, and their bytes.
    pub fn held(&self) -> (usize, usize) {
        let books = self.books();
        (books.held.len(), books.bytes)
    }
}

impl Store for Writer {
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
        if shard.is_some() && self.stamped.held() {
            return Err(crate::store::StoreError::Unavailable(
                "this book's plugin shard fences are still being raised as it starts: ask again"
                    .into(),
            ));
        }
        // Placed first where it never was (step 3d; section 6.3): by its
        // owner label, read from the conductor once, at its creation.
        if self.inner.placement_needed(account_id)? {
            let key = self.placement_key(account_id)?;
            self.inner.place_first(account_id, &key)?;
        }
        // Over one database, what this act confirms if committed; over
        // several, the spread's to confirm where it was admitted.
        let sending = self
            .held_bound
            .get()
            .filter(|seat| !seat.several())
            .and_then(|seat| seat.sending(seat.own()));
        let (acted, from) = meridian_changes::held::noting(|| {
            self.inner.act_stamped(
                account_id,
                message_id,
                idempotency_key,
                request,
                caller,
                shard,
                decide,
            )
        });
        let acted = acted?;
        if let Acted::Committed(decided) = &acted {
            if let (Some(seat), Some(sending)) = (self.held_bound.get(), sending) {
                seat.confirmed(seat.own(), sending);
            }
            // An account moving away is not held here: its next acts are
            // another partition's, perhaps another group's (step 3d).
            if crate::journal::closes(&decided.entry).is_some() {
                self.books().forget(account_id);
            } else {
                self.books()
                    .put_decided(decided.book.clone(), from, self.bound);
            }
            // Told by the store's own commit, with the epoch it committed
            // under ([`Store::on_commit`]): never here, where only the
            // writer's epoch could be read again after the commit.
            if !self.batched {
                tracing::error!(
                    account_id,
                    "an entry was committed by a store that tells no commits: its change is not \
                     told, and is read from the store"
                );
            }
        }
        Ok(acted)
    }

    fn writes(&self, account_id: &str) -> bool {
        self.inner.writes(account_id)
    }

    fn raise_shard(&self, instance: &str, shard: u32, epoch: u64) -> Result<u64> {
        self.inner.raise_shard(instance, shard, epoch)
    }

    fn writer_group_of(&self, account_id: &str) -> Option<u32> {
        self.inner.writer_group_of(account_id)
    }

    fn answers_as_routed(&self, partition: &str) -> Result<()> {
        self.inner.answers_as_routed(partition)
    }

    fn owner_named(&self, partition: &str, group: u32) -> meridian_pb::v1::OwnershipFacts {
        self.inner.owner_named(partition, group)
    }

    fn settle_move(&self, account_id: &str) -> Result<()> {
        self.inner.settle_move(account_id)
    }

    fn switch_account(&self, account_id: &str, from: &str, to: &str) -> Result<()> {
        self.inner.switch_account(account_id, from, to)
    }

    fn group_of_partition(&self, partition: &str) -> u32 {
        self.inner.group_of_partition(partition)
    }

    fn warm_account(
        &self,
        account_id: &str,
        target_partition: &str,
    ) -> Result<Option<crate::store::Warmed>> {
        self.inner.warm_account(account_id, target_partition)
    }

    fn rollout_holds(&self, account_id: &str, target_partition: &str) -> Result<Option<String>> {
        self.inner.rollout_holds(account_id, target_partition)
    }

    fn control_records_owed(&self) -> Result<Vec<crate::control::Owed>> {
        self.inner.control_records_owed()
    }

    fn owe_control(&self, record: &crate::control::Owed, kept_at_ns: i64) -> Result<()> {
        self.inner.owe_control(record, kept_at_ns)
    }

    fn keep_finding(
        &self,
        finding: &meridian_changes::integrity::Finding,
        found_at_ns: i64,
    ) -> Result<()> {
        self.inner.keep_finding(finding, found_at_ns)
    }

    fn placement_needed(&self, account_id: &str) -> Result<bool> {
        self.inner.placement_needed(account_id)
    }

    fn place_first(&self, account_id: &str, key: &str) -> Result<String> {
        self.inner.place_first(account_id, key)
    }

    fn partition_count(&self) -> u32 {
        self.inner.partition_count()
    }

    fn partition_of(&self, account_id: &str) -> Option<String> {
        self.inner.partition_of(account_id)
    }

    fn partition_now(&self, account_id: &str) -> Result<Option<String>> {
        self.inner.partition_now(account_id)
    }

    fn journal(&self, account_id: &str) -> Result<Vec<Entry>> {
        self.inner.journal(account_id)
    }

    fn adopt(&self) -> Result<u64> {
        self.inner.adopt()
    }

    fn epoch(&self) -> u64 {
        self.inner.epoch()
    }

    fn take_over(&self, by: &meridian_changes::TookOver) -> Result<u64> {
        self.inner.take_over(by)
    }

    fn forget_taken(&self) {
        self.inner.forget_taken();
    }

    fn head_epoch(&self) -> Result<u64> {
        self.inner.head_epoch()
    }

    fn token(&self) -> meridian_changes::token::Token {
        self.inner.token()
    }

    fn head_shows(
        &self,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        self.inner.head_shows(held)
    }

    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        let found = self.inner.follow_timeline()?;
        // The record lost what a book held may hold (contract v30, stage
        // C): none is kept past it; each is read again from the record.
        if matches!(found, meridian_changes::timeline::Timeline::Moved(_)) {
            *self.books() = Books::default();
        }
        Ok(found)
    }

    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        self.inner.read_changes(partition, after, most_bytes)
    }

    fn bodies(
        &self,
        account_id: &str,
        entry_ids: &[String],
    ) -> Result<Vec<(String, crate::journal::Body)>> {
        self.inner.bodies(account_id, entry_ids)
    }

    fn book(&self, account_id: &str) -> Result<crate::book::Book> {
        // Its view of the writer groups changed (the review of 2026-11-23,
        // finding 5): a partition moved away and back was another group's
        // to write meanwhile, so no book held before is kept, as none is
        // past a new database timeline; each is read again from the record.
        let owners = self.inner.owner_changes();
        if self
            .owners
            .swap(owners, std::sync::atomic::Ordering::SeqCst)
            != owners
        {
            *self.books() = Books::default();
        }
        // Another writer group's account (step 3d): read from the record,
        // never held, since its commits are never this member's.
        if !self.inner.writes(account_id) {
            return self.inner.book(account_id);
        }
        // The book's held copy answers, within M2 section 5 rule 5's bound,
        // checked last; past it, the record's. The books' lock is let go
        // first: past the bound the check reads the seat's head, and no
        // other read waits behind that (review-b2-part1 F2).
        let held = {
            let mut books = self.books();
            books
                .get(account_id)
                .map(|held| (held, books.from(account_id)))
        };
        if let Some((held, from)) = held {
            use meridian_changes::held::Answer;
            // Gated on the bound of each database it came from as well
            // (verify-b2-part1-fixes V1).
            match self.held_bound.get().map(|seat| seat.answers_for(&from)) {
                None | Some(Answer::Memory) => return Ok(held),
                Some(Answer::Record) => {}
                // Another holds the seat: no book held is kept
                // (review-b2-part1 F3).
                Some(Answer::Dropped) => *self.books() = Books::default(),
            }
        }
        let (book, from) = meridian_changes::held::noting(|| self.inner.book(account_id));
        let book = book?;
        // Held only if the view stood while it was read.
        if self.inner.owner_changes() == owners {
            self.books().put_from(book.clone(), from, self.bound);
        }
        Ok(book)
    }

    fn book_health(
        &self,
        only: Option<&str>,
        after: &str,
        limit: usize,
    ) -> Result<Vec<meridian_domain::v1::AccountBookHealth>> {
        self.inner.book_health(only, after, limit)
    }

    fn book_as_of(
        &self,
        account_id: &str,
        at: &Mark,
        until: Option<&str>,
    ) -> Result<crate::book::Book> {
        self.inner.book_as_of(account_id, at, until)
    }

    fn accounts(&self) -> Result<Vec<String>> {
        self.inner.accounts()
    }

    fn accounts_in_reach(&self) -> Result<crate::store::InReach> {
        self.inner.accounts_in_reach()
    }

    fn heads(&self) -> Result<Mark> {
        self.inner.heads()
    }

    fn heads_of(&self, partitions: &[String]) -> Result<Mark> {
        self.inner.heads_of(partitions)
    }

    fn control_head(&self) -> Result<Option<u64>> {
        self.inner.control_head()
    }

    fn accounts_holding(&self, instrument_id: &str) -> Result<Vec<String>> {
        self.inner.accounts_holding(instrument_id)
    }

    fn instruments_held(&self) -> Result<Vec<String>> {
        self.inner.instruments_held()
    }

    fn positions(&self, read: &PositionsRead) -> Result<Page<BookPosition>> {
        self.inner.positions(read)
    }

    fn breaks(&self, read: &BreaksRead) -> Result<Page<Break>> {
        self.inner.breaks(read)
    }

    fn figures(&self, read: &FiguresRead) -> Result<Page<AccountFigures>> {
        self.inner.figures(read)
    }

    fn attributes(&self, read: &AttributesRead) -> Result<Page<AccountAttributes>> {
        self.inner.attributes(read)
    }

    fn rebuild(&self) -> Result<usize> {
        let rebuilt = self.inner.rebuild();
        *self.books() = Books::default();
        rebuilt
    }

    fn cash_instruments(&self) -> Result<Vec<meridian_domain::money::Resolution>> {
        self.inner.cash_instruments()
    }

    fn keep_cash_instrument(&self, resolution: &meridian_domain::money::Resolution) -> Result<()> {
        self.inner.keep_cash_instrument(resolution)
    }

    fn currency_codes(&self) -> Result<Vec<String>> {
        self.inner.currency_codes()
    }

    fn owner(&self, record: Record, id: &str) -> Result<Option<String>> {
        self.inner.owner(record, id)
    }

    fn orders(&self, read: &OrdersRead) -> Result<OrdersPage> {
        self.inner.orders(read)
    }

    fn order_history(&self, read: &HistoryRead) -> Result<Page<meridian_domain::v1::EntryMeta>> {
        self.inner.order_history(read)
    }

    fn locates(&self, read: &LocatesRead) -> Result<Page<meridian_domain::v1::Locate>> {
        self.inner.locates(read)
    }

    fn instructions(
        &self,
        read: &InstructionsRead,
    ) -> Result<Page<meridian_domain::v1::TradingInstruction>> {
        self.inner.instructions(read)
    }

    fn expiring(&self, now_ns: i64) -> Result<crate::store::Expiring> {
        self.inner.expiring(now_ns)
    }

    fn bookings(&self, read: &BookingsRead) -> Result<Page<meridian_domain::v1::Booking>> {
        self.inner.bookings(read)
    }

    fn alerts(&self, read: &AlertsRead) -> Result<Page<meridian_domain::v1::Alert>> {
        self.inner.alerts(read)
    }

    fn blocks_naming(&self, member_order_id: &str) -> Result<Vec<(String, String)>> {
        self.inner.blocks_naming(member_order_id)
    }

    fn live_order_instruments(&self) -> Result<Vec<String>> {
        self.inner.live_order_instruments()
    }
}

/// The book's change log, read from its store.
pub struct Log(pub Arc<dyn Store>);

impl meridian_changes::ChangeLog for Log {
    fn read_changes(
        &self,
        partition: &str,
        after: u64,
        most_bytes: usize,
    ) -> std::result::Result<meridian_changes::ReadChangesReply, meridian_changes::ReadError> {
        self.0.read_changes(partition, after, most_bytes)
    }
}
