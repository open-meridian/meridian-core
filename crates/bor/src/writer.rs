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

use meridian_bus::read_after::{answering_after, Head};
use meridian_bus::Bus;
use meridian_changes::held::items::{Items, Says, Under};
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

/// Whether `topic` is one of the book's commands, which the writer group
/// owning its account's partition writes.
pub fn is_command(topic: &str) -> bool {
    topic
        .strip_prefix("platform.book.")
        .is_some_and(|rest| rest.starts_with("command."))
}

/// `store`'s position, as a read's `read_after` waits on it: the heads of
/// the partitions the read names, each where the store keeps it (M2 6.2),
/// under the tokens the store says.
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

/// How far into its account's partition a book is.
fn reached_in_its_partition(book: &Book) -> u64 {
    let mut firsts = book.entries.iter().rev().map(|entry| &entry.first);
    firsts
        .find(|first| first.partition == book.partition)
        .map_or(0, |first| first.sequence)
}

/// Whether `held` has the last entry of `book`, of the same account.
fn holds_last_of(held: &Book, book: &Book) -> bool {
    book.entries
        .last()
        .is_some_and(|last| (held.entries.iter()).any(|entry| entry.entry_id == last.entry_id))
}

/// Whether `held` is further on than `book`, of the same account: by their
/// sequences in one partition, and by the entries held where the account
/// moved between them. Sequences of two partitions say nothing of it.
fn further_on(held: &Book, book: &Book) -> bool {
    if held.partition == book.partition {
        return reached_in_its_partition(held) > reached_in_its_partition(book);
    }
    holds_last_of(held, book)
}

/// Where the read this thread answers asks `partition` to have reached;
/// none where it names other partitions and not that one.
fn asked_of(partition: &str) -> Option<Head> {
    let asked = answering_after().map_or_else(Vec::new, |asked| asked.partitions);
    let of = asked.iter().filter(|at| at.partition == partition);
    let latest = of.map(Head::from).reduce(Head::later);
    latest.or(asked.is_empty().then_some(Head::default()))
}

/// A book held: its cost, when it was last used, the head its partition had
/// reached as it was read, or a lower one, where a read said, and the store
/// databases it was read from or committed in, each with the token its
/// partition was held at there: what its answer from memory is gated on
/// ([`Items`]; verify-b2-part1-fixes V1).
struct HeldBook {
    book: Book,
    size: usize,
    used: u64,
    read_at: Head,
    under: Under,
}

impl HeldBook {
    /// Where its partition had come to by the book: the head it was read
    /// at, and the changes taken since under that token. One a commit here
    /// decided says no token, and is compared by its sequence alone.
    fn reached(&self) -> Head {
        let own = reached_in_its_partition(&self.book);
        Head {
            sequence: self.read_at.sequence.max(own),
            ..self.read_at
        }
    }
}

/// The reads of one account's book from the store that are under way: how
/// many, and how often what is held of the account was dropped or decided
/// since the first of them began.
#[derive(Default)]
struct UnderWay {
    readers: usize,
    raised: u64,
}

#[derive(Default)]
pub(crate) struct Books {
    /// Kept only while a read of the account is under way, so its size is
    /// bounded by the reads. None that began before a count is dropped is
    /// left to compare it.
    under_way: BTreeMap<String, UnderWay>,
    held: BTreeMap<String, HeldBook>,
    by_use: BTreeMap<u64, String>,
    bytes: usize,
    tick: u64,
    /// The raises on new database timelines these books are held past
    /// ([`Books::follow_timelines`]).
    timelines: u64,
}

impl Books {
    pub(crate) fn put(&mut self, book: Book, bound: usize) {
        self.put_under(book, Under::default(), bound);
    }

    /// [`Books::put`], the book held `under` its partition's tokens.
    pub(crate) fn put_under(&mut self, book: Book, under: Under, bound: usize) {
        self.put_read_at(book, Head::default(), under, bound);
    }

    /// The same, of a book read once its partition had reached `read_at`.
    fn put_read_at(&mut self, mut book: Book, read_at: Head, under: Under, bound: usize) {
        // A book held answers as the record's does: no entry's body in it.
        book.bodies = Bodies::default();
        let account = book.account_id.clone();
        if self.held.get(&account).is_some_and(|held| {
            // Its later entries lost, where this one was read at a later token.
            let lost = held.book.partition == book.partition && !held.reached().reached(&read_at);
            further_on(&held.book, &book) && !lost
        }) {
            return;
        }
        self.drop_held(&account);
        let size = cost(&book);
        self.tick += 1;
        self.bytes += size;
        self.by_use.insert(self.tick, account.clone());
        let used = self.tick;
        let held = HeldBook {
            book,
            size,
            used,
            read_at,
            under,
        };
        self.held.insert(account, held);
        while self.bytes > bound {
            let Some((_, oldest)) = self.by_use.pop_first() else {
                break;
            };
            if let Some(held) = self.held.remove(&oldest) {
                self.bytes -= held.size;
            }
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
    /// It is held `under` its partition's tokens, as [`Books::put_under`]
    /// keeps them.
    pub(crate) fn put_decided(&mut self, book: Book, under: Under, bound: usize) {
        let ahead = self
            .held
            .get(&book.account_id)
            .is_some_and(|held| further_on(&held.book, &book) && !holds_last_of(&held.book, &book));
        self.raise(&book.account_id);
        if ahead {
            self.drop_held(&book.account_id);
            return;
        }
        self.put_under(book, under, bound);
    }

    pub(crate) fn get(&mut self, account: &str) -> Option<Book> {
        let held = self.held.get(account)?;
        let (book, used) = (held.book.clone(), held.used);
        self.by_use.remove(&used);
        self.tick += 1;
        self.by_use.insert(self.tick, account.to_string());
        if let Some(held) = self.held.get_mut(account) {
            held.used = self.tick;
        }
        Some(book)
    }

    /// The partition of the book held of `account`.
    fn partition(&self, account: &str) -> Option<String> {
        let held = self.held.get(account);
        held.map(|held| held.book.partition.clone())
    }

    /// The tokens of its partition the book held of `account` is held under.
    fn under(&self, account: &str) -> Under {
        let held = self.held.get(account);
        held.map_or_else(Under::default, |held| held.under.clone())
    }

    /// How many books it holds, and their bytes.
    pub(crate) fn held(&self) -> (usize, usize) {
        (self.held.len(), self.bytes)
    }

    /// Drops what is held of `account`, and keeps any book of it whose read
    /// is under way from being held.
    pub(crate) fn forget(&mut self, account: &str) {
        self.raise(account);
        self.drop_held(account);
    }

    /// The same, of every account.
    fn forget_all(&mut self) {
        for under_way in self.under_way.values_mut() {
            under_way.raised += 1;
        }
        self.held.clear();
        self.by_use.clear();
        self.bytes = 0;
    }

    /// Drops the books held of `partition`: its head showed that another
    /// writes it. A book of it whose read is under way is held as read, and
    /// answers under the same check.
    fn drop_partition(&mut self, partition: &str) {
        let held = self.held.iter();
        let accounts: Vec<String> = held
            .filter(|(_, held)| held.book.partition == partition)
            .map(|(account, _)| account.clone())
            .collect();
        for account in &accounts {
            self.drop_held(account);
        }
    }

    /// Drops every book where a store here raised its epoch on a new
    /// database timeline since, whichever call met it (contract v30, stage
    /// C): the record lost what a book held may hold. The raise is counted
    /// before the look that made it settles, and every connection taken on
    /// the new timeline waits for that: no read there comes before the count.
    fn follow_timelines(&mut self) {
        let raised = meridian_changes::timeline::raised();
        if self.timelines != raised {
            self.timelines = raised;
            self.forget_all();
        }
    }

    fn raise(&mut self, account: &str) {
        if let Some(under_way) = self.under_way.get_mut(account) {
            under_way.raised += 1;
        }
    }

    /// A read of `account` from the store begins: its count as it stands.
    fn begin_read(&mut self, account: &str) -> u64 {
        let under_way = self.under_way.entry(account.to_string()).or_default();
        under_way.readers += 1;
        under_way.raised
    }

    fn end_read(&mut self, account: &str) {
        if let Some(under_way) = self.under_way.get_mut(account) {
            under_way.readers -= 1;
            if under_way.readers == 0 {
                self.under_way.remove(account);
            }
        }
    }

    /// Whether what is held of `account` was dropped or decided since a
    /// read of it that is under way began at `began`.
    fn raised_since(&self, account: &str, began: u64) -> bool {
        (self.under_way.get(account)).is_none_or(|under_way| under_way.raised != began)
    }

    fn drop_held(&mut self, account: &str) {
        if let Some(held) = self.held.remove(account) {
            self.bytes -= held.size;
            self.by_use.remove(&held.used);
        }
    }

    /// Whether the book held of `account` is behind the `read_after` of the
    /// read this thread answers: a change is told at its commit, before the
    /// book it decided is taken here. One of a partition the `read_after`
    /// doesn't name, where it names others, is taken as behind it: the
    /// account may have moved since.
    fn behind(&self, account: &str) -> bool {
        self.held.get(account).is_some_and(|held| {
            asked_of(&held.book.partition).is_none_or(|asked| !held.reached().reached(&asked))
        })
    }
}

/// A read of an account's book from the store, under way until this is
/// dropped, however it ends.
struct ReadUnderWay<'a> {
    books: &'a Mutex<Books>,
    account: &'a str,
    began: u64,
}

impl Drop for ReadUnderWay<'_> {
    fn drop(&mut self) {
        if let Ok(mut books) = self.books.lock() {
            books.end_read(self.account);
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
    /// The same bound of each partition's own head beside it: a move takes
    /// a partition from this writer with neither its seat's head nor a
    /// commit saying so (DL 2026-12-27, 1227y.1).
    partitions: std::sync::OnceLock<Items>,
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
            partitions: std::sync::OnceLock::new(),
        }
    }

    /// Hold its books to M2 section 5 rule 5's bound, its seat's per store
    /// database: a book held at its head answers from memory only while
    /// those databases confirmed its token within one lease duration
    /// ([`meridian_changes::held::Seat`]). Over one database each act
    /// committed through it confirms; over several, the spread confirms
    /// the database that admitted each (review-b2-part1 F5), given the
    /// same seat. And each book to its own partition's head beside it
    /// ([`Items`]), confirmed here by the acts committed through it and by
    /// the reads that held a book. Set once; a second is ignored.
    pub fn held_to(&self, seat: Arc<meridian_changes::held::Seat>) {
        let (held, head) = (Arc::clone(&self.inner), Arc::clone(&self.inner));
        let _ = self.partitions.set(Items::new(
            Arc::clone(&seat),
            move |partition, database| held.partition_token(partition, database),
            move |partition, database, token| {
                head.partition_shows(partition, database, token)
                    .map_err(|failed| failed.to_string())
            },
        ));
        let _ = self.held_bound.set(seat);
    }

    /// How many reads of a partition's head its held books were confirmed
    /// or let go by, past the bound.
    pub fn partition_head_reads(&self) -> u64 {
        self.partitions.get().map_or(0, Items::head_reads)
    }

    /// Taken before a statement on `account_id` is sent: what its answer
    /// confirms and is held under. For the partition of the book held of it,
    /// or where none is, for each it may be in: which one it is, only the
    /// store's answer says, and asking first would be one more read.
    fn sending(&self, account_id: &str) -> Option<meridian_changes::held::items::Sent> {
        let partitions = self.partitions.get()?;
        let known = self.books().partition(account_id);
        let starts = crate::store::first_partition_of(account_id);
        let count = self.inner.partition_count();
        // The book's own keys are where they start, and never move.
        let every = known.is_none() && crate::store::is_account(account_id) && count > 1;
        let every: Vec<String> = (0..if every { count } else { 0 })
            .map(crate::store::partition_named)
            .collect();
        let may = every.iter().map(String::as_str);
        Some(partitions.sending(may.chain([known.as_deref().unwrap_or(starts)])))
    }

    /// Its hold on commands stamped with a plugin shard's epoch.
    pub fn stamped_held(&self) -> StampedHeld {
        self.stamped.clone()
    }

    /// The books held, none of them from before a new database timeline.
    fn books(&self) -> std::sync::MutexGuard<'_, Books> {
        let mut books = (self.books.lock()).expect("the book's hot layer is poisoned");
        books.follow_timelines();
        books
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
            let until = meridian_clock::steady_moment() + crate::moves::hold_now();
            match self.inner.place_first(account_id, &key) {
                // Placed and moved by another act since it was asked: the
                // act below finds it where it is. Not asked past the hold.
                Err(crate::store::StoreError::Held(_))
                    if meridian_clock::steady_moment() < crate::moves::held_until(until)
                        && matches!(self.inner.placement_needed(account_id), Ok(false)) => {}
                placed => drop(placed?),
            }
        }
        let timelines = self.books().timelines;
        // Over one database, what this act confirms if committed; over
        // several, the spread's to confirm where it was admitted.
        let sending = self
            .held_bound
            .get()
            .filter(|seat| !seat.several())
            .and_then(|seat| seat.sending(seat.own()));
        let sent = self.sending(account_id);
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
        // Landed and not taken here, or it may have: its answer lost, or
        // found by its key as it was tried again. The book held is dropped.
        if matches!(
            acted,
            Ok(Acted::Duplicate(_))
                | Err(crate::store::StoreError::Unavailable(_)
                    | crate::store::StoreError::RecordUnread(_))
        ) {
            self.books().forget(account_id);
        }
        let acted = acted?;
        if let Acted::Committed(decided) = &acted {
            if let (Some(seat), Some(sending)) = (self.held_bound.get(), sending) {
                seat.confirmed(seat.own(), sending);
            }
            let partition = &decided.entry.partition;
            let mut under = Under::default();
            if let (Some(partitions), Some(sent)) = (self.partitions.get(), &sent) {
                partitions.confirmed(sent, partition, &from);
                under = partitions.under(sent, partition, &from);
            }
            // An account moving away is not held here: its next acts are
            // another partition's, perhaps another group's (step 3d). Nor is
            // a book of a commit a new timeline may have lost since.
            let mut books = self.books();
            if crate::journal::closes(&decided.entry).is_some() || books.timelines != timelines {
                books.forget(account_id);
            } else {
                books.put_decided(decided.book.clone(), under, self.bound);
            }
            drop(books);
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

    fn last_change(&self, account_id: &str) -> Result<Option<i64>> {
        self.inner.last_change(account_id)
    }

    fn switch_account(
        &self,
        account_id: &str,
        from: &str,
        to: &str,
        read: Option<i64>,
    ) -> Result<bool> {
        self.inner.switch_account(account_id, from, to, read)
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

    fn partition_token(&self, partition: &str, database: usize) -> meridian_changes::token::Token {
        self.inner.partition_token(partition, database)
    }

    fn partition_shows(
        &self,
        partition: &str,
        database: usize,
        held: meridian_changes::token::Token,
    ) -> Result<meridian_changes::held::Shown> {
        self.inner.partition_shows(partition, database, held)
    }

    fn follow_timeline(&self) -> Result<meridian_changes::timeline::Timeline> {
        // The books held go by the raise's count ([`Books::follow_timelines`]).
        self.inner.follow_timeline()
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
            self.books().forget_all();
        }
        // Another writer group's account (step 3d): read from the record,
        // never held, since its commits are never this member's.
        if !self.inner.writes(account_id) {
            return self.inner.book(account_id);
        }
        // The book's held copy answers, within M2 section 5 rule 5's bound
        // on its seat and on its own partition, checked last; past either,
        // the record's. One behind the read's own `read_after` is passed
        // over (section 5): the store's, which has reached it, answers and
        // is held. The books' lock is let go first: past a bound the check
        // reads a head, and no other read waits behind that
        // (review-b2-part1 F2).
        let held = {
            let mut books = self.books();
            if books.behind(account_id) {
                None
            } else {
                let under = books.under(account_id);
                books.get(account_id).map(|held| (held, under))
            }
        };
        if let Some((held, under)) = held {
            // Gated on the bound of each database it came from as well
            // (verify-b2-part1-fixes V1).
            let partitions = self.partitions.get();
            match partitions.map(|held_to| held_to.answers(&held.partition, &under)) {
                None | Some(Says::Memory) => return Ok(held),
                Some(Says::Record) => {}
                // Moved from here: its partition's books alone.
                Some(Says::DropItem) => self.books().drop_partition(&held.partition),
                // Another holds the seat: no book held is kept
                // (review-b2-part1 F3).
                Some(Says::DropSeat) => self.books().forget_all(),
            }
        }
        // Begun before the store is asked: a book dropped or decided from
        // here on is newer than what this read may find.
        let began = self.books().begin_read(account_id);
        let under_way = ReadUnderWay {
            books: &self.books,
            account: account_id,
            began,
        };
        let sent = self.sending(account_id);
        let ((book, from), heads) = meridian_changes::held::items::looking(|| {
            meridian_changes::held::noting(|| self.inner.book(account_id))
        });
        let book = book?;
        // Its partition confirmed too, where the read looked at its head.
        let mut under = Under::default();
        if let (Some(partitions), Some(sent)) = (self.partitions.get(), &sent) {
            let head = heads.get(&book.partition).copied();
            partitions.read(sent, &book.partition, &from, head);
            under = partitions.under(sent, &book.partition, &from);
        }
        meridian_changes::moves::points::reached("book.held.read", account_id)
            .map_err(crate::store::StoreError::Unavailable)?;
        // Held only if the view stood while it was read.
        if self.inner.owner_changes() == owners {
            let read_at = asked_of(&book.partition).unwrap_or_default();
            let mut books = self.books();
            if !books.raised_since(account_id, under_way.began) {
                books.put_read_at(book.clone(), read_at, under, self.bound);
            }
        }
        Ok(book)
    }

    fn book_in_record(&self, account_id: &str) -> Result<crate::book::Book> {
        self.inner.book_in_record(account_id)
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

    fn control_sequence(&self) -> Result<u64> {
        self.inner.control_sequence()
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
        self.books().forget_all();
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A book whose last entries the record lost to a restore gives way to
    /// one read at a later token, though it is further on by its sequence;
    /// one further on under its token stays.
    #[test]
    fn a_book_further_on_under_an_earlier_token_is_not_kept() {
        let at = |epoch: u64, sequence: u64| Head {
            generation: 1,
            epoch,
            sequence,
            ..Head::default()
        };
        let book = |sequence: u64| {
            let mut book = Book::new("ACC-1", "P0");
            book.entries.push(crate::book::EntryIndex {
                entry_id: format!("ENT-{sequence}"),
                kind: String::new(),
                effective_date: String::new(),
                first: meridian_pb::v1::JournalRef {
                    partition: "P0".into(),
                    sequence,
                    previous_sequence: sequence - 1,
                },
                reversed_by: None,
                moves_positions: false,
                reverses: String::new(),
                acts: false,
                rolls: false,
            });
            book
        };
        let mut books = Books::default();
        for (put, read_at, held) in [
            (98, at(5, 100), 98),
            (97, at(5, 100), 98),
            (84, at(6, 85), 84),
        ] {
            books.put_read_at(book(put), read_at, Default::default(), usize::MAX);
            assert_eq!(books.get("ACC-1"), Some(book(held)));
        }
    }

    /// A count is kept while any read of its account is under way, raised
    /// by what drops the books held, and gone with the last read, however
    /// that ends.
    #[test]
    fn a_count_is_kept_only_while_a_read_is_under_way() {
        let books = Mutex::new(Books::default());
        let read = || {
            let began = books.lock().unwrap().begin_read("ACC-1");
            ReadUnderWay {
                books: &books,
                account: "ACC-1",
                began,
            }
        };
        let raised = |read: &ReadUnderWay<'_>| {
            let books = books.lock().unwrap();
            books.raised_since(read.account, read.began)
        };
        let first = read();
        books.lock().unwrap().forget("ACC-1");
        let second = read();
        assert_eq!((raised(&first), raised(&second)), (true, false));
        books.lock().unwrap().forget_all();
        assert!(raised(&second), "every book dropped raises it, kept");
        drop(first);
        assert_eq!(books.lock().unwrap().under_way.len(), 1);
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _read = second;
            panic!("the read failed");
        }));
        assert!(ended.is_err());
        assert!(books.lock().unwrap().under_way.is_empty());
        books.lock().unwrap().forget("ACC-1");
        assert!(books.lock().unwrap().under_way.is_empty(), "none is made");
    }
}
