//! A reader member's position, and what of its store it has not begun: a
//! reader of several databases, with the ownership record wired, starts from
//! those that answer and begins the rest as theirs does (M2 6.2). Any other
//! starts from every database's heads, and holds nothing back.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use meridian_bus::read_after::{Head, Position};
use meridian_changes::not_begun::{Answered, Begun, NoneServes, NotBegun};

use super::{Following, Gap};

/// Whether this process is told to run as a reader
/// (`MERIDIAN_MEMBER_MODE=reader`): asked before [`super::Member::from_env`]
/// by a store that makes its sessions first.
pub fn starts_as_reader() -> Result<bool, String> {
    match crate::var("MERIDIAN_MEMBER_MODE").as_deref() {
        None | Some("") => Ok(false),
        Some("reader") => Ok(true),
        Some(other) => Err(format!(
            "MERIDIAN_MEMBER_MODE is {other:?}; \"reader\" or unset"
        )),
    }
}

/// Each answering database's heads, asked now.
type Read = Arc<dyn Fn() -> Result<Answered, NoneServes> + Send + Sync>;

/// A reader member's position: each partition's head as far as it has
/// applied the change log, what its reads are held to, under the token its
/// store's heads said as it began or was reset there, never one inferred
/// from a page (`super::lineage`).
pub struct Followed {
    /// Each says whether its row was let go, no owner's read since: what a
    /// read held here goes by, and no watermark says.
    at: Mutex<HashMap<String, Stands>>,
    /// Those that stand at a row let go, no owner's row read since: that
    /// row's token says nothing of who owns the partition now, and an open
    /// may be under one no higher. With each, whether a look its page brought
    /// decided nothing, and it is left to the tick's.
    at_let_go: Mutex<BTreeMap<String, bool>>,
    /// Whether its store's heads say tokens: one has.
    says_tokens: AtomicBool,
    /// What it begins as its databases answer; none where it began whole.
    beginning: Option<Beginning>,
}

/// Where a partition stands.
struct Stands {
    /// Its sequence as applied, under the token its row last said.
    head: Head,
    /// Whether a mark says that token: only while every change applied since
    /// the row was read carries its epoch.
    marked: bool,
}

impl From<Head> for Stands {
    /// As its row was read.
    fn from(head: Head) -> Self {
        Self { head, marked: true }
    }
}

/// The epoch of each change applied to a partition, empty where none was;
/// none where it stands at a sequence it did not come to by its changes, and
/// who wrote what it holds is not known.
pub(super) type Epochs = Option<BTreeSet<u64>>;

struct Beginning {
    /// What the start and the look read: a database not at this binary's
    /// schema, or not seeded, is one that did not answer.
    to_begin: Read,
    /// What a reconcile reads: every database that answers.
    to_reconcile: Read,
    left: Arc<NotBegun>,
    /// Begun by the look, and not yet taken by the follower.
    begun: Mutex<Vec<Begun>>,
    /// Each reason said of each database left, until it is begun.
    said: Mutex<BTreeMap<u32, BTreeSet<Arc<str>>>>,
    /// What the last reconcile found and did not take, as last said.
    not_taken: Mutex<NotTaken>,
}

/// The new items a reconcile found and a start would not take now, and
/// whether a database fell silent before it was asked: then none is known to
/// be refused.
#[derive(Default, PartialEq, Eq)]
struct NotTaken {
    items: BTreeSet<String>,
    unheard: bool,
}

impl Beginning {
    /// `now` warned of where it is not what the last reconcile left.
    fn say_not_taken(&self, domain: &str, now: NotTaken) {
        let mut last = self.not_taken.lock().expect("not taken poisoned");
        let items = &now.items;
        if !items.is_empty() && *last != now {
            match now.unheard {
                true => tracing::warn!(domain, ?items, "found in a database that then did not answer whether a reader starts from it: asked again"),
                false => tracing::warn!(domain, ?items, "found in a database no reader of this release starts from: not followed from its head"),
            }
        }
        *last = now;
    }
}

impl Followed {
    /// A reader's position as it starts: the primary's heads, read before
    /// its hot layer holds anything. Made before its store, which stamps
    /// each answer from its hot layer with it (spec section 5: a reader's
    /// reply carries its own applied position).
    pub fn from_heads<H: Into<Head>>(start: impl IntoIterator<Item = (String, H)>) -> Arc<Self> {
        let start = start.into_iter().map(|(item, at)| (item, at.into()));
        Arc::new(Self::at(start.collect(), None))
    }

    fn at(start: HashMap<String, Head>, beginning: Option<Beginning>) -> Self {
        let mut at_let_go = BTreeMap::new();
        for (item, at) in &start {
            if at.let_go {
                at_let_go.insert(item.clone(), false);
            }
        }
        Self {
            at_let_go: Mutex::new(at_let_go),
            says_tokens: AtomicBool::new(start.values().any(|at| at.epoch != 0)),
            at: Mutex::new(start.into_iter().map(|(p, at)| (p, at.into())).collect()),
            beginning,
        }
    }

    /// [`Self::from_heads`] of the databases that answer `to_begin` now, the
    /// rest's items left in `left` -- what the reader's stores refuse by
    /// name -- for [`Self::begin`]. Refused where none answers. A reconcile
    /// reads `to_reconcile`, which asks nothing of a database but its heads:
    /// an upgrade under a running reader is not its silence.
    pub fn from_answering(
        to_begin: impl Fn() -> Result<Answered, NoneServes> + Send + Sync + 'static,
        to_reconcile: impl Fn() -> Result<Answered, NoneServes> + Send + Sync + 'static,
        left: Arc<NotBegun>,
    ) -> Result<Arc<Self>, String> {
        let start = to_begin().map_err(|none| none.why)?;
        for (item, silent) in &start.silent {
            left.leave(item, silent, || false);
        }
        let why = say(
            &start,
            &left.names(),
            BTreeMap::new(),
            "a reader starts without what a silent database holds",
        );
        let beginning = Beginning {
            to_begin: Arc::new(to_begin),
            to_reconcile: Arc::new(to_reconcile),
            left,
            begun: Mutex::default(),
            said: Mutex::new(why),
            not_taken: Mutex::default(),
        };
        Ok(Arc::new(Self::at(start.heads, Some(beginning))))
    }

    /// Begin what is left of a database that answers now: looked every few
    /// seconds, off the follower's thread, which a silent database would
    /// hold. Asks nothing where nothing is left. Its reads answer from the
    /// head read; a page let go past it is the follower's to read. A reason a
    /// database is still left is said once, until it is begun.
    pub fn begin(&self) -> Result<(), String> {
        let Some(beginning) = &self.beginning else {
            return Ok(());
        };
        let before = beginning.left.names().len();
        if before == 0 {
            return Ok(());
        }
        let answered = (beginning.to_begin)().map_err(|none| none.why)?;
        let left = beginning.left.begin(&answered, |begun| {
            // `control` has a position only in a store whose heads name it:
            // in another, the follower's alone until a page is applied.
            let named = answered.heads.contains_key(&begun.item);
            if named || begun.item != meridian_changes::CONTROL {
                self.say(&begun.item, begun.head);
            }
            beginning.begun.lock().expect("begun poisoned").push(begun);
        });
        if left < before {
            tracing::info!(begun = before - left, left, "a database answered a reader");
        }
        let mut said = beginning.said.lock().expect("said poisoned");
        *said = say(
            &answered,
            &beginning.left.names(),
            std::mem::take(&mut *said),
            "what a database holds is still not begun by a reader",
        );
        Ok(())
    }

    /// Whether a page of `partition`, its head `head`, is let go: not begun.
    /// `held` is what it still changes ([`super::Apply::let_go`]).
    /// Asked before [`Following::take_begun`]: the other way round, one begun
    /// between the two would take its position from the page.
    pub(super) fn let_go(&self, partition: &str, head: u64, held: impl FnOnce()) -> bool {
        let beginning = self.beginning.as_ref();
        beginning.is_some_and(|beginning| beginning.left.let_go(partition, head, held))
    }

    /// `partition` applied to `sequence` by changes of `epochs`, under the
    /// token it was said to stand under. Its marks say that token no more
    /// once one is of another epoch than the row's, or is not known; nor once
    /// any was applied past a row let go, whose owner wrote none of them.
    /// Answers whether this struck a token a look may give back: not one that
    /// stands at a row let go, which its next page has read.
    pub(super) fn set(&self, partition: &str, sequence: u64, epochs: &Epochs) -> bool {
        let mut at = self.at.lock().expect("followed poisoned");
        let at = at
            .entry(partition.to_string())
            .or_insert_with(|| Head::default().into());
        let said = at.marked && at.head.is_an_owners();
        at.marked &= match epochs {
            Some(none) if none.is_empty() => sequence == at.head.sequence,
            Some(epochs) => !at.head.let_go && epochs.iter().all(|epoch| *epoch == at.head.epoch),
            None => false,
        };
        at.head.sequence = sequence;
        said && !at.marked
    }

    /// Whether the marks of `partition` do not say the token said of it.
    pub(super) fn unmarked(&self, partition: &str) -> bool {
        let at = self.at.lock().expect("followed poisoned");
        at.get(partition)
            .is_some_and(|at| !at.marked && at.head.epoch != 0)
    }

    /// `partition` begun or reset at `head`, its head as the store's row said
    /// it: the one way a token comes to be said.
    pub(super) fn say(&self, partition: &str, head: Head) {
        // Before the rest: no read finds a let-go row's token as an owner's.
        let mut at = self.at.lock().expect("followed poisoned");
        at.insert(partition.to_string(), head.into());
        drop(at);
        match head.let_go {
            true => {
                let mut at = self.at_let_go.lock().expect("at let go poisoned");
                at.insert(partition.to_string(), false);
            }
            false => self.decided(partition, Some(head.sequence)),
        }
        self.says_tokens
            .fetch_or(head.epoch != 0, Ordering::Relaxed);
    }

    /// Whether `partition` stands at a row let go, no owner's row read since;
    /// and if so, whether it is left to the tick's look.
    pub(super) fn at_let_go(&self, partition: &str) -> Option<bool> {
        let at = self.at_let_go.lock().expect("at let go poisoned");
        at.get(partition).copied()
    }

    /// The look a page of `partition` brought read no owner's row of it:
    /// where it stands at a row let go, the tick looks from now on.
    pub(super) fn leave_to_the_tick(&self, partition: &str) {
        let mut at = self.at_let_go.lock().expect("at let go poisoned");
        at.entry(partition.to_string())
            .and_modify(|left| *left = true);
    }

    /// Whether any partition is left so.
    pub(super) fn leaves_any(&self) -> bool {
        let at = self.at_let_go.lock().expect("at let go poisoned");
        at.values().any(|left| *left)
    }

    /// The owner's row of `partition` was read, and it stands under its
    /// token: its marks say it again up to `wrote`, none where that token did
    /// not write what was last applied.
    pub(super) fn decided(&self, partition: &str, wrote: Option<u64>) {
        let mut at = self.at_let_go.lock().expect("at let go poisoned");
        at.remove(partition);
        let mut at = self.at.lock().expect("followed poisoned");
        (at.entry(partition.to_string())).and_modify(|at| {
            at.head.let_go = false;
            at.marked |= wrote.is_some_and(|row| at.head.sequence <= row);
        });
    }

    pub(super) fn says_tokens(&self) -> bool {
        self.says_tokens.load(Ordering::Relaxed)
    }

    /// Where `partition` stands, under the token said of it.
    pub(super) fn stands(&self, partition: &str) -> Option<Head> {
        let at = self.at.lock().expect("followed poisoned");
        at.get(partition).map(|at| at.head)
    }

    /// What a reply's watermark says: each partition's head as applied, under
    /// the token said of it only while every change applied since its row was
    /// read carries that row's epoch; else its sequence alone.
    pub fn marks(&self) -> HashMap<String, Head> {
        self.each(|at| match at.marked {
            true => at.head,
            false => at.head.sequence.into(),
        })
    }

    /// Each partition's head as applied, under the token said of it.
    pub fn standing(&self) -> HashMap<String, Head> {
        self.each(|at| at.head)
    }

    fn each(&self, head: impl Fn(&Stands) -> Head) -> HashMap<String, Head> {
        let at = self.at.lock().expect("followed poisoned");
        at.iter().map(|(p, at)| (p.clone(), head(at))).collect()
    }

    /// Each partition's head as applied, its sequence alone.
    pub fn heads(&self) -> HashMap<String, u64> {
        let at = self.standing().into_iter();
        at.map(|(partition, at)| (partition, at.sequence)).collect()
    }

    fn holds(&self, partition: &str) -> bool {
        let at = self.at.lock().expect("followed poisoned");
        at.contains_key(partition)
    }

    /// The heads to reconcile with what follows `at`, and what was not begun
    /// as they were read. One of an item neither begun nor left -- placed
    /// since, or missed by the record as its database was not seeded -- is
    /// among them only where a start would take it now: a page of it is
    /// followed as any first heard is, and a read naming it is the primary's
    /// until one comes. Where a database that said its heads then falls
    /// silent, what it holds is not known to be refused ([`NotTaken`]).
    fn to_reconcile(
        &self,
        at: &BTreeSet<String>,
        primary: &dyn Position,
    ) -> Result<(Answered, BTreeSet<String>, NotTaken), String> {
        let Some(beginning) = &self.beginning else {
            let heads = primary
                .all_heads_under_tokens()
                .unwrap_or_else(|| Ok(HashMap::new()))?;
            let answered = Answered {
                heads,
                ..Answered::default()
            };
            return Ok((answered, BTreeSet::new(), NotTaken::default()));
        };
        let mut answered = (beginning.to_reconcile)().map_err(|none| none.why)?;
        let waiting = beginning.left.names();
        let mut new: BTreeSet<String> = answered.heads.keys().cloned().collect();
        new.retain(|item| !waiting.contains(item) && !at.contains(item) && !self.holds(item));
        let mut unheard = false;
        if !new.is_empty() {
            let (taken, silent) = match (beginning.to_begin)() {
                Ok(start) => (start.heads, Some(start.unheard)),
                Err(none) => (HashMap::new(), none.unheard),
            };
            // One silent to both asks held none of what the first found.
            unheard = silent.is_none_or(|silent| !silent.is_subset(&answered.unheard));
            new.retain(|item| !taken.contains_key(item));
            answered.heads.retain(|item, _| !new.contains(item));
        }
        unheard &= !new.is_empty();
        let not_taken = NotTaken {
            items: new,
            unheard,
        };
        Ok((answered, waiting, not_taken))
    }
}

impl Position for Followed {
    /// Refused where one is not begun: nothing follows it, so a read of it
    /// is never held for it to catch up.
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String> {
        let heads = self.heads_under_tokens(partitions)?;
        Ok(heads.into_iter().map(|(p, at)| (p, at.sequence)).collect())
    }

    fn heads_under_tokens(&self, partitions: &[String]) -> Result<HashMap<String, Head>, String> {
        if let Some(beginning) = &self.beginning {
            let mut refused = partitions.iter().filter_map(|p| beginning.left.refuses(p));
            if let Some(why) = refused.next() {
                return Err(why);
            }
        }
        let at = self.at.lock().expect("followed poisoned");
        Ok(partitions
            .iter()
            .filter_map(|partition| at.get(partition).map(|at| (partition.clone(), at.head)))
            .collect())
    }
}

impl Following {
    /// What was begun since last asked, held in `at` from the head read:
    /// what is held of it dropped, as one first heard is, since the pages
    /// let go were never applied; and one past that head is a gap, read
    /// from the writer as any is. Each is `unchecked`: a failover handled
    /// since that head was read may have lost it.
    /// A page of `control` lost on the tail meanwhile needs nothing more: a
    /// silent database commits none, and all that is held is dropped here as
    /// `control` is begun.
    pub(super) fn take_begun(
        &self,
        at: &mut HashMap<String, u64>,
        gaps: &mut HashMap<String, Gap>,
        unchecked: &mut BTreeSet<String>,
    ) {
        let Some(beginning) = &self.followed.beginning else {
            return;
        };
        let begun = std::mem::take(&mut *beginning.begun.lock().expect("begun poisoned"));
        for Begun { item, head, heard } in begun {
            self.apply.reset(&item);
            if let Some(heard) = heard.filter(|heard| *heard > head.sequence) {
                Gap::found(gaps, &item, Some(head.sequence), heard);
            }
            unchecked.insert(item.clone());
            at.insert(item, head.sequence);
        }
    }

    /// The primary's heads to reconcile with, and whether they are of every
    /// partition begun; none, said, where they could not be read. One not
    /// begun is passed over: the look's to begin.
    pub(super) async fn heads(
        &self,
        domain: &'static str,
        at: &mut HashMap<String, u64>,
        gaps: &mut HashMap<String, Gap>,
        unchecked: &mut BTreeSet<String>,
    ) -> Option<(HashMap<String, Head>, bool)> {
        // Read off the runtime's own threads: a store's record is read
        // blocking (the book's and the lake's Postgres clients refuse to be
        // driven from an async task; CI 42878357895).
        let (followed, primary) = (Arc::clone(&self.followed), Arc::clone(&self.primary));
        let held: BTreeSet<String> = at.keys().cloned().collect();
        let read = move || followed.to_reconcile(&held, primary.as_ref());
        let answered = tokio::task::spawn_blocking(read).await;
        let read = answered
            .map_err(|failed| failed.to_string())
            .and_then(|answered| answered);
        let (answered, waiting, not_taken) = match read {
            Ok(read) => read,
            Err(failed) => {
                tracing::warn!(domain, %failed, "the primary's heads could not be read to reconcile with");
                return None;
            }
        };
        let Answered {
            mut heads, silent, ..
        } = answered;
        let Some(beginning) = &self.followed.beginning else {
            return Some((heads, true));
        };
        let left = &beginning.left;
        let taken = !not_taken.unheard;
        beginning.say_not_taken(domain, not_taken);
        // One begun since it was named is still passed over, its position
        // the look's.
        self.take_begun(at, gaps, unchecked);
        heads.retain(|partition, _| !waiting.contains(partition));
        let mut whole = true;
        for (partition, silent) in &silent {
            // Neither begun nor left: placed there since. It is left too.
            // `control` never is: a start begins it or leaves it, though a
            // store whose heads do not name it holds no position for it.
            let begun = || {
                partition == meridian_changes::CONTROL
                    || at.contains_key(partition)
                    || self.followed.holds(partition)
            };
            if waiting.contains(partition) {
                continue;
            }
            if left.leave(partition, silent, begun) {
                // Read before it was placed, it may be held empty here.
                self.apply.reset(partition);
                continue;
            }
            if whole {
                tracing::warn!(domain, partition, database = silent.database, failed = %silent.why, "a database did not answer to reconcile with");
            }
            whole = false;
        }
        Some((heads, whole && taken))
    }
}

/// Why each database that did not answer holds back what is `left` of it:
/// `what` warned of each whose reason is none of those `said` of it. Answers
/// those said by now, of each still left.
fn say(
    answered: &Answered,
    left: &BTreeSet<String>,
    mut said: BTreeMap<u32, BTreeSet<Arc<str>>>,
    what: &str,
) -> BTreeMap<u32, BTreeSet<Arc<str>>> {
    let mut silent: BTreeMap<u32, (usize, &Arc<str>)> = BTreeMap::new();
    for (_, held) in answered
        .silent
        .iter()
        .filter(|(item, _)| left.contains(*item))
    {
        silent.entry(held.database).or_insert((0, &held.why)).0 += 1;
    }
    said.retain(|database, _| silent.contains_key(database));
    for (database, (items, failed)) in silent {
        if said.entry(database).or_default().insert(Arc::clone(failed)) {
            tracing::warn!(database, items, %failed, "{what}");
        }
    }
    said
}
