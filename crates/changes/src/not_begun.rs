//! What a reader of a store in several databases has not begun to serve
//! (M2 6.2: with one database silent, the items in the others are served):
//! the items the ownership record names in a database that did not answer as
//! the reader started. Each is refused by name, retryably
//! ([`crate::reach`]), and no page of it is followed, until its database
//! answers and it is begun from the head read there.
//!
//! One set a process, shared by its follower, every store it reads and the
//! look that begins what is left. The one thing that could lose a page is
//! the look's reading a head on another thread than the follower's: a page
//! let go meanwhile is after that head, and nobody would read it. So a page
//! let go leaves its head here, under the lock the look begins an item
//! under, and is a gap like any other once the item is begun.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use meridian_bus::read_after::Head;
use meridian_clock::Deadline;

use crate::answering::until;
use crate::as_read::LISTS_WITHIN;

/// A database that did not answer, and what it, or the attempt, said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Silent {
    pub database: u32,
    pub why: Arc<str>,
}

/// Why a database gave no heads. Words alone are a silence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Withheld {
    /// It did not answer, so nothing is known of what it holds.
    Silent(String),
    /// It answered, and no reader of this release starts from it now: its
    /// schema is not this release's, or it is not seeded.
    Refused(String),
}

impl From<String> for Withheld {
    fn from(why: String) -> Self {
        Self::Silent(why)
    }
}

impl From<&str> for Withheld {
    fn from(why: &str) -> Self {
        Self::Silent(why.into())
    }
}

/// No database gave its heads: the first one's reason, and those that did
/// not answer ([`Answered::unheard`]); none where none was asked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoneServes {
    pub why: String,
    pub unheard: Option<BTreeSet<u32>>,
}

impl From<&str> for NoneServes {
    fn from(why: &str) -> Self {
        Self {
            why: why.into(),
            unheard: None,
        }
    }
}

/// What the databases that answered hold, and what the rest are named for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Answered {
    /// Each item's head under the token its store says, its owner's where a
    /// move left a row of it in two ([`Head::over`]).
    pub heads: HashMap<String, Head>,
    /// Each item left to begin: one the record names in a database that did
    /// not answer, and one that may be in it ([`heads_answering`]). None has
    /// a head above, though a move left one in a database that did.
    pub silent: BTreeMap<String, Silent>,
    /// `control`'s head in database 0, where it says one: what it is begun
    /// from ([`NotBegun::begin`]). It is in `heads` only where the store says
    /// so ([`Self::with_control`]).
    pub control: Option<Head>,
    /// The databases that did not answer: one that did, and refused
    /// ([`Withheld::Refused`]), is not among them.
    pub unheard: BTreeSet<u32>,
}

impl Answered {
    /// `control`'s head among the rest: said by a store whose own heads name
    /// it, and so its replies' watermarks (the book's; the lake's do not).
    /// Its reader starts from it, begins it, reconciles with it and answers
    /// with it, as with any other's.
    pub fn with_control(mut self) -> Self {
        let control = self.control.map(|head| (crate::CONTROL.to_string(), head));
        self.heads.extend(control);
        self
    }
}

/// Each of `databases` databases asked for its heads, all at the same time,
/// so the answer waits for the slowest and not for the sum. One that fails
/// is silent, and the items `named` in it are left to begin, by name; where
/// every one is, the first failure is the answer.
///
/// `named` is the record's word on each item ([`crate::reach::Reach::named`]),
/// read before this. An item the record places nowhere yet may be in the
/// silent one, unless a head of it answered that is not let go: one that is
/// may stand past its owner's, or behind it. So may one the record names in a
/// database that has let it go: that is its move's source, or the record was
/// read before the item left. `control` is database 0's, its
/// head said apart from the rest ([`Answered::control`]).
///
/// `ask` answers only for a database connected, verified and seeded: its
/// caller's to hold.
pub fn heads_answering<H: Into<Head>>(
    named: &BTreeMap<String, Option<u32>>,
    databases: u32,
    ask: impl Fn(u32) -> Result<HashMap<String, H>, Withheld> + Sync,
) -> Result<Answered, NoneServes> {
    let ask = |database| -> Asked {
        let heads = ask(database)?.into_iter();
        Ok(heads.map(|(item, head)| (item, head.into())).collect())
    };
    let mut answers = Vec::new();
    let mut control = None;
    let mut quiet: Vec<Silent> = Vec::new();
    let mut unheard = BTreeSet::new();
    for (database, asked) in (0..).zip(at_the_same_time(databases, ask)) {
        match asked {
            Ok(mut held) => {
                let its = held.remove(crate::CONTROL).filter(|_| database == 0);
                control = control.or(its);
                answers.push((database, held));
            }
            Err(withheld) => {
                let why = match withheld {
                    Withheld::Refused(why) => why.into(),
                    Withheld::Silent(why) => {
                        unheard.insert(database);
                        why.into()
                    }
                };
                quiet.push(Silent { database, why });
            }
        }
    }
    if let (true, Some(first)) = (quiet.len() == databases as usize, quiet.first()) {
        return Err(NoneServes {
            why: first.why.to_string(),
            unheard: Some(unheard),
        });
    }
    let mut heads = Head::over(answers, |item| named.get(item).copied().flatten());
    let in_a_silent_one = |item: &str, database: Option<u32>| {
        let its = quiet
            .iter()
            .find(|silent| Some(silent.database) == database);
        its.or_else(|| {
            let head = heads.get(item);
            let elsewhere = head.map_or(database.is_none(), |head| head.let_go);
            quiet.first().filter(|_| elsewhere)
        })
    };
    let of_control = (crate::CONTROL, Some(0));
    let silent: BTreeMap<String, Silent> = named
        .iter()
        .map(|(item, database)| (item.as_str(), *database))
        .filter(|(item, _)| *item != crate::CONTROL)
        .chain([of_control])
        .filter_map(|(item, database)| {
            Some((item.to_string(), in_a_silent_one(item, database)?.clone()))
        })
        .collect();
    heads.retain(|item, _| !silent.contains_key(item));
    Ok(Answered {
        heads,
        silent,
        control,
        unheard,
    })
}

/// What one database said of its heads, or why it did not.
type Asked = Result<HashMap<String, Head>, Withheld>;

/// Each database's answer, in their order. One no thread could be had to ask
/// is one that did not answer, and so is one not heard in the time a listing
/// is given: frozen after its session was checked, it holds up none of the
/// others.
fn at_the_same_time(databases: u32, ask: impl Fn(u32) -> Asked + Sync) -> Vec<Asked> {
    let ask = &ask;
    std::thread::scope(|threads| {
        let asking: Vec<_> = (0..databases)
            .map(|database| {
                std::thread::Builder::new()
                    .name(format!("heads-{database}"))
                    .spawn_scoped(threads, move || {
                        until(Deadline::after(LISTS_WITHIN), || ask(database))
                    })
            })
            .collect();
        let answers = asking.into_iter().map(|asking| match asking {
            Ok(asked) => asked
                .join()
                .unwrap_or_else(|panicked| std::panic::resume_unwind(panicked)),
            Err(failed) => Err(format!("it could not be asked: {failed}").into()),
        });
        answers.collect()
    })
}

/// An item not begun: where the record names it, and the furthest page of it
/// let go meanwhile.
struct Waiting {
    silent: Silent,
    heard: Option<u64>,
}

/// An item begun: from the head read, with the furthest page of it let go
/// before, which is a gap where it is past that head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Begun {
    pub item: String,
    pub head: Head,
    pub heard: Option<u64>,
}

/// The items of `store` a reader has not begun.
///
/// Only an item the record names is left here, and a silent database never
/// seeded holds no row of another: its migrate refuses a store from before
/// the record, a store of several databases is written only with the record
/// wired, and a writer there names a new dataset, or places a new account in
/// a partition the record names, before its first row. A database a raise
/// adds is so empty until it is seeded; and the store's databases are
/// migrated in their order, so where database 0 was never seeded none is,
/// and no reader starts beside it.
pub struct NotBegun {
    store: &'static str,
    items: Mutex<BTreeMap<String, Waiting>>,
}

impl NotBegun {
    /// Of `store`'s items, as the record names it: none until some are left.
    pub const fn new(store: &'static str) -> Self {
        Self {
            store,
            items: Mutex::new(BTreeMap::new()),
        }
    }

    fn items(&self) -> MutexGuard<'_, BTreeMap<String, Waiting>> {
        self.items.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether every item is begun.
    pub fn is_empty(&self) -> bool {
        self.items().is_empty()
    }

    /// The items' names, as they stand.
    pub fn names(&self) -> BTreeSet<String> {
        self.items().keys().cloned().collect()
    }

    /// Each item, and the database it waits for.
    pub(crate) fn silent(&self) -> BTreeMap<String, Silent> {
        self.items()
            .iter()
            .map(|(item, waiting)| (item.clone(), waiting.silent.clone()))
            .collect()
    }

    /// `item` left to begin, unless `begun` says it is: asked under the lock
    /// an item is begun under. Whether it is left.
    pub fn leave(&self, item: &str, silent: &Silent, begun: impl FnOnce() -> bool) -> bool {
        let mut items = self.items();
        if begun() {
            return false;
        }
        items.entry(item.to_string()).or_insert_with(|| Waiting {
            silent: silent.clone(),
            heard: None,
        });
        true
    }

    /// A page of `item` heard, its head `head`: let go, and said so, where
    /// the item is not begun. `held` does what the page changes of what is
    /// held already, under the lock the item is begun under: nothing held
    /// from before the page answers for the item once it is.
    pub fn let_go(&self, item: &str, head: u64, held: impl FnOnce()) -> bool {
        match self.items().get_mut(item) {
            Some(waiting) => {
                waiting.heard = waiting.heard.max(Some(head));
                held();
                true
            }
            None => false,
        }
    }

    /// Each item whose database `answered`, begun: `position` takes it
    /// while its pages are still let go and its reads refused. One with no
    /// head there and no page heard was never written, and is followed from
    /// its first page, as at a start. The rest wait on, for the database the
    /// record names now. How many are left.
    pub fn begin(&self, answered: &Answered, mut position: impl FnMut(Begun)) -> usize {
        let mut items = self.items();
        items.retain(|item, waiting| {
            if let Some(silent) = answered.silent.get(item) {
                waiting.silent = silent.clone();
                return true;
            }
            let head = match item.as_str() {
                crate::CONTROL => answered.control,
                _ => answered.heads.get(item).copied(),
            };
            if let Some(head) = head.or(waiting.heard.map(|_| 0.into())) {
                position(Begun {
                    item: item.to_string(),
                    head,
                    heard: waiting.heard,
                });
            }
            false
        });
        items.len()
    }

    /// Why `item` is refused, where it is not begun.
    pub fn refuses(&self, item: &str) -> Option<String> {
        let items = self.items();
        let waiting = items.get(item)?;
        Some(not_begun(self.store, item, &waiting.silent))
    }
}

/// Why `item` of `store` is refused by a reader that has not begun it, and
/// what comes next.
pub(crate) fn not_begun(store: &str, item: &str, silent: &Silent) -> String {
    let Silent { database, why } = silent;
    format!(
        "{item} is in database {database} of the {store} store, which has not answered this reader \
         since it started ({why}): nothing of it is lost, and it is read here once that database \
         answers. Next: ask again"
    )
}

#[cfg(test)]
mod tests;
