//! A reader member's position, and what of its store it has not begun: a
//! reader of several databases, with the ownership record wired, starts from
//! those that answer and begins the rest as theirs does (M2 6.2). Any other
//! starts from every database's heads, and holds nothing back.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use meridian_changes::not_begun::{Answered, Begun, NotBegun};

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

/// Each answering database's heads, asked now: what the start, the look and
/// a reconcile read alike.
type Read = Arc<dyn Fn() -> Result<Answered, String> + Send + Sync>;

/// A reader member's position: each partition's head as far as it has
/// applied the change log, what its reads are held to.
pub struct Followed {
    at: Mutex<HashMap<String, u64>>,
    /// What it begins as its databases answer; none where it began whole.
    beginning: Option<Beginning>,
}

struct Beginning {
    read: Read,
    left: Arc<NotBegun>,
    /// Begun by the look, and not yet taken by the follower.
    begun: Mutex<Vec<Begun>>,
}

impl Followed {
    /// A reader's position as it starts: the primary's heads, read before
    /// its hot layer holds anything. Made before its store, which stamps
    /// each answer from its hot layer with it (spec section 5: a reader's
    /// reply carries its own applied position).
    pub fn from_heads(start: impl IntoIterator<Item = (String, u64)>) -> Arc<Self> {
        Arc::new(Self {
            at: Mutex::new(start.into_iter().collect()),
            beginning: None,
        })
    }

    /// [`Self::from_heads`] of the databases that answer `read` now, the
    /// rest's items left in `left` -- what the reader's stores refuse by
    /// name -- for [`Self::begin`]. Refused where none answers.
    pub fn from_answering(
        read: impl Fn() -> Result<Answered, String> + Send + Sync + 'static,
        left: Arc<NotBegun>,
    ) -> Result<Arc<Self>, String> {
        let start = read()?;
        for (item, silent) in &start.silent {
            left.leave(item, silent, || false);
        }
        said(
            &start,
            "a reader starts without what a silent database holds",
        );
        Ok(Arc::new(Self {
            at: Mutex::new(start.heads),
            beginning: Some(Beginning {
                read: Arc::new(read),
                left,
                begun: Mutex::default(),
            }),
        }))
    }

    /// Begin what is left of a database that answers now: looked every few
    /// seconds, off the follower's thread, which a silent database would
    /// hold. Asks nothing where nothing is left. Its reads answer from the
    /// head read; a page let go past it is the follower's to read.
    pub fn begin(&self) -> Result<(), String> {
        let Some(beginning) = &self.beginning else {
            return Ok(());
        };
        let before = beginning.left.names().len();
        if before == 0 {
            return Ok(());
        }
        let answered = (beginning.read)()?;
        let left = beginning.left.begin(&answered, |begun| {
            // `control`'s is the follower's alone, until a page is applied.
            if begun.item != meridian_changes::CONTROL {
                self.set(&begun.item, begun.head);
            }
            beginning.begun.lock().expect("begun poisoned").push(begun);
        });
        if left < before {
            tracing::info!(begun = before - left, left, "a database answered a reader");
        }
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

    pub(super) fn set(&self, partition: &str, head: u64) {
        self.at
            .lock()
            .expect("followed poisoned")
            .insert(partition.to_string(), head);
    }

    /// Each partition's head as applied.
    pub fn heads(&self) -> HashMap<String, u64> {
        self.at.lock().expect("followed poisoned").clone()
    }

    fn holds(&self, partition: &str) -> bool {
        let at = self.at.lock().expect("followed poisoned");
        at.contains_key(partition)
    }
}

impl meridian_bus::read_after::Position for Followed {
    /// Refused where one is not begun: nothing follows it, so a read of it
    /// is never held for it to catch up.
    fn heads(&self, partitions: &[String]) -> Result<HashMap<String, u64>, String> {
        if let Some(beginning) = &self.beginning {
            let mut refused = partitions.iter().filter_map(|p| beginning.left.refuses(p));
            if let Some(why) = refused.next() {
                return Err(why);
            }
        }
        let at = self.at.lock().expect("followed poisoned");
        Ok(partitions
            .iter()
            .filter_map(|partition| at.get(partition).map(|head| (partition.clone(), *head)))
            .collect())
    }
}

impl Following {
    /// What was begun since last asked, held in `at` from the head read:
    /// what is held of it dropped, as one first heard is, since the pages
    /// let go were never applied; and one past that head is a gap, read
    /// from the writer as any is.
    /// A page of `control` lost on the tail meanwhile needs nothing more: a
    /// silent database commits none, and all that is held is dropped here as
    /// `control` is begun.
    pub(super) fn take_begun(
        &self,
        at: &mut HashMap<String, u64>,
        gaps: &mut HashMap<String, Gap>,
    ) {
        let Some(beginning) = &self.followed.beginning else {
            return;
        };
        let begun = std::mem::take(&mut *beginning.begun.lock().expect("begun poisoned"));
        for Begun { item, head, heard } in begun {
            self.apply.reset(&item);
            if let Some(heard) = heard.filter(|heard| *heard > head) {
                Gap::found(gaps, &item, Some(head), heard);
            }
            at.insert(item, head);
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
    ) -> Option<(HashMap<String, u64>, bool)> {
        // Read off the runtime's own threads: a store's record is read
        // blocking (the book's and the lake's Postgres clients refuse to be
        // driven from an async task; CI 42878357895).
        let beginning = self.followed.beginning.as_ref();
        let read: Box<dyn FnOnce() -> Result<Answered, String> + Send> = match beginning {
            Some(beginning) => {
                let read = Arc::clone(&beginning.read);
                Box::new(move || read())
            }
            None => {
                let primary = Arc::clone(&self.primary);
                Box::new(move || {
                    let heads = primary.all_heads().unwrap_or_else(|| Ok(HashMap::new()))?;
                    Ok(Answered {
                        heads,
                        ..Answered::default()
                    })
                })
            }
        };
        let answered = tokio::task::spawn_blocking(read).await;
        let Answered {
            mut heads, silent, ..
        } = match answered
            .map_err(|failed| failed.to_string())
            .and_then(|answered| answered)
        {
            Ok(answered) => answered,
            Err(failed) => {
                tracing::warn!(domain, %failed, "the primary's heads could not be read to reconcile with");
                return None;
            }
        };
        let Some(Beginning { left, .. }) = beginning else {
            return Some((heads, true));
        };
        // Named before what was begun is taken: one begun after it is still
        // passed over, its position the look's.
        let waiting = left.names();
        self.take_begun(at, gaps);
        heads.retain(|partition, _| !waiting.contains(partition));
        let mut whole = true;
        for (partition, silent) in &silent {
            // Neither begun nor left: placed there since. It is left too.
            let begun = || at.contains_key(partition) || self.followed.holds(partition);
            if !waiting.contains(partition) && !left.leave(partition, silent, begun) {
                if whole {
                    tracing::warn!(domain, partition, database = silent.database, failed = %silent.why, "a database did not answer to reconcile with");
                }
                whole = false;
            }
        }
        Some((heads, whole))
    }
}

fn said(start: &Answered, what: &str) {
    let mut silent: BTreeMap<u32, (usize, &str)> = BTreeMap::new();
    for held in start.silent.values() {
        silent.entry(held.database).or_insert((0, &held.why)).0 += 1;
    }
    for (database, (items, failed)) in silent {
        tracing::warn!(database, items, %failed, "{what}");
    }
}
