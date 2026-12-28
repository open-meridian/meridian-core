//! A partition moved into this writer's group, opened by it from the
//! record before anything of it is answered (M2 4.2 step 5).

use std::collections::BTreeMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use meridian_changes::assignment::Assigned;
use meridian_changes::moves::LET_GO;
use meridian_changes::timeline::IDENTITY;
use meridian_changes::token::Token;

use super::{again, PostgresStore};
use crate::store::{partition_named, StoreError, CONTROL_PARTITION};

/// The token a partition is held at here, and the one the view holds of it.
type At = (Token, Option<Token>);

/// Why a partition asked for is not known to be open here.
pub(crate) enum NotOpened {
    /// Its head's database did not answer, or nothing did within its asker's
    /// hold: in words, naming the partition and the database.
    HeadUnread(String),
    /// Its head was read let go, and its open refused.
    Refused(StoreError),
}

impl From<NotOpened> for StoreError {
    fn from(not: NotOpened) -> StoreError {
        match not {
            NotOpened::HeadUnread(words) => StoreError::RecordUnread(words),
            NotOpened::Refused(refused) => refused,
        }
    }
}

type Said = std::result::Result<(), NotOpened>;

fn again_said(said: &Said) -> Said {
    match said {
        Ok(()) => Ok(()),
        Err(NotOpened::HeadUnread(words)) => Err(NotOpened::HeadUnread(words.clone())),
        Err(NotOpened::Refused(refused)) => Err(NotOpened::Refused(again(refused))),
    }
}

/// What a look at a partition's head came to.
#[derive(PartialEq)]
enum Found {
    /// Read open.
    Open,
    /// Read let go, and opened by the look.
    Opened,
    NotOpen,
}

/// One look at a partition's head, and its open: what it came to, shared by
/// all who wait for it, a failure too.
#[derive(Default)]
struct Look {
    said: Mutex<Option<Said>>,
    over: Condvar,
}

/// A partition's tokens as its head was last found open here, and the look
/// under way.
#[derive(Default)]
struct Slot {
    found: Option<At>,
    looking: Option<Arc<Look>>,
}

/// Each partition's [`Slot`]: its head is looked at again once either token
/// differs, by one look at a time, so askers at once open it once. Never
/// locked through a read.
#[derive(Default)]
pub(super) struct FoundOpen(Mutex<BTreeMap<String, Slot>>);

fn locked<T>(held: &Mutex<T>) -> MutexGuard<'_, T> {
    held.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A look under way. Dropped it is over, its panic too: those who wait for
/// it are told.
struct Looking<'a> {
    store: &'a PostgresStore,
    partition: &'a str,
    look: Arc<Look>,
    said: Option<Said>,
}

impl Drop for Looking<'_> {
    fn drop(&mut self) {
        locked(&self.store.found_open.0)
            .entry(self.partition.to_string())
            .or_default()
            .looking = None;
        let said = self.said.take();
        let ended = || Err(self.store.head_unread(self.partition, "its look ended"));
        *locked(&self.look.said) = Some(said.unwrap_or_else(ended));
        self.look.over.notify_all();
    }
}

impl PostgresStore {
    fn held_at_tokens(&self, partition: &str) -> At {
        (self.fence.token_of(partition), self.groups.token(partition))
    }

    fn head_unread(&self, partition: &str, why: &str) -> NotOpened {
        NotOpened::HeadUnread(format!(
            "partition {partition}'s head in database {} could not be read ({why}): ask again",
            self.database_number()
        ))
    }

    /// `partition`'s head let go here, opened from the record where its row
    /// is this writer's to open ([`Self::open_from_record`]); else nothing.
    /// The first step of an act's or a read's hold, before the partition's
    /// lane is taken, so no other command waits on the record. Refused as
    /// the open is, or as its head is not read. One this writer does not
    /// serve is not looked at: it is refused by name where it is asked for,
    /// and its follower opens it ([`Self::opens_owned`]).
    pub(crate) fn opens_first(&self, partition: &str) -> Said {
        match self.serves(partition) {
            Ok(()) => self.looked_open(partition),
            Err(_) => Ok(()),
        }
    }

    /// The look at `partition`'s head and its open, waited for within the
    /// caller's hold: the one under way, else its own, which goes on without
    /// a caller whose hold ends first.
    fn looked_open(&self, partition: &str) -> Said {
        if !self.looks_up_in_record() || partition == CONTROL_PARTITION {
            return Ok(());
        }
        let until = meridian_clock::steady_moment() + crate::moves::hold_now();
        let at = Some(self.held_at_tokens(partition));
        let (look, mine) = {
            let mut slots = locked(&self.found_open.0);
            let slot = slots.entry(partition.to_string()).or_default();
            if slot.found == at {
                return Ok(());
            }
            match &slot.looking {
                Some(look) => (Arc::clone(look), false),
                None => (Arc::clone(slot.looking.insert(Arc::default())), true),
            }
        };
        if mine {
            self.begins(partition, &look);
        }
        let mut said = locked(&look.said);
        loop {
            if let Some(said) = said.as_ref() {
                return again_said(said);
            }
            let left = until.saturating_duration_since(meridian_clock::steady_moment());
            if left.is_zero() {
                return Err(self.head_unread(partition, "nor its open made, within the hold"));
            }
            let waited = look.over.wait_timeout(said, left);
            said = waited.unwrap_or_else(PoisonError::into_inner).0;
        }
    }

    /// `look` made on a thread of its own, one a partition at most: neither
    /// a head's database nor the open of a head that hangs holds an asker. A
    /// store linked with none, a test's alone, makes it here.
    fn begins(&self, partition: &str, look: &Arc<Look>) {
        let linked = self.databases.get().into_iter().flatten();
        let me = linked
            .filter_map(std::sync::Weak::upgrade)
            .find(|store| std::ptr::eq(store.as_ref(), self));
        let Some(me) = me else {
            return self.looks(partition, Arc::clone(look));
        };
        let (named, made) = (partition.to_string(), Arc::clone(look));
        let begun = std::thread::Builder::new()
            .name("book-open".into())
            .spawn(move || me.looks(&named, made));
        if let Err(failed) = begun {
            drop(Looking {
                store: self,
                partition,
                look: Arc::clone(look),
                said: Some(Err(self.head_unread(partition, &failed.to_string()))),
            });
        }
    }

    fn looks(&self, partition: &str, look: Arc<Look>) {
        let mut looking = Looking {
            store: self,
            partition,
            look,
            said: None,
        };
        // Read before the head: tokens that changed since may be of a move
        // away and back, the head read open let go again.
        let before = self.held_at_tokens(partition);
        looking.said = Some(self.open_now(partition).map(|found| {
            let at = self.held_at_tokens(partition);
            if found == Found::Opened || (found == Found::Open && at == before) {
                let mut slots = locked(&self.found_open.0);
                slots.entry(partition.to_string()).or_default().found = Some(at);
            }
        }));
    }

    /// How `partition`'s head stands here, opened where it was let go.
    /// Its head is asked within the bound of a read made for another's act
    /// ([`Self::asked_or`]), with the timeline its database is on now. Where
    /// that is not the one this writer's token was made good on (M2 3.3), as
    /// between a take and its raise here, nothing is opened: the act is
    /// refused under the head's lock, and its look raises first.
    fn open_now(&self, partition: &str) -> std::result::Result<Found, NotOpened> {
        let good_on = self.fence.presented(partition).1;
        let head = format!(
            "SELECT state = '{LET_GO}', {IDENTITY} FROM book_partition_head WHERE partition = $1"
        );
        let named = partition.to_string();
        let read = self.asked_or(
            |why| StoreError::Unavailable(why.to_string()),
            move |tx| tx.query_opt(&head, &[&named]),
        );
        let row = read.map_err(|failed| self.head_unread(partition, &failed.to_string()))?;
        let Some(row) = row else {
            return Ok(Found::NotOpen);
        };
        if !row.get::<_, bool>(0) {
            // What a test arms to move the partition once its head is read.
            meridian_changes::moves::points::reached("book.open.looked", partition)
                .map_err(|why| self.head_unread(partition, &why))?;
            return Ok(Found::Open);
        }
        if good_on.as_deref() != Some(row.get::<_, &str>(1)) {
            return Ok(Found::NotOpen);
        }
        let opened = self.open_from_record(partition);
        Ok(match opened.map_err(NotOpened::Refused)? {
            Some(_) => Found::Opened,
            None => Found::NotOpen,
        })
    }

    /// Each partition the view gives this writer's group in this database,
    /// opened where it is not ([`Self::looked_open`]): the follower's. One
    /// held unserved too: a move's is held until its open is made here.
    pub fn opens_owned(&self) {
        let here = Some(self.database_number());
        for partition in (0..self.partitions).map(partition_named) {
            if !self.groups.owns(&partition) || self.groups.database(&partition) != here {
                continue;
            }
            if let Err(not) = self.looked_open(&partition) {
                let failed = StoreError::from(not);
                tracing::debug!(partition, %failed, "a partition of this writer group's is not opened yet");
            }
        }
    }

    /// The record's `row` of `partition`, read just now, in this store's view.
    pub(crate) fn sees_row(&self, partition: &str, row: &Assigned) {
        self.groups.place(partition, row.writer_group, row.database);
        self.groups.hold_token(partition, Some(row.token));
    }
}
