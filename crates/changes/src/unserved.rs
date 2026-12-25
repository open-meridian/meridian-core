//! The items a writer holds and does not serve (M2 4.1 step 2, per item; E3):
//! each refused by name with why, until it is raised here, or the ownership
//! record is asked again and places it here.

use crate::Fence;

/// Why an item is held unserved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unserved {
    /// [`crate::not_served`]'s words.
    why: String,
    /// Held as the ownership record had it at this writer's last raise
    /// ([`Fence::hold_as_recorded`]).
    as_recorded: bool,
    /// One held so, whose row the record answered since, and placed here
    /// ([`Fence::record_answered`]).
    answered: bool,
    /// What its mover found of an item it owes, and set: whether that is a
    /// mismatch ([`Fence::hold_owed`]).
    owed: Option<bool>,
    /// Held for a reason read, not for want of an answer
    /// ([`Fence::hold_stated`]).
    stated: bool,
}

impl Unserved {
    fn new(why: String, as_recorded: bool, stated: bool) -> Self {
        Self {
            why,
            as_recorded,
            answered: false,
            owed: None,
            stated,
        }
    }
}

impl Fence {
    pub(crate) fn unserved(
        &self,
    ) -> std::sync::MutexGuard<'_, std::collections::BTreeMap<String, Unserved>> {
        self.unserved
            .lock()
            .unwrap_or_else(|held| held.into_inner())
    }

    /// Hold `items` unserved, each with why ([`crate::not_served`]'s words),
    /// replacing those held before: what a take whose raise did not commit
    /// in one of its databases leaves (M2 4.1 step 2, E3).
    pub fn hold_unserved(&self, items: std::collections::BTreeMap<String, String>) {
        let held = |(item, why)| (item, Unserved::new(why, false, false));
        *self.unserved() = items.into_iter().map(held).collect();
    }

    /// Hold `item` unserved, with why ([`crate::not_served`]'s words), beside
    /// those held already: one insert, never [`Fence::hold_unserved`]'s
    /// replace. What a move leaves its item between its source's let-go
    /// and its open, or its abort and its reopen (M2 4.2 step 5, Abort),
    /// and an item whose open waits on another database (DL 2026-12-19, M2
    /// batch 1219b item 1).
    pub fn hold_one(&self, item: &str, why: String) {
        self.unserved()
            .insert(item.to_string(), Unserved::new(why, false, false));
    }

    /// [`Fence::hold_one`], where what holds `item` was read and may last
    /// until a person acts: its rows short of its last move's close, open in
    /// two databases, or its place in a stream lost. Never a database that
    /// did not answer, nor a move's own moment.
    pub fn hold_stated(&self, item: &str, why: String) {
        self.unserved()
            .insert(item.to_string(), Unserved::new(why, false, true));
    }

    /// Whether `item` is held with `why`, and for a reason read
    /// ([`Fence::hold_stated`]), one the ownership record gave
    /// ([`Fence::hold_as_recorded`]) included.
    pub fn is_stated(&self, item: &str, why: &str) -> bool {
        self.unserved()
            .get(item)
            .is_some_and(|held| held.stated && held.why == why)
    }

    /// [`Fence::hold_one`], for what the ownership record said of `item` at
    /// this writer's raise, which passed it by: placed elsewhere, or short of
    /// its last move's close; `stated` where that is a reason read
    /// ([`Fence::hold_stated`]), and not where the record did not answer, or
    /// places it in this writer's own other database. Its mover repairs it in another process, so
    /// the store asks the record again before the item's next write
    /// ([`Fence::record_answered`]), and a later raise says it anew
    /// ([`Fence::forget_recorded`]).
    pub fn hold_as_recorded(&self, item: &str, why: String, stated: bool) {
        self.unserved()
            .insert(item.to_string(), Unserved::new(why, true, stated));
    }

    /// [`Fence::hold_one`], for what the store's mover found of an item whose
    /// last move is still owed: a `mismatch` of what the databases hold,
    /// which no open ends and is a reason read ([`Fence::hold_stated`]), or
    /// an open not made yet: a database that did not answer, or a count to
    /// be raised. Either ends by what the mover finds next
    /// ([`Fence::settled`]).
    pub fn hold_owed(&self, item: &str, why: String, mismatch: bool) {
        let mut held = Unserved::new(why, false, mismatch);
        held.owed = Some(mismatch);
        self.unserved().insert(item.to_string(), held);
    }

    /// The words `item` is held with as a mismatch, where it is.
    pub fn mismatch(&self, item: &str) -> Option<String> {
        let unserved = self.unserved();
        let held = unserved.get(item).filter(|held| held.owed == Some(true));
        held.map(|held| held.why.clone())
    }

    /// The mover found nothing more against `item`: its own hold of it
    /// ends ([`Fence::hold_owed`]), and any other stays.
    pub fn settled(&self, item: &str) {
        self.unserved()
            .retain(|held, why| held != item || why.owed.is_none());
    }

    /// `item` is open here: served, unless it was held as a mismatch since.
    pub fn serve_opened(&self, item: &str) {
        self.unserved()
            .retain(|held, why| held != item || why.owed == Some(true));
    }

    /// Whether `item` is held so.
    pub fn is_held_as_recorded(&self, item: &str) -> bool {
        self.unserved()
            .get(item)
            .is_some_and(|held| held.as_recorded)
    }

    /// The items held as the record had them ([`Fence::hold_as_recorded`]).
    pub fn held_as_recorded(&self) -> Vec<String> {
        self.unserved()
            .iter()
            .filter(|(_, held)| held.as_recorded)
            .map(|(item, _)| item.clone())
            .collect()
    }

    /// What the record, asked again of `item` with no lock held, said of it:
    /// that it is placed here, or the words it is held with from now on.
    /// Until it is placed here, a write needing the item is refused from
    /// memory. Said of one held as the record had it alone.
    pub fn record_answered(&self, item: &str, placed_here: Result<(), String>) {
        if let Some(held) = self
            .unserved()
            .get_mut(item)
            .filter(|held| held.as_recorded)
        {
            held.answered = placed_here.is_ok();
            if let Err(why) = placed_here {
                held.why = why;
                held.stated = true;
            }
        }
    }

    /// `item` held with `why` from now on, which is no reason read: the
    /// record, asked of it, did not answer, or places it in this writer's
    /// own other database. Said of one held as the record had it alone.
    pub fn ask_again(&self, item: &str, why: String) {
        if let Some(held) = self
            .unserved()
            .get_mut(item)
            .filter(|held| held.as_recorded)
        {
            *held = Unserved::new(why, true, false);
        }
    }

    /// Whether `item` is held so and the record placed it here since.
    pub fn is_record_answered(&self, item: &str) -> bool {
        self.unserved().get(item).is_some_and(|held| held.answered)
    }

    /// Drop every hold of [`Fence::hold_as_recorded`]: another raise of this
    /// writer's has read the record since. The holds for a silent database
    /// and for a move stay.
    pub fn forget_recorded(&self) {
        self.unserved().retain(|_, held| !held.as_recorded);
    }

    /// Serve `items` from here: their database's raise has committed for
    /// this writer at last (4.1 step 2). The open after a move (4.2 step
    /// 5) serves its item the same way (rows part 4).
    pub fn serve<'a>(&self, items: impl IntoIterator<Item = &'a str>) {
        let mut unserved = self.unserved();
        for item in items {
            unserved.remove(item);
        }
    }

    /// Serve each of `items` still held for the words beside it: its silent
    /// database's raise has committed (4.1 step 2). One held since for
    /// another reason -- behind its last move's close, placed elsewhere,
    /// under a move -- stays held.
    pub fn serve_held_for(&self, items: &std::collections::BTreeMap<String, String>) {
        self.unserved()
            .retain(|item, held| items.get(item) != Some(&held.why));
    }

    /// Whether this writer serves `item` (M2 4.1, the new owner's side, per
    /// item): refused where it holds it unserved, with the words naming the
    /// item and why, the database where the database is the cause. Never
    /// [`Fenced`]: nothing newer took it, and the writer does not step down.
    pub fn serves(&self, item: &str) -> Result<(), String> {
        match self.unserved().get(item) {
            Some(held) => Err(held.why.clone()),
            None => Ok(()),
        }
    }
}
