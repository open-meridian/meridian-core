//! The store databases' own actions (3.3, 4.1, 4.6): a member's raise and
//! read, its commit, and a store database on a new timeline.

use super::*;

impl Ownership {
    /// 4.1 step 2: one transaction on `db` raises and reads every head of
    /// the items the member holds there, or opens one after a switch or an
    /// abort (4.2 step 5).
    pub(super) fn serve(&self, w: &mut World, m: u8, db: u8) -> bool {
        let (mi, di) = (m as usize, db as usize);
        let design = self.design;
        if w.dbs[di].silent {
            return false;
        }
        let mut changed = self.fence_copies(w, m, db);
        for item in 0..ITEMS {
            let Some(h) = w.members[mi].held[item] else {
                continue;
            };
            if h.served || h.db != db {
                continue;
            }
            // Reconcile's hold is the record's answer, as the member last
            // read it (review 2, F4): one answered before a restore, that
            // the restore's stop missed (restore spec 5.5), or before a 6.4
            // raise, does not ask again, and acts from what it learned: only
            // a stamp, a raise and N1 fence it.
            if design != Design::NoReconcile && h.hold {
                continue;
            }
            // 4.6: not before the item is re-taken under a fresh epoch.
            match w.members[mi].retake[item] {
                Some(seen) if h.token <= seen => continue,
                Some(_) => w.members[mi].retake[item] = None,
                None => {}
            }
            let head = w.dbs[di].heads[item];
            if head.state == State::Open {
                if head.token > h.token {
                    // Fenced: not the owner of this item any more. It steps
                    // down only if the record names another holder for its
                    // seat (review 2, F7; 3.4).
                    let deposed = w.answering()
                        && w.record.seats[h.group as usize]
                            .holder
                            .is_some_and(|x| x != m);
                    if deposed {
                        Self::step_down(w, mi);
                        return true;
                    }
                    w.members[mi].held[item] = None;
                    changed = true;
                    continue;
                }
                if design != Design::Lazy && head.token < h.token {
                    self.presents(w, item, h.token);
                    let head = &mut w.dbs[di].heads[item];
                    head.token = h.token;
                    head.writer = Some(m);
                    head.group = Some(h.group);
                    w.head_takes(item, h.token);
                }
            } else {
                // Let go, or never opened: opened only from what the member
                // learned, never from the live record (review 2, F4): the
                // row open here (a switch, or an abort), not still `moving`.
                if h.moving {
                    continue;
                }
                // One transaction at this database (decisions log 2026-12-19,
                // "CONSENSUS: M2 s2a's two wide reds", (A), and "CONSENSUS:
                // (A)'s absent head is made at its own database under N1"):
                // the head let go here opens from its own chain (4.2 step 5:
                // the target's copied head; "Abort": the source's own), never
                // from another database's by token, which orders owners, not
                // data; and no head row here is made empty, under N1's check
                // below (3.3, "a head first made"). The open cannot tell a
                // first-placed item from a database behind the record: that is
                // reconcile's (4.7 step 5, its hold read above).
                // `OpenByToken`: the newest let-go head of either database;
                // pointer-first and C3 open from the other database's head by
                // design (C3 from one still open).
                let across = matches!(
                    design,
                    Design::OpenByToken | Design::PointerFirst | Design::TargetFirst
                );
                let source = if across {
                    (0..DBS)
                        .filter(|&d| {
                            let s = w.dbs[d].heads[item].state;
                            d != di
                                && (s == State::LetGo
                                    || (design == Design::TargetFirst && s == State::Open))
                        })
                        .chain((head.state == State::LetGo).then_some(di))
                        .max_by_key(|&d| w.dbs[d].heads[item].token)
                } else {
                    (head.state != State::Open).then_some(di)
                };
                let Some(source) = source else {
                    continue;
                };
                if head.token > h.token {
                    continue;
                }
                if w.dbs[source].silent {
                    continue;
                }
                // The fence both ways (review 2, F4; decisions log
                // 2026-12-19, "CONSENSUS: M2 batch 1219b", item 1): a move
                // finished or undone under a generation above the copy's
                // opens only once the item's head in the other database has
                // been checked and fenced there. `UndoFenceOnly`: the source's
                // reopen alone waits.
                let reopen = head.state == State::LetGo && head.group.is_some();
                let unfenced = (0..DBS).any(|d| {
                    let c = w.dbs[d].heads[item];
                    d != di && c.state != State::Absent && c.token.generation < h.token.generation
                });
                if unfenced && (reopen || design != Design::UndoFenceOnly) {
                    continue;
                }
                // N1: a head first made here, fenced below its database's
                // greatest generation.
                if head.state == State::Absent && !self.makes(w, di, h.token.generation) {
                    w.members[mi].held[item] = None;
                    changed = true;
                    continue;
                }
                if source == di
                    && head.group.is_some()
                    && (0..DBS).any(|d| {
                        let c = w.dbs[d].heads[item];
                        d != di && c.state == State::LetGo && c.token > head.token
                    })
                {
                    w.ghost.reopened_below_a_copy = true;
                }
                if source == di
                    && head.state == State::LetGo
                    && head.group.is_some()
                    && w.ghost.read_moving & (1 << (mi * ITEMS + item)) == 0
                {
                    w.ghost.late_seat_reopened = true;
                }
                if head.state == State::Absent {
                    // The checker's: a head made beside another database's.
                    if (0..DBS).any(|d| d != di && w.dbs[d].heads[item].state != State::Absent) {
                        w.ghost.violations |= V_MADE_BESIDE;
                    }
                }
                let (chain, last) = if source == di && head.state == State::Absent {
                    (0, None)
                } else {
                    let s = w.dbs[source].heads[item];
                    (s.chain, s.last)
                };
                w.dbs[di].heads[item] = Head {
                    state: State::Open,
                    token: h.token,
                    chain,
                    writer: Some(m),
                    group: Some(h.group),
                    last,
                };
                w.head_takes(item, h.token);
            }
            let chain = w.dbs[di].heads[item].chain;
            let keep = design == Design::NoHeldCheck && w.members[mi].fold[item].is_some();
            if !keep {
                w.members[mi].fold[item] = Some(chain);
            }
            w.members[mi].held[item].as_mut().unwrap().served = true;
            changed = true;
        }
        changed
    }

    /// The fence both ways (review 2, F4; decisions log 2026-12-19,
    /// "CONSENSUS: M2 batch 1219b", item 1): a move finished or undone
    /// under a generation above the copy's. The side that opens (the target
    /// at step 5, the source at an abort's reopen) first checks and fences
    /// the item's head in the other database `db`, in one transaction there:
    /// a let-go head is raised to (g', 0), state unchanged; an open head (its
    /// member opened it from a change the record lost) names the item and is
    /// fenced at (g', 0), state and group unchanged, and the opening side
    /// does not open. A silent database leaves the open waiting.
    /// `UndoFenceOnly` (57b65e56): only an undo's reopen fences, and an open
    /// copy is named, not fenced.
    fn fence_copies(&self, w: &mut World, m: u8, db: u8) -> bool {
        let (mi, di) = (m as usize, db as usize);
        let undo_only = self.design == Design::UndoFenceOnly;
        let mut changed = false;
        for item in 0..ITEMS {
            let Some(h) = w.members[mi].held[item] else {
                continue;
            };
            let opens = !h.served && !h.moving && !h.hold && h.db != db;
            let source = w.dbs[h.db as usize].heads[item];
            let undone = source.state == State::LetGo && source.group.is_some();
            let other = w.dbs[di].heads[item];
            if !opens
                || (undo_only && !undone)
                || other.state == State::Absent
                || other.token.generation >= h.token.generation
            {
                continue;
            }
            let fenced = Token {
                generation: h.token.generation,
                epoch: 0,
            };
            match other.state {
                State::LetGo => {
                    w.dbs[di].heads[item].token = fenced;
                    w.ghost.fenced |= FENCED_LET_GO;
                }
                _ => {
                    // Named in the record: unserved, never guessed (4.7).
                    w.named |= 1 << item;
                    w.members[mi].held[item].as_mut().unwrap().hold = true;
                    if !undo_only {
                        w.dbs[di].heads[item].token = fenced;
                    }
                    w.ghost.fenced |= FENCED_OPEN;
                }
            }
            changed = true;
        }
        changed
    }

    /// 3.3: a commit under the held token, in the head's own transaction,
    /// decided from what `reads` names.
    pub(super) fn commit(&self, w: &mut World, m: u8, item: u8, reads: Reads) -> bool {
        let (mi, ii) = (m as usize, item as usize);
        let Some(h) = w.members[mi].held[ii] else {
            return false;
        };
        if !h.served || w.dbs[h.db as usize].silent || w.ghost.next_commit >= w.left.commits {
            return false;
        }
        // The items the act reads: its own, or its seat's it holds (A8: its
        // own group's; else every item it holds).
        let read = |j: usize, x: &Held| match reads {
            Reads::Item => j == ii,
            Reads::Group => !self.amended(Amend::OwnGroupOnly) || x.group == h.group,
        };
        // (a), widened 2026-12-19 (the moved-in item): an item the act
        // needs that its member has not served refuses the act UNAVAILABLE,
        // naming the item and why: never decided without it. One predicate,
        // per needed item: its database not raised (4.1 step 2), its head
        // not opened after a switch or reopened after an abort (4.2 step 5),
        // awaiting its re-take (4.6), held by reconcile (4.7 step 5). An act
        // not needing it goes on.
        let per_db = self.amended(Amend::DecidesInItsDatabase);
        let held = w.members[mi].held;
        let unserved = |(j, x): (usize, &Held)| read(j, x) && !x.served;
        if per_db
            && self.design != Design::OtherDatabaseFromMemory
            && (0..ITEMS)
                .filter_map(|j| held[j].as_ref().map(|x| (j, x)))
                .any(unserved)
        {
            return false;
        }
        let di = h.db as usize;
        let head = w.dbs[di].heads[ii];
        if head.state != State::Open {
            // Let go: not the owner.
            w.members[mi].held[ii] = None;
            return true;
        }
        if h.token < head.token {
            Self::step_down(w, mi);
            return true;
        }
        // Admitted. The checker's view of it first: I1's runs strictly
        // increasing, from the head's own commit history.
        if head.last.is_some_and(|last| h.token < last) {
            w.ghost.violations |= V_I1;
        }
        if h.token == head.token && head.writer.is_some_and(|wr| wr != m) {
            w.ghost.violations |= V_I1;
        }
        self.presents(w, ii, h.token);
        // Reading (1), amended: after a 6.4 raise, only at a head raised
        // under g′ (the plain compare refuses there).
        let raised = head.token.generation >= w.ghost.required_generation;
        let excused = self.amended(Amend::I9AtRaisedHeads) && w.ghost.raised_on_64 && !raised;
        // I9 by provenance (finding 10): a token answered before the last
        // restore or raise, so a new owner's first commit is never red.
        if h.era < w.ghost.era && !excused {
            w.ghost.violations |= V_I9;
        }
        if h.token > head.token {
            w.head_takes(ii, h.token);
        }
        // The held-state check, both directions (3.3).
        if self.design != Design::NoHeldCheck {
            w.members[mi].fold[ii] = Some(head.chain);
        }
        // 3.3's second direction: a fold holding a commit its head lost (a
        // store database on a new timeline) is dropped and read again, never
        // folded forward.
        if w.members[mi].fold[ii].is_some_and(|f| f & !head.chain != 0) {
            w.ghost.violations |= V_AHEAD;
        }
        // 4.6: nothing committed on a new timeline under a token minted
        // before it.
        if w.ghost.timeline[di].is_some_and(|mark| h.token <= mark) {
            w.ghost.violations |= V_RETAKE;
        }
        // E2 (7.1, reworded 2026-12-19): no member decides from a fold,
        // among the items its act reads, missing an acknowledged commit. Any
        // member, named by the record or not; an item not served, from what
        // it kept. (a): a copy another database confirmed is read under rule
        // 5's bound, and what it can miss is 6.3's limit.
        for j in 0..ITEMS {
            let Some(x) = w.members[mi].held[j] else {
                continue;
            };
            let bounded = per_db && x.db != h.db && x.served;
            let fold = w.members[mi].fold[j].unwrap_or(0);
            if read(j, &x) && !bounded && w.ghost.acked[j] & !fold != 0 {
                w.ghost.violations |= V_E2;
            }
        }
        let bit = 1u8 << w.ghost.next_commit;
        w.ghost.next_commit += 1;
        let head = &mut w.dbs[di].heads[ii];
        head.token = h.token;
        head.writer = Some(m);
        head.group = Some(h.group);
        head.chain |= bit;
        head.last = Some(h.token);
        let fold = w.members[mi].fold[ii].get_or_insert(0);
        *fold |= bit;
        w.ghost.acked[ii] |= bit;
        true
    }

    /// 4.6: a store database on a new timeline, first seen by member `m`
    /// (its look, on the connection it opens). The database loses the newest
    /// commit it holds, if any (a tolerant store's asynchronous standby): its
    /// acknowledgement goes with it, as I7 covers only failovers that keep
    /// the synchronous standby. Only commits are lost, not a raise, an open
    /// or a let-go (a narrowing: a tail can hold those too).
    pub(super) fn new_timeline(&self, w: &mut World, m: u8, db: u8) -> bool {
        let (mi, di) = (m as usize, db as usize);
        if w.left.timelines == 0 || w.dbs[di].silent {
            return false;
        }
        let items: Vec<usize> = (0..ITEMS)
            .filter(|&i| w.members[mi].held[i].is_some_and(|h| h.served && h.db == db))
            .collect();
        if items.is_empty() {
            return false;
        }
        w.left.timelines -= 1;
        let newest = w.dbs[di]
            .heads
            .iter()
            .map(|h| h.chain)
            .fold(0u8, |a, c| a | c)
            .checked_ilog2();
        if let Some(bit) = newest {
            for (item, head) in w.dbs[di].heads.iter_mut().enumerate() {
                head.chain &= !(1 << bit);
                w.ghost.acked[item] &= !(1 << bit);
            }
        }
        // 4.6's rule, checked at a commit: nothing committed here under a
        // token minted before this.
        w.ghost.timeline[di] = Some(Token {
            generation: w.record.generation,
            epoch: w.record.sequence,
        });
        if self.design == Design::StoreMints {
            // Today: one past the greatest epoch it can see.
            let top = w.dbs[di].heads.iter().map(|h| h.token.epoch).max().unwrap();
            let token = Token {
                generation: w.record.generation,
                epoch: top + 1,
            };
            for item in items {
                let h = w.members[mi].held[item].as_mut().unwrap();
                h.token = token;
                w.answer(token, m);
                let head = &mut w.dbs[di].heads[item];
                head.token = head.token.max(token);
                head.writer = Some(m);
                w.head_takes(item, token);
            }
        } else {
            // 4.6: each member holding items there sees it on its next
            // connection, before any commit: it drops its held state and
            // re-takes those items through the record.
            for x in &mut w.members {
                for item in 0..ITEMS {
                    if let Some(h) = x.held[item].as_mut().filter(|h| h.db == db) {
                        h.served = false;
                        x.retake[item] = Some(h.token);
                        x.fold[item] = None;
                    }
                }
            }
        }
        true
    }
}
