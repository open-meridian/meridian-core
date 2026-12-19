//! The control database's own actions: its failover with the tail lost,
//! the generation raise of 6.4 and the floor kept outside (open line 10.3),
//! reconcile, a backup and a restore (4.7).

use super::*;

impl Ownership {
    /// The control database fails over to its synchronous standby: what a
    /// change answered not known left there is the record now (2.3).
    pub(super) fn ctl_failover(&self, w: &mut World) -> bool {
        if w.left.ctl_failovers == 0 || w.ctl_silent || w.new_timeline {
            return false;
        }
        w.left.ctl_failovers -= 1;
        if let Some(standby) = w.standby.take() {
            w.record = standby;
            w.ghost.lost = true;
        }
        // 6.4: the first member to connect raises the generation. Under the
        // clean-commit rule (10.3's second variant) there is no raise: a
        // token is used only from a transaction clean on the standby.
        w.new_timeline = !matches!(
            self.design,
            Design::NoGenerationRaise | Design::CleanCommitOnly
        );
        true
    }

    /// 6.4: one compare-and-set raises the generation and clears every
    /// holder, as 4.7 steps 2 to 4; won or not known, so a second failover
    /// can lose it. The new generation is one past the greater of the
    /// record's and the floor kept outside (10.3); `RaiseFromRow` reads the
    /// row alone. The floor is written by its own step ([`Self::write_floor`]),
    /// and nothing is answered under a generation until it is.
    pub(super) fn raise(&self, w: &mut World, outcome: Outcome) -> bool {
        if !w.new_timeline || w.ctl_silent || !self.spend_outcome(w, outcome) {
            return false;
        }
        let before = w.record.clone();
        w.new_timeline = false;
        let base = if self.design == Design::RaiseFromRow {
            w.record.generation
        } else {
            w.record.generation.max(w.floor)
        };
        let generation = base + 1;
        w.record.generation = generation;
        for seat in &mut w.record.seats {
            seat.holder = None;
        }
        w.unreconciled = (1 << ITEMS) - 1;
        w.seen = Default::default();
        w.seen_row = [None; ITEMS];
        // I9 as written: after g' is written, no commit under a lower
        // generation anywhere.
        w.ghost.required_generation = generation;
        w.ghost.raised_on_64 = true;
        w.ghost.era += 1;
        w.named = 0;
        w.committed(before, outcome);
        true
    }

    /// 10.3: the record's generation copied outside the control database,
    /// where a later raise reads it. Until it is, the record answers nothing
    /// under that generation ([`World::answering`]).
    pub(super) fn write_floor(&self, w: &mut World) -> bool {
        if w.ctl_silent || w.floor >= w.record.generation {
            return false;
        }
        w.floor = w.record.generation;
        true
    }

    /// 4.7 step 5: at a new generation, an item's row checked against its
    /// heads in every database before it is served. Each database's heads
    /// are read by their own step (review 2, F4: not one atomic read across
    /// databases); the last read decides, from what each step saw.
    pub(super) fn reconcile(&self, w: &mut World, item: u8, db: u8) -> bool {
        let (ii, di) = (item as usize, db as usize);
        // Naming is sticky within a generation (review 2, F3).
        if (w.unreconciled & !w.named) & (1 << item) == 0
            || !w.answering()
            || w.dbs[di].silent
            || (w.seen[ii][di].is_some() && w.seen_row[ii] == Some(w.record.items[ii]))
        {
            return false;
        }
        // Checked against the row as it is: a row changed since the first
        // read (a switch, an abort) starts the reads again.
        let row = w.record.items[ii];
        if w.seen_row[ii] != Some(row) {
            w.seen[ii] = [None; DBS];
            w.seen_row[ii] = Some(row);
        }
        w.seen[ii][di] = Some(w.dbs[di].heads[ii]);
        let Some(seen) = w.seen[ii].iter().copied().collect::<Option<Vec<Head>>>() else {
            return true;
        };
        w.seen[ii] = [None; DBS];
        w.seen_row[ii] = None;
        let place = w.record.place(ii);
        let named = seen[place];
        let stray = (0..DBS).any(|d| d != place && seen[d].state == State::Open);
        // AbsentHeadNamed (4.7 step 5's fourth bullet, by row state): an
        // open row's named head absent while another database holds one; a
        // moving row's source absent. An absent target passes.
        let absent = named.state == State::Absent
            && (row.row != Row::Open || seen.iter().any(|h| h.state != State::Absent));
        let mismatch = if self.amended(Amend::ReconcileByRowState) {
            // The token can't see a lost switch after the raise; the epoch
            // within the old generation and the head's group can (a move
            // within one database included).
            let old = named.token.generation < w.record.generation;
            named.state == State::Open
                && (named.group.is_some_and(|g| g != row.group)
                    || (old && named.token.epoch > w.record.token(ii).epoch))
        } else {
            named.state != State::Open
        };
        if stray || mismatch || (self.amended(Amend::AbsentHeadNamed) && absent) {
            // Unserved, named, never guessed (4.7 step 5).
            w.named |= 1 << item;
        } else {
            w.unreconciled &= !(1 << item);
            w.ghost.reconciled[ii] = w.record.generation;
        }
        true
    }

    /// 4.7 step 1: one part of a backup, the record or one store
    /// database, each by its own step; a backup is whole once each is held.
    pub(super) fn take_backup(&self, w: &mut World, part: Option<u8>) -> bool {
        if w.left.backups == 0 {
            return false;
        }
        let mut backup = w.backup.take().map(|b| *b).unwrap_or_default();
        let taken = match part {
            None if backup.record.is_none() && !w.ctl_silent => {
                backup.record = Some(w.record.clone());
                true
            }
            Some(db) if backup.dbs[db as usize].is_none() && !w.dbs[db as usize].silent => {
                backup.dbs[db as usize] = Some(w.dbs[db as usize].clone());
                true
            }
            _ => false,
        };
        if taken && backup.whole() {
            w.left.backups -= 1;
        }
        w.backup = Some(Box::new(backup));
        taken
    }

    /// 4.7 steps 1 to 3a: every database restored to the backup, the
    /// generation raised above the floor, holders cleared, heads stamped.
    pub(super) fn restore(&self, w: &mut World) -> bool {
        let design = self.design;
        let Some(backup) = w.backup.clone().filter(|b| b.whole()) else {
            return false;
        };
        let record = backup.record.clone().unwrap();
        if w.left.restores == 0 || w.ctl_silent || w.dbs.iter().any(|d| d.silent) {
            return false;
        }
        w.left.restores -= 1;
        // The checker's own number: one above every generation the
        // record has held (4.7 step 2).
        w.ghost.required_generation = w.ghost.highest_generation + 1;
        w.ghost.raised_on_64 = false;
        w.ghost.lost = true;
        w.ghost.era += 1;
        w.ghost.restored = true;
        w.record = record.clone();
        w.standby = None;
        w.new_timeline = false;
        w.dbs = backup.dbs.clone().map(Option::unwrap);
        // What the restore keeps acknowledged: the chain of the head the
        // restored record names (I7 does not cover a restore; this is what
        // it checks after one). A cut that is not one time can leave a newer
        // chain in another database's let-go copy: reconcile passes it, and
        // only 4.7 step 1's one target time excludes it.
        for item in 0..ITEMS {
            w.ghost.acked[item] = w.dbs[w.record.place(item)].heads[item].chain;
        }
        if design != Design::NoGeneration {
            let base = if design == Design::FloorIgnored {
                record.generation
            } else {
                w.floor.max(record.generation)
            };
            let generation = base + 1;
            w.record.generation = generation;
            w.floor = w.floor.max(generation);
            // 4.7 step 3a: every head stamped (g', 0), and each database's
            // generation row (batch 1219b, item 2).
            for d in &mut w.dbs {
                d.generation = generation;
                for head in &mut d.heads {
                    if head.state != State::Absent {
                        head.token = Token {
                            generation,
                            epoch: 0,
                        };
                        head.writer = None;
                    }
                }
            }
            w.unreconciled = (1 << ITEMS) - 1;
            w.seen = Default::default();
            w.seen_row = [None; ITEMS];
            w.named = 0;
        }
        for seat in &mut w.record.seats {
            seat.holder = None;
        }
        w.issue();
        true
    }
}
