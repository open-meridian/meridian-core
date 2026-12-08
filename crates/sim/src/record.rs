//! A fake of M2's ownership record and of a store database's high-water
//! marks, for the three wire models (`token`, `noreplay`, `routing`).
//!
//! Read from meridian-design main at f8ac642a (design#97),
//! `spec/ownership-is-one-record.md` (M2): 2.2 (the rows), 2.3 (one
//! sequence mints every epoch; every change
//! of owner is one compare-and-set; an item's token is computed in one
//! statement), 3.1 (the token: `generation` then `epoch`, compared in that
//! order, 0 absent), 3.3 (a store compares: lower refused, equal passes,
//! higher raises), 4.1 (eager raise before serving), 4.7 steps 2, 3 and 3a
//! (a restore raises the generation above every one issued, clears every
//! holder and stamps every head `(g', 0)`). Main's protos are contract 30
//! and carry none of these fields, so the model keeps its own: [`Token`]
//! and the refusals each model names.
//!
//! What it leaves out: the control database's own failover and the
//! not-known outcome of a compare-and-set (the record here always answers);
//! shapes, accounts and the `change` feed's positions (a member's view is
//! a copy taken at a time the model draws); a move's steps (M2 4.2: `moves`
//! models them); more than one store database.

use std::collections::BTreeMap;

/// M2 3.1: two fields, compared in order. Never packed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token {
    pub generation: u32,
    pub epoch: u64,
}

impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "(g{}, e{})", self.generation, self.epoch)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seat {
    pub holder: Option<&'static str>,
    pub epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Assignment {
    pub group: usize,
    pub epoch: u64,
}

/// The record: the generation, the one sequence, the seats, the
/// assignments and the shard rows.
#[derive(Clone, Debug)]
pub struct Record {
    pub generation: u32,
    sequence: u64,
    pub seats: Vec<Seat>,
    pub assignments: Vec<Assignment>,
    /// Per instance: the pod holding its shard, and the row's epoch.
    pub shards: BTreeMap<&'static str, Seat>,
}

impl Record {
    /// `groups` seats, each item's group, and the shards of `instances`;
    /// every epoch minted from the one sequence.
    pub fn new(
        holders: &[Option<&'static str>],
        items: &[usize],
        instances: &[&'static str],
    ) -> Self {
        let mut record = Record {
            generation: 1,
            sequence: 0,
            seats: Vec::new(),
            assignments: Vec::new(),
            shards: BTreeMap::new(),
        };
        for holder in holders {
            let epoch = record.mint();
            record.seats.push(Seat {
                holder: *holder,
                epoch,
            });
        }
        for group in items {
            let epoch = record.mint();
            record.assignments.push(Assignment {
                group: *group,
                epoch,
            });
        }
        for instance in instances {
            record.shards.insert(
                instance,
                Seat {
                    holder: None,
                    epoch: 0,
                },
            );
        }
        record
    }

    /// M2 2.3: one sequence, never reused (gaps allowed).
    fn mint(&mut self) -> u64 {
        self.sequence += 1;
        self.sequence
    }

    /// M2 2.3: an item's token, in one statement: the generation and the
    /// greater of its assignment's and its group's seat's epochs.
    pub fn token(&self, item: usize) -> Token {
        let assignment = self.assignments[item];
        Token {
            generation: self.generation,
            epoch: assignment.epoch.max(self.seats[assignment.group].epoch),
        }
    }

    /// The member the record names as `item`'s owner, if anyone.
    pub fn owner(&self, item: usize) -> Option<&'static str> {
        self.seats[self.assignments[item].group].holder
    }

    /// The items `member` owns, each with its token: what a seat's
    /// compare-and-set answers in its own transaction (M2 4.1 step 1).
    pub fn held_by(&self, member: &str) -> BTreeMap<usize, Token> {
        (0..self.assignments.len())
            .filter(|item| self.owner(*item) == Some(member))
            .map(|item| (item, self.token(item)))
            .collect()
    }

    /// M2 2.3: a seat's compare-and-set, refused unless the row still
    /// reads as the taker last read it.
    pub fn take_seat(&mut self, group: usize, member: &'static str, read: Seat) -> Result<u64, ()> {
        if self.seats[group] != read {
            return Err(());
        }
        let epoch = self.mint();
        self.seats[group] = Seat {
            holder: Some(member),
            epoch,
        };
        Ok(epoch)
    }

    /// An assignment's compare-and-set: the item to `group`, a new epoch.
    pub fn move_item(&mut self, item: usize, group: usize, read: Assignment) -> Result<Token, ()> {
        if self.assignments[item] != read {
            return Err(());
        }
        let epoch = self.mint();
        self.assignments[item] = Assignment { group, epoch };
        Ok(self.token(item))
    }

    /// M2 4.4 and M5 6: a shard's take, whatever held it: the pod's
    /// incarnation is the row's new token.
    pub fn take_shard(&mut self, instance: &'static str, pod: &'static str) -> Token {
        let epoch = self.mint();
        self.shards.insert(
            instance,
            Seat {
                holder: Some(pod),
                epoch,
            },
        );
        Token {
            generation: self.generation,
            epoch,
        }
    }

    /// M2 4.7 steps 1-3: the record restored to `back`; the generation
    /// raised past `floor`, the highest ever issued, kept outside the
    /// databases (A16); every seat and shard cleared of its holder. With
    /// `generation` false (a planted variant) the generation stays.
    pub fn restore(&mut self, back: &Record, floor: u32, generation: bool) {
        *self = back.clone();
        if generation {
            self.generation = floor.max(back.generation) + 1;
        }
        for seat in &mut self.seats {
            seat.holder = None;
        }
        for shard in self.shards.values_mut() {
            shard.holder = None;
        }
    }
}

/// A store database's high-water marks (M2 3.3): per item its head's
/// highest token admitted, and per instance its shard row's.
#[derive(Clone, Debug, Default)]
pub struct Store {
    pub heads: BTreeMap<usize, Token>,
    pub shards: BTreeMap<&'static str, Token>,
}

/// M2 3.3's compare: lower refused; equal passes; higher raises and passes.
pub fn admit(held: &mut Token, presented: Token) -> Result<(), Token> {
    if presented < *held {
        return Err(*held);
    }
    *held = presented;
    Ok(())
}

impl Store {
    /// A commit on `item` under `token`, in the commit's own transaction.
    pub fn commit(&mut self, item: usize, token: Token) -> Result<(), Token> {
        admit(self.heads.entry(item).or_default(), token)
    }

    /// M2 4.7 step 3a: every head and shard row stamped `(g, 0)`.
    pub fn stamp(&mut self, generation: u32) {
        let stamp = Token {
            generation,
            epoch: 0,
        };
        for head in self.heads.values_mut() {
            *head = stamp;
        }
        for shard in self.shards.values_mut() {
            *shard = stamp;
        }
    }
}

#[test]
fn a_token_compares_its_generation_first() {
    let old = Token {
        generation: 1,
        epoch: 99,
    };
    let new = Token {
        generation: 2,
        epoch: 0,
    };
    assert!(old < new);
    let mut held = new;
    assert_eq!(admit(&mut held, old), Err(new));
    assert_eq!(admit(&mut held, new), Ok(()));
}
