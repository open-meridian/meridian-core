//! The reads held for their partition's token alone (M2 section 5, rule 2):
//! a takeover, or a move, that lost nothing raises the row of an idle
//! partition, and sends a reader no page to say so. Such a read has the
//! store's follower look at the rows, and waits as any other does.
//!
//! What a read names is only a question here: a reader's token is the one
//! its rows said, never one a read did. One look answers all that is asked
//! by its end, and a token it did not show is not asked for again until that
//! partition's row, or the epoch of `control`, is another.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use super::Head;

/// The tokens kept of a partition at most, asked for and not shown: past
/// them a read naming another waits its bound and asks nothing.
const TOKENS_MOST: usize = 16;

type Token = (u32, u64);

/// A row as a look read it: its token, and whether it was let go.
type Row = (Token, bool);

#[derive(Default)]
pub struct Prompts {
    /// Of each store with a follower that looks.
    stores: Mutex<HashMap<String, Store>>,
}

#[derive(Default)]
struct Store {
    wake: Arc<Notify>,
    partitions: HashMap<String, Asked>,
}

#[derive(Default)]
struct Asked {
    waiting: BTreeSet<Token>,
    /// Not shown by a look, and the row it read; none where it read none.
    not_shown: BTreeMap<Token, Option<Row>>,
}

impl Prompts {
    /// What wakes the follower of `domain`, which looks as reads ask from
    /// now on ([`Self::awaited`]).
    pub fn follow(&self, domain: &str) -> Arc<Notify> {
        let mut stores = self.stores.lock().expect("prompts poisoned");
        stores.entry(domain.to_string()).or_default().wake.clone()
    }

    /// A read of `domain` is held for `behind`, each partition with what is
    /// asked of it and where it is: the follower is woken for one whose
    /// sequence is reached and whose token is not.
    pub(super) fn held(&self, domain: &str, behind: &[(String, Head, Head)]) {
        let mut stores = self.stores.lock().expect("prompts poisoned");
        let Some(store) = stores.get_mut(domain) else {
            return;
        };
        for (partition, wanted, at) in behind {
            let (Some(token), Some(_)) = (wanted.token(), at.token()) else {
                continue;
            };
            if at.sequence < wanted.sequence {
                continue;
            }
            let asked = store.partitions.entry(partition.clone()).or_default();
            let room = asked.waiting.len() + asked.not_shown.len() < TOKENS_MOST;
            if asked.not_shown.contains_key(&token) || !(room || asked.waiting.contains(&token)) {
                continue;
            }
            asked.waiting.insert(token);
            store.wake.notify_one();
        }
    }

    /// Whether a read still waits for a token above the one its partition
    /// stands under in `standing`: a look made since it asked may have
    /// answered it.
    pub fn awaited(&self, domain: &str, standing: &HashMap<String, Head>) -> bool {
        let mut stores = self.stores.lock().expect("prompts poisoned");
        let Some(store) = stores.get_mut(domain) else {
            return false;
        };
        for (partition, asked) in &mut store.partitions {
            let stands = standing.get(partition).and_then(Head::token);
            asked.waiting.retain(|token| stands < Some(*token));
        }
        (store.partitions.values()).any(|asked| !asked.waiting.is_empty())
    }

    /// A look at `domain`'s rows ended, whatever began it: what it read, or
    /// none where they could not be read. Every token asked for by now is
    /// answered by it.
    pub fn looked(&self, domain: &str, rows: Option<&HashMap<String, Head>>) {
        let mut stores = self.stores.lock().expect("prompts poisoned");
        let Some(store) = stores.get_mut(domain) else {
            return;
        };
        for (partition, asked) in &mut store.partitions {
            let read = rows.and_then(|rows| rows.get(partition));
            let row = read.map(|row| ((row.generation, row.epoch), row.let_go));
            if row.is_some() {
                asked.not_shown.retain(|_, before| *before == row);
            }
            let shown = read.filter(|row| row.is_an_owners()).and_then(Head::token);
            for token in std::mem::take(&mut asked.waiting) {
                if shown < Some(token) {
                    asked.not_shown.insert(token, row);
                }
            }
        }
        store
            .partitions
            .retain(|_, asked| !asked.not_shown.is_empty());
    }

    /// The epoch of `domain`'s `control` is another: what no row showed
    /// before may be asked for again.
    pub fn epoch_changed(&self, domain: &str) {
        let mut stores = self.stores.lock().expect("prompts poisoned");
        if let Some(store) = stores.get_mut(domain) {
            for asked in store.partitions.values_mut() {
                asked.not_shown.clear();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(epoch: u64, sequence: u64) -> Head {
        Head {
            generation: 1,
            epoch,
            sequence,
            ..Head::default()
        }
    }

    /// Whether a read of P0 naming `wanted`, held at (1, 5, 90), has a look
    /// owed to it.
    fn asks(prompts: &Prompts, wanted: Head) -> bool {
        prompts.held("book", &[("P0".to_string(), wanted, at(5, 90))]);
        prompts.awaited("book", &rows(at(5, 90)))
    }

    fn rows(row: Head) -> HashMap<String, Head> {
        HashMap::from([("P0".to_string(), row)])
    }

    #[test]
    fn a_token_a_look_did_not_show_is_asked_for_again_of_another_row_alone() {
        let prompts = Prompts::default();
        assert!(!asks(&prompts, at(6, 90)), "no follower to look");
        prompts.follow("book");
        assert!(asks(&prompts, at(6, 90)));
        assert!(
            !prompts.awaited("book", &rows(at(6, 90))),
            "it stands there"
        );

        let let_go = Head {
            let_go: true,
            ..at(6, 90)
        };
        assert!(asks(&prompts, at(6, 90)));
        for (row, again) in [
            (Some(at(5, 90)), false),
            // Written on under one token, or not read: no other row.
            (Some(at(5, 95)), false),
            (None, false),
            // Let go, whatever it says: another row, which does not show it.
            (Some(let_go), true),
            (Some(let_go), false),
            // Open under the token asked for.
            (Some(at(6, 90)), true),
        ] {
            prompts.looked("book", row.map(rows).as_ref());
            assert_eq!(asks(&prompts, at(6, 90)), again, "after {row:?}");
        }
    }

    #[test]
    fn a_partition_keeps_so_many_tokens_and_no_more() {
        let prompts = Prompts::default();
        prompts.follow("book");
        for epoch in (6..).take(TOKENS_MOST) {
            assert!(asks(&prompts, at(epoch, 90)));
            prompts.looked("book", Some(&rows(at(5, 90))));
        }
        assert!(!asks(&prompts, at(99, 90)));
        prompts.epoch_changed("book");
        assert!(asks(&prompts, at(99, 90)));
    }
}
