//! A read of every account, over several databases (step 3d; section 6.4;
//! M2 section 5, rules 3 and 4): each database answers its share, and the
//! answer stands only if every partition was still written where it was
//! read, by the head in the same snapshot as its rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{split_cursor, Filled, Spread};
use crate::postgres::{answering_for, Answered, PostgresStore, Routed, Share};
use crate::store::{Expiring, Mark, Result, Store, StoreError};

/// Partitions a read found by the heads after its map sent it wrong, each
/// with the database it was found in.
pub(super) type Found = BTreeMap<String, u32>;

/// The orders due to expire in the partitions of `share` that stand open in
/// `store` as they were routed, and in words the partitions that do not.
fn due_in(store: &PostgresStore, mut share: Share, now_ns: i64) -> Result<Expiring> {
    let mut left = Vec::new();
    loop {
        match answering_for(&share, || store.expiring(now_ns))? {
            Answered::Whole(due) => return Ok(Expiring { left, ..due }),
            // Fewer each time: what it crossed is not asked for again.
            Answered::Crossed(crossed) => {
                share.partitions.retain(|held| !crossed.contains(held));
                share.routed.retain(|held, _| !crossed.contains(held));
                let words = "moved or taken over since this member's map";
                left.extend(crossed.iter().map(|p| format!("partition {p}, {words}")));
            }
        }
    }
}

impl Spread {
    /// Each database's partitions, those it writes: each partition at the
    /// database `found` says it was just found in, else the one
    /// [`Self::of`] names, `control` at database 0.
    pub(super) fn written(&self, found: &Found) -> Vec<Vec<String>> {
        let mut written: Vec<Vec<String>> = vec![Vec::new(); self.stores.len()];
        let partitions = (0..self.partition_count())
            .map(crate::store::partition_named)
            .chain([crate::store::CONTROL_PARTITION.to_string()]);
        for partition in partitions {
            let d = self.sent(&partition, found);
            written[d as usize].push(partition);
        }
        written
    }

    /// Each database's share of a read of every account: the accounts of
    /// the partitions it writes (the review's C5), and an account between
    /// its move's close and its open -- its source's row naming a partition
    /// another database writes, which holds no row of it yet -- answered at
    /// its source and left out at its target (m9): never missed while its
    /// target holds nothing of it, and never read twice, an open made
    /// between this look and the target's read included. Each partition
    /// with the token this member's map routes it by, held against its head
    /// in the database's own snapshot (M2 section 5, rules 2 to 4): no head
    /// is read here for that.
    fn shares(&self, found: &Found) -> Result<Vec<Share>> {
        let written = self.written(found);
        let mut shares: Vec<Share> = written
            .iter()
            .map(|partitions| Share {
                partitions: partitions.clone(),
                ..Default::default()
            })
            .collect();
        if self.stores.len() == 1 {
            return Ok(shares);
        }
        for share in &mut shares {
            share.routed = self.routed_of(&share.partitions, found);
        }
        for (d, store) in self.stores.iter().enumerate() {
            // By the database that writes each named partition.
            let mut toward: Vec<Vec<String>> = vec![Vec::new(); self.stores.len()];
            for (account, partition) in store.accounts_placed_outside(&written[d])? {
                if let Some(e) = written.iter().position(|held| held.contains(&partition)) {
                    if e != d {
                        toward[e].push(account);
                    }
                }
            }
            for (e, accounts) in toward.into_iter().enumerate() {
                if accounts.is_empty() {
                    continue;
                }
                let opened = self.stores[e].accounts_held(&accounts)?;
                for account in accounts {
                    if !opened.contains(&account) {
                        shares[e].not.push(account.clone());
                        shares[d].also.push(account);
                    }
                }
            }
        }
        // A test moves a partition here: each database's share decided, and
        // none of them read yet.
        meridian_changes::moves::points::reached("book.read.shared", "book")
            .map_err(StoreError::Unavailable)?;
        Ok(shares)
    }

    /// [`Self::routed`] for each of `partitions` but `control`.
    fn routed_of(&self, partitions: &[String], found: &Found) -> BTreeMap<String, Routed> {
        partitions
            .iter()
            .filter(|partition| *partition != crate::store::CONTROL_PARTITION)
            .map(|partition| (partition.clone(), self.routed(partition, found)))
            .collect()
    }

    /// The database this member's map, or `found`, sends a read of
    /// `partition` to.
    pub(super) fn sent(&self, partition: &str, found: &Found) -> u32 {
        found
            .get(partition)
            .copied()
            .unwrap_or_else(|| self.of(partition))
    }

    /// What `partition`'s head must stand at where this member's map, or
    /// `found`, sends a read of it (M2 section 5, rule 2).
    pub(super) fn routed(&self, partition: &str, found: &Found) -> Routed {
        match self.groups.token(partition) {
            Some(token) if found.contains_key(partition) => Routed::From(token),
            Some(token) => Routed::At(token),
            None => Routed::Open,
        }
    }

    /// The head of each of `partitions`, asked of the database the record
    /// places it in and of no other, so one silent holds only the reads of
    /// what it keeps (M2 6.2; DL 2026-12-23 22:20, point 2). One not open there under the
    /// token it was routed by has moved, or was taken over: the map is read
    /// again for it, once, and its head asked where it is now. One not open
    /// there either stands as it was read, a sequence the book did commit:
    /// a wait for more goes on, and a read that waits for no more is held to
    /// its own look. So it does where the record gives no answer.
    ///
    /// With no record wired, every database's: nothing names one.
    pub(super) fn heads_where_placed(&self, partitions: &[String]) -> Result<Mark> {
        if self.count() == 1 {
            return self.home().heads_of(partitions);
        }
        if !self.own().looks_up_in_record() {
            let mut heads = Store::heads(self)?;
            heads.retain(|partition, _| partitions.contains(partition));
            return Ok(heads);
        }
        let mut heads = Mark::new();
        let crossed = self.heads_routed(partitions, &mut heads)?;
        if !crossed.is_empty() {
            match self.found_again(&crossed) {
                Ok(_) => {
                    self.heads_routed(&crossed, &mut heads)?;
                }
                Err(failed) => {
                    tracing::debug!(%failed, "where partitions are was not read again for their heads")
                }
            }
        }
        Ok(heads)
    }

    /// `partitions`' heads where this member's map sends a read of each,
    /// raised into `heads`; those not open there as routed, answered.
    fn heads_routed(&self, partitions: &[String], heads: &mut Mark) -> Result<Vec<String>> {
        let mut shares: BTreeMap<u32, Share> = BTreeMap::new();
        for partition in partitions {
            let share = shares.entry(self.of(partition)).or_default();
            share.partitions.push(partition.clone());
            let routed = self.routed(partition, &Found::new());
            share.routed.insert(partition.clone(), routed);
        }
        let mut moved = Vec::new();
        for (database, share) in &shares {
            let mut read = Mark::new();
            let answered = answering_for(share, || {
                read = self.database(*database).heads_of(&share.partitions)?;
                Ok(())
            })?;
            super::merge_mark(heads, read);
            if let Answered::Crossed(crossed) = answered {
                moved.extend(crossed);
            }
        }
        Ok(moved)
    }

    /// `read` of each database in turn, each answering only its share of
    /// the accounts ([`Self::shares`]; the review's C5): an account a move
    /// copied into another database -- warming, switching, or let go and not
    /// yet forgotten -- is read once, from the database writing it; one
    /// between its close and its open, once, from its source.
    pub(super) fn each_written<T>(
        &self,
        mut read: impl FnMut(&PostgresStore) -> Result<T>,
    ) -> Result<Vec<T>> {
        self.whole(|shares| {
            let mut parts = Vec::with_capacity(shares.len());
            for (store, share) in self.stores.iter().zip(shares) {
                match answering_for(share, || read(store))? {
                    Answered::Whole(part) => parts.push(part),
                    Answered::Crossed(crossed) => return Ok(Answered::Crossed(crossed)),
                }
            }
            Ok(Answered::Whole(parts))
        })
    }

    /// The orders due to expire in every database that answers
    /// ([`Store::expiring`]). No look between the databases: an account
    /// between its close and its open is another look's to find, and one
    /// found where a move left it is decided where it is now.
    pub(super) fn expiring_in_each(&self, now_ns: i64) -> Result<Expiring> {
        if self.stores.len() == 1 {
            return self.home().expiring(now_ns);
        }
        let written = self.written(&Found::new());
        let looks = self.stores.iter().zip(written).enumerate();
        let looks = looks.map(|(d, (store, partitions))| {
            let share = Share {
                routed: self.routed_of(&partitions, &Found::new()),
                partitions,
                ..Default::default()
            };
            let asked = Arc::clone(store);
            (store.asks(), move || (d, due_in(&asked, share, now_ns)))
        });
        let mut out = Expiring::default();
        let mut silent: BTreeMap<usize, String> = (0..self.stores.len())
            .map(|d| (d, "it did not answer in time".to_string()))
            .collect();
        for (d, answer) in meridian_changes::as_read::each_in_time(looks).flatten() {
            match answer {
                Ok(due) => {
                    silent.remove(&d);
                    out.orders.extend(due.orders);
                    out.left.extend(due.left);
                }
                Err(failed) => {
                    silent.insert(d, failed.to_string());
                }
            }
        }
        let unread = |(d, why)| format!("the book's database {d}: {why}");
        out.left.extend(silent.into_iter().map(unread));
        Ok(out)
    }

    /// `read` made of every database's share, whole or not at all (M2
    /// section 5, rule 4): where a partition of a share was let go there, or
    /// is held under another token than it was routed by, the whole answer
    /// is dropped, the map read again until it shows each open
    /// ([`Self::open_again`]), and the read made once more; crossed again,
    /// refused to be asked again, naming the partition. A database that does
    /// not answer refuses it too (rule 8).
    fn whole<T>(&self, mut read: impl FnMut(&[Share]) -> Result<Answered<T>>) -> Result<T> {
        let crossed = match read(&self.shares(&Found::new())?)? {
            Answered::Whole(answer) => return Ok(answer),
            Answered::Crossed(crossed) => crossed,
        };
        let named = crossed.join(", ");
        tracing::debug!(partition = named, "a read of every account is made again");
        let found = self.open_again(&crossed)?;
        match read(&self.shares(&found)?)? {
            Answered::Whole(answer) => Ok(answer),
            Answered::Crossed(crossed) => Err(StoreError::Unavailable(format!(
                "partition {} moved, or was taken over, while every account was read: ask again",
                crossed.join(", ")
            ))),
        }
    }

    /// The map read again for `crossed`, partitions not written where it
    /// sent a read, until it shows each one open (DL 2026-12-23, "PR 1b
    /// session 6's findings", 2): between a move's let-go and its target's
    /// open none is written anywhere, and a second try made at once would be
    /// refused all through a rebalance. Waited for as an act held on a
    /// moving item is (M2 4.2 step 5): for the hold, and never past the
    /// caller's deadline. Past it, refused, naming the partition.
    ///
    /// Over replicas nothing is waited for: one behind the map may stay
    /// behind, and the primary answers a read its replica refuses.
    fn open_again(&self, crossed: &[String]) -> Result<Found> {
        let opened = crate::moves::holding(crate::moves::hold_now(), || {
            let found = self.found_again(crossed).map_err(|failed| {
                StoreError::Unavailable(format!(
                    "partition {} moved, or was taken over, while every account was read, and \
                     where it is now could not be read: {failed}",
                    crossed.join(", ")
                ))
            })?;
            if self.replicas {
                return Ok(found);
            }
            for partition in crossed {
                let d = self.sent(partition, &found);
                let routed = self.routed(partition, &found);
                if !self.database(d).stands(partition, routed)? {
                    return Err(StoreError::Held(partition.clone()));
                }
            }
            Ok(found)
        });
        opened.map_err(|refused| match refused {
            StoreError::Held(partition) => {
                StoreError::Unavailable(self.past_the_count(&partition).unwrap_or_else(|| {
                    format!(
                        "partition {partition} moved, or was taken over, while every account was \
                         read, and is not open again yet: ask again"
                    )
                }))
            }
            refused => refused,
        })
    }

    /// Why every account is not read where `partition`, not open at the
    /// token the record routes a read by, is a writer group's past the
    /// count: the group the count places it in raised it above that token,
    /// and asking again does not help. None where it is not, or the record
    /// does not say.
    // INTERIM(v32): past a lowered count of writer groups, in a book of several databases, every read of every account is refused, by name, while a partition that the group the count places it in has raised is above the token of the record's row for it, until the count is raised again or the record's seed at the lowered count, an upgrade's migrate, brings the row to the head, and from that group's next raise again; ended by rows part 6, a lowering refused while a going group holds an item (M2 4.3 step 8)
    fn past_the_count(&self, partition: &str) -> Option<String> {
        let row = self.own().row_in_record(partition).ok().flatten()?;
        (row.writer_group >= self.groups.count()).then(|| {
            format!(
                "every account is not read: the ownership record names writer group {} for \
                 partition {partition}, past the count of them, and its head is not at the token \
                 the record holds for it, until an upgrade's migrate seeds the record at this \
                 count, or: {}",
                row.writer_group,
                crate::postgres::raised_again(&row)
            )
        })
    }

    /// The map read again for `crossed`, partitions not written where it
    /// sent a read. With the record wired, the record's feed. Without, each
    /// is found by the heads, for this read alone: the view is never written
    /// from them here -- a reader's replicas share it with its own stores
    /// ([`Self::follow_owner`]).
    pub(super) fn found_again(&self, crossed: &[String]) -> Result<Found> {
        for partition in crossed {
            self.route_again(partition);
        }
        if self.own().looks_up_in_record() {
            PostgresStore::read_owners_from(&self.stores)?;
            return Ok(Found::new());
        }
        crossed
            .iter()
            .map(|partition| Ok((partition.clone(), self.follow_owner(partition)?)))
            .collect()
    }

    /// A read naming an account from its database; one of every account
    /// from each database in turn, `limit` at most, its cursor naming the
    /// database it reached.
    pub(super) fn fan<P: Filled>(
        &self,
        account_id: &str,
        cursor: &str,
        limit: usize,
        read: impl Fn(&PostgresStore, &str, usize) -> Result<P>,
    ) -> Result<P> {
        if !account_id.is_empty() {
            return self.read_held(account_id, |store| read(store, cursor, limit));
        }
        let (from, within) = split_cursor(cursor)?;
        // Each database answering its share of the accounts (the review's
        // C5; m9): never one read twice, nor one between its close and its
        // open missed.
        self.whole(|shares| {
            let (mut d, mut inner) = (from, within.clone());
            let mut page = P::default();
            while d < self.stores.len() {
                let room = limit.saturating_sub(page.len()).max(1);
                let part = match answering_for(&shares[d], || read(&self.stores[d], &inner, room))?
                {
                    Answered::Whole(part) => part,
                    Answered::Crossed(crossed) => return Ok(Answered::Crossed(crossed)),
                };
                let next = part.cursor().to_string();
                page.take(part);
                if !next.is_empty() {
                    page.set_cursor(format!("{d}:{next}"));
                    return Ok(Answered::Whole(page));
                }
                d += 1;
                inner = String::new();
                if page.len() >= limit && d < self.stores.len() {
                    page.set_cursor(format!("{d}:"));
                    return Ok(Answered::Whole(page));
                }
            }
            page.set_cursor(String::new());
            Ok(Answered::Whole(page))
        })
    }
}
