//! A read of every account, over several databases (step 3d; section 6.4;
//! M2 section 5, rules 3 and 4): each database answers its share, and the
//! answer stands only if every partition was still written where it was
//! read, by the head in the same snapshot as its rows.

use std::collections::BTreeMap;
use std::sync::Arc;

use meridian_changes::{ReadChangesReply, ReadError};

use super::{Filled, Reached, Spread};
use crate::postgres::{answering_for, Answered, PostgresStore, Routed, Share};
use meridian_bus::read_after::Head;

use crate::store::{Expiring, Mark, Result, Store, StoreError, CONTROL_PARTITION};

/// Partitions a read found by the heads after its map sent it wrong, each
/// with the database it was found in.
pub(super) type Found = BTreeMap<String, u32>;

/// The orders due to expire in the partitions of `share` that stand open in
/// `store`, database `d`, as they were routed, and in words the partitions
/// that do not.
fn due_in(d: usize, store: &PostgresStore, mut share: Share, now_ns: i64) -> Result<Expiring> {
    // A test moves an account between one database's answer and another's
    // read.
    let reached = |point: &str| {
        meridian_changes::moves::points::reached(point, &d.to_string())
            .map_err(StoreError::Unavailable)
    };
    reached("book.expiring.asked")?;
    let mut left = Vec::new();
    loop {
        match answering_for(&share, || store.expiring(now_ns))? {
            Answered::Whole(due) => {
                reached("book.expiring.answered")?;
                return Ok(Expiring { left, ..due });
            }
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

/// Refused, to be asked again, where `part` holds rows of an account `page`
/// holds from another database: a replica that lags still has one its move
/// took to the other. Asked of replicas alone, whose refusal the primary
/// answers: on the primaries an account an older binary began again stands in
/// two for good, and no asking again ends it.
fn in_one_database<P: Filled>(page: &P, part: &P) -> Result<()> {
    match page.accounts().intersection(&part.accounts()).next() {
        Some(account) => Err(StoreError::Unavailable(format!(
            "account {account} stands in two of the book's databases, as their replicas have \
             them: ask again"
        ))),
        None => Ok(()),
    }
}

/// What a read of every account begins with.
struct Look {
    /// Each database's share.
    shares: Vec<Share>,
    /// The heads of each database's partitions, as they were before the
    /// shares were decided; none over one database.
    heads: Vec<Mark>,
}

impl Look {
    /// `mark` of a page with each partition at its head in the database that
    /// writes it, as read before the page, where the databases the page came
    /// to hold only rows of it let go: one may stand past its owner's, which
    /// a read naming it then waits for in vain. Let go there too, from its
    /// move's close to its open, it is marked under the token it was closed
    /// under.
    fn marks(&self, mark: &mut Mark) {
        for (partition, at) in mark.iter_mut().filter(|(_, at)| at.let_go) {
            let its = self.heads.iter().find_map(|heads| heads.get(partition));
            // None there, as in a database that never began it: the copy's.
            if let Some(its) = its.filter(|its| **its != Head::default()) {
                *at = *its;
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
    /// its move's close and its open -- closed in its source toward a
    /// partition another database writes, which does not hold that open yet
    /// -- answered at its source and left out at its target (m9): never
    /// missed until its target opens it, and never read twice, an open made
    /// between this look and the target's read included. A row a database
    /// never let go of counts for nothing: the account's move opened since,
    /// or its partition moved out from under it, with no close there. Each
    /// partition with the token this member's map routes it by, held against
    /// its head in the database's own snapshot (M2 section 5, rules 2 to 4):
    /// no head is read here for that.
    fn shares(&self, found: &Found) -> Result<Look> {
        let written = self.written(found);
        let mut shares: Vec<Share> = written
            .iter()
            .map(|partitions| Share {
                partitions: partitions.clone(),
                ..Default::default()
            })
            .collect();
        let mut heads = Vec::new();
        if self.stores.len() == 1 {
            return Ok(Look { shares, heads });
        }
        // Read before the accounts' rows are: a move made since either is
        // past them.
        for (store, partitions) in self.stores.iter().zip(&written) {
            let mut begun: Mark = partitions
                .iter()
                .map(|named| (named.clone(), Head::default()))
                .collect();
            begun.extend(store.heads_of(partitions)?);
            heads.push(begun);
        }
        for share in &mut shares {
            share.routed = self.routed_of(&share.partitions, found);
        }
        // The one database each account between its close and its open is
        // given by.
        let mut given: BTreeMap<String, usize> = BTreeMap::new();
        for (d, store) in self.stores.iter().enumerate() {
            // By the database that writes each named partition.
            let mut toward = vec![BTreeMap::new(); self.stores.len()];
            for (account, partition) in store.accounts_placed_outside(&written[d])? {
                if let Some(e) = written.iter().position(|held| held.contains(&partition)) {
                    if e != d {
                        toward[e].insert(account, partition);
                    }
                }
            }
            for (e, accounts) in toward.into_iter().enumerate() {
                if accounts.is_empty() {
                    continue;
                }
                for (account, made_in) in store.not_opened(&accounts, &self.stores[e])? {
                    shares[e].not.push(account.clone());
                    // A database it was copied into and not opened in holds
                    // the same close, and says so too once the partition the
                    // close names moved on to a third: its source's word
                    // goes first, and where that partition moved as well,
                    // either's, so it is given once and never by none.
                    let first = *given.entry(account.clone()).or_insert(d);
                    if first != d && made_in.iter().any(|p| written[d].contains(p)) {
                        given.insert(account, d);
                    }
                }
            }
        }
        for (account, d) in given {
            shares[d].also.push(account);
        }
        // A test moves a partition here: each database's share decided, and
        // none of them read yet.
        meridian_changes::moves::points::reached("book.read.shared", "book")
            .map_err(StoreError::Unavailable)?;
        Ok(Look { shares, heads })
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
    /// again for it, once, and its head asked where it is now, which is the
    /// one answered. One not open there either stands as it was read there:
    /// a wait for more goes on, and a read that waits for no more is held to
    /// its own look. Where the record gives no answer, the first stands.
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
        let (mut heads, crossed) = self.heads_routed(partitions)?;
        if !crossed.is_empty() {
            match self.found_again(&crossed) {
                // In place of the first, never the higher of the two: what
                // a let-go copy holds past its partition's head now is of a
                // lineage the partition left (DL 2026-12-25 03:47, 5).
                Ok(_) => {
                    let (again, _) = self.heads_routed(&crossed)?;
                    heads.retain(|partition, _| !crossed.contains(partition));
                    heads.extend(again);
                }
                Err(failed) => {
                    tracing::debug!(%failed, "where partitions are was not read again for their heads")
                }
            }
        }
        Ok(heads)
    }

    /// `partitions`' heads where this member's map sends a read of each,
    /// and those not open there as routed.
    pub(super) fn heads_routed(&self, partitions: &[String]) -> Result<(Mark, Vec<String>)> {
        let mut heads = Mark::new();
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
            heads.extend(read);
            if let Answered::Crossed(crossed) = answered {
                moved.extend(crossed);
            }
        }
        Ok((heads, moved))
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
        self.whole(|look| {
            let mut parts = Vec::with_capacity(look.shares.len());
            for (d, share) in look.shares.iter().enumerate() {
                match self.share_read(d, share, &mut read)? {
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
            (store.asks(), move || (d, due_in(d, &asked, share, now_ns)))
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

    /// `read` of database `d`, answering its `share`.
    fn share_read<T>(
        &self,
        d: usize,
        share: &Share,
        read: impl FnOnce(&PostgresStore) -> Result<T>,
    ) -> Result<Answered<T>> {
        let answered = answering_for(share, || read(&self.stores[d]))?;
        // A test moves an account here: between one database's read and the
        // next's.
        meridian_changes::moves::points::reached("book.read.database", &d.to_string())
            .map_err(StoreError::Unavailable)?;
        Ok(answered)
    }

    /// `read` made of every database's share, whole or not at all (M2
    /// section 5, rule 4): where a partition of a share was let go there, or
    /// is held under another token than it was routed by, the whole answer
    /// is dropped, the map read again until it shows each open
    /// ([`Self::open_again`]), and the read made once more; crossed again,
    /// refused to be asked again, naming the partition. So where an account
    /// moved between two databases under it ([`Self::moved_since`]), naming
    /// the account. A database that does not answer refuses it too (rule 8),
    /// to be asked again whole ([`StoreError::nothing_recorded`]).
    fn whole<T>(&self, read: impl FnMut(&Look) -> Result<Answered<T>>) -> Result<T> {
        self.whole_of(read).map_err(StoreError::nothing_recorded)
    }

    fn whole_of<T>(&self, mut read: impl FnMut(&Look) -> Result<Answered<T>>) -> Result<T> {
        let mut look = self.shares(&Found::new())?;
        let found = match read(&look)? {
            Answered::Whole(answer) => {
                let moved = self.moved_since(&look)?;
                if moved.is_empty() {
                    return Ok(answer);
                }
                let accounts = moved.join(", ");
                tracing::debug!(accounts, "a read of every account is made again");
                Found::new()
            }
            Answered::Crossed(crossed) => {
                let partition = crossed.join(", ");
                tracing::debug!(partition, "a read of every account is made again");
                self.open_again(&crossed)?
            }
        };
        look = self.shares(&found)?;
        let answer = match read(&look)? {
            Answered::Whole(answer) => answer,
            Answered::Crossed(crossed) => {
                return Err(StoreError::MovedAgain(format!(
                "partition {} moved, or was taken over, while every account was read: ask again",
                crossed.join(", ")
            )))
            }
        };
        match self.moved_since(&look)? {
            moved if moved.is_empty() => Ok(answer),
            moved => Err(StoreError::MovedAgain(format!(
                "account {} moved between databases while every account was read: ask again",
                moved.join(", ")
            ))),
        }
    }

    /// The accounts closed or opened since `look` by a move between two of
    /// its databases: one may have been read in neither, or in both, and no
    /// partition's head says so (M2 section 5, rule 4; DL 2026-12-25 03:47,
    /// 1). By the moves' own entries, past the heads the look began with:
    /// the accounts' rows say nothing of a move opened and let go meanwhile.
    fn moved_since(&self, look: &Look) -> Result<Vec<String>> {
        // INTERIM(v33): over replicas, positions at a date or a watermark can leave an account out, or count one twice across two pages, silently, where a replica lags; twice within one page is answered by the primary; an order's history asked with no account named can come out empty, or twice within one page too, its rows naming no account: no move was made during the read, so this look does not see it (the page refused is tested, the rest by reading); ended by a read of every account saying how far each replica is (M2 section 5 rule 4)
        let written = |partition: &String| {
            let holds = |share: &Share| share.partitions.contains(partition);
            look.shares.iter().position(holds)
        };
        let mut accounts = Vec::new();
        for (store, heads) in self.stores.iter().zip(&look.heads) {
            for moved in store.accounts_moved_since(heads)? {
                if written(&moved.from_partition) != written(&moved.to_partition) {
                    accounts.push(moved.account_id);
                }
            }
        }
        accounts.sort();
        accounts.dedup();
        Ok(accounts)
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
            // A test times the wait here: each try's start.
            meridian_changes::moves::points::reached("book.read.again", "book")
                .map_err(StoreError::Unavailable)?;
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
            StoreError::Held(partition) => match self.past_the_count(&partition) {
                Some(words) => StoreError::Unavailable(words),
                None => StoreError::RecordUnread(format!(
                    "partition {partition} moved, or was taken over, while every account was \
                         read, and is not open again yet: ask again"
                )),
            },
            refused => refused.nothing_recorded(),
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
    /// sent a read: from the record's feed. One database with no record has
    /// nowhere else to look: each is read there again, for this read alone,
    /// at the token it is held under or a later one ([`Self::routed`]).
    pub(super) fn found_again(&self, crossed: &[String]) -> Result<Found> {
        for partition in crossed {
            self.route_again(partition);
        }
        if self.own().looks_up_in_record() {
            PostgresStore::read_owners_from(&self.stores)?;
            return Ok(Found::new());
        }
        if self.count() > 1 {
            return Err(crate::postgres::no_record(&format!(
                "partition {}",
                crossed.join(", ")
            )));
        }
        Ok(crossed.iter().map(|named| (named.clone(), 0)).collect())
    }

    /// `partition`'s change log, `read` in the database this member's map
    /// names for it and held to its head there in the answer's own snapshot
    /// (M2 section 5, rules 3 and 4): one that has moved, or was taken over,
    /// is read again once where the map read again names it, then refused.
    /// Never a let-go copy's head: a follower past it would take what it
    /// applied for lost, and drop it.
    pub(super) fn changes_where_placed(
        &self,
        partition: &str,
        read: impl Fn(&PostgresStore) -> std::result::Result<ReadChangesReply, ReadError>,
    ) -> std::result::Result<ReadChangesReply, ReadError> {
        if self.count() == 1 || partition == CONTROL_PARTITION {
            return read(self.database(self.of(partition)));
        }
        let refused =
            |failed: StoreError| ReadError::refused(failed.to_string(), failed.on_the_bus());
        let mut found = Found::new();
        for last in [false, true] {
            let share = Share {
                partitions: vec![partition.to_string()],
                also: Vec::new(),
                not: Vec::new(),
                routed: [(partition.to_string(), self.routed(partition, &found))].into(),
            };
            let store = self.database(self.sent(partition, &found));
            match answering_for(&share, || Ok(read(store))).map_err(refused)? {
                Answered::Whole(answer) => return answer,
                Answered::Crossed(_) if last => break,
                Answered::Crossed(crossed) => {
                    found = self.found_again(&crossed).map_err(refused)?;
                }
            }
        }
        Err(refused(StoreError::MovedAgain(format!(
            "partition {partition} moved, or was taken over, while its changes were read: ask again"
        ))))
    }

    /// A read naming an account from its database; one of every account
    /// from each database in turn, `limit` at most, its cursor ([`Reached`])
    /// naming the database it reached. A later page is refused where the
    /// record has changed the book since the first was read.
    pub(super) fn fan<P: Filled>(
        &self,
        account_id: &str,
        cursor: &str,
        limit: usize,
        read: impl Fn(&PostgresStore, &str, usize) -> Result<P>,
    ) -> Result<P> {
        let read = |store: &PostgresStore, cursor: &str, limit: usize| {
            let mut page = read(store, cursor, limit)?;
            super::without_its_control(store.database_number(), page.as_of());
            Ok(page)
        };
        if !account_id.is_empty() {
            return self.read_held(account_id, |store| read(store, cursor, limit));
        }
        // The first page's is the held map's, before anything is read by it:
        // no page but a later one asks the record. A later page asks once it
        // is read, so no move it was cut by is after the look.
        let recorded = &self.stores[0];
        let later = Reached::read(cursor)?;
        let reached = match &later {
            Some(reached) => reached.clone(),
            None if self.count() > 1 => Reached {
                first_read_at: recorded.listed_as_of()?,
                ..Reached::default()
            },
            None => Reached::default(),
        };
        let at = reached.first_read_at;
        // Each database answering its share of the accounts (the review's
        // C5; m9): never one read twice, nor one between its close and its
        // open missed.
        let page = self.whole(|look| {
            let (mut d, mut inner) = (reached.database, reached.within.clone());
            let mut page = P::default();
            let marked = |mut page: P| {
                look.marks(page.as_of());
                Ok(Answered::Whole(page))
            };
            while d < self.stores.len() {
                let room = limit.saturating_sub(page.len()).max(1);
                let answered =
                    self.share_read(d, &look.shares[d], |store| read(store, &inner, room))?;
                let part = match answered {
                    Answered::Whole(part) => part,
                    Answered::Crossed(crossed) => return Ok(Answered::Crossed(crossed)),
                };
                if self.replicas {
                    in_one_database(&page, &part)?;
                }
                let next = part.cursor().to_string();
                page.take(part);
                if !next.is_empty() {
                    page.set_cursor(Reached::cursor(d, at, &next));
                    return marked(page);
                }
                d += 1;
                inner = String::new();
                if page.len() >= limit && d < self.stores.len() {
                    page.set_cursor(Reached::cursor(d, at, ""));
                    return marked(page);
                }
            }
            page.set_cursor(String::new());
            marked(page)
        })?;
        if later.is_some() && self.count() > 1 && recorded.changed_since(at)? {
            // The next first page is read by the map as it is now; where it
            // cannot be read here, the member's own look at it does.
            let _ = PostgresStore::read_owners_from(&self.stores);
            return Err(StoreError::Invalid(
                "the book moved between databases, or was taken over, since this listing's first \
                 page was read: ask again from the first page"
                    .into(),
            ));
        }
        Ok(page)
    }
}
