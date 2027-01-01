//! The lineage of what a follower holds (contract v30, stage C; M2 section 5):
//! whether the record still holds what it applied, or lost it to a database's
//! failover or restore and took those sequences again.
//!
//! A reader of a store whose heads say a token, as the book's do, asks the
//! head rows. Where a partition's whole token is another than the one said of
//! it, what is held of it is dropped, and it stands at the row as read
//! ([`Following::look`]): no page, read-back or read held here moves a token,
//! since an epoch may be minted again after a restore; a read held for a token
//! alone only has the rows looked at ([`Following::look_as_asked`]). Any
//! other follower reads back the change it last applied
//! ([`Lineage::read_back`]), as one does whose rows could not be read or say
//! no token, under its old token.

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use meridian_bus::read_after::Head;
use meridian_bus::{Bus, BusError, Subscription};
use meridian_pb::v1::RefusalReason;
use prost::Message as _;

use super::followed::Epochs;
use super::{Behind, Following, Gap};

/// The change log's tail as subscribed to, and the generation of the record
/// it was subscribed under. What was heard under one is never followed under
/// another, where its epochs compare with nothing.
pub(super) struct Tail {
    pub(super) pages: Subscription,
    pub(super) generation: u32,
}

impl Tail {
    /// Subscribed to under the generation `following` starts from.
    pub(super) fn of(bus: &Bus, domain: &str, following: Option<&Following>) -> Self {
        let standing = following.map(|following| following.followed.standing());
        let heads = standing.iter().flat_map(|standing| standing.values());
        Self {
            pages: bus.subscribe_every(&meridian_changes::every_changes_topic(domain)),
            generation: heads.map(|at| at.generation).max().unwrap_or(0),
        }
    }
}

/// The primary's rows as a look read them.
pub(super) struct Looked {
    /// Each partition's head.
    pub(super) heads: HashMap<String, Head>,
    /// Whether they are of every partition begun.
    pub(super) whole: bool,
    /// Whether one said another token, its partition held from it.
    pub(super) moved: bool,
}

impl Looked {
    /// Whether the row of `partition` said its owner's token, and so decided
    /// what is held of it. One that says none, or that is let go, as every
    /// row of it is from a move's close to its open, decides nothing: what
    /// was applied is read back.
    pub(super) fn decided(&self, partition: &str) -> bool {
        self.heads.get(partition).is_some_and(Head::is_an_owners)
    }
}

impl Following {
    /// Whether its partitions' rows are asked before `page_epoch`'s page of
    /// `partition` is handled: in a store whose heads say tokens, of one
    /// first heard, of one at an epoch above that said or last applied, and,
    /// whatever its epoch, of one that stands at a row let go: a move's open
    /// takes its group's epoch in the target, which where the move goes by no
    /// record is held above nothing of the source's. Not where such a look
    /// decided nothing: that one is the tick's to look for, until a look does.
    /// And of one whose marks lost the token said of it, whatever its epoch:
    /// nothing else has its row read once a move is undone. Not where a look
    /// is owed already (`owed`), which the next tick the writer answers makes.
    pub(super) fn asks_rows(
        &self,
        partition: &str,
        page_epoch: u64,
        applied: Option<&Applied>,
        owed: bool,
    ) -> bool {
        let stands = self.followed.stands(partition);
        let rises = |at: Head| page_epoch > at.epoch.max(applied.map_or(0, |last| last.1));
        self.followed.says_tokens()
            && match self.followed.at_let_go(partition) {
                Some(left) => !left,
                None => stands.is_none_or(rises) || (!owed && self.followed.unmarked(partition)),
            }
    }

    /// Whether a page of `partition` whose lowest epoch is `page_epoch` is
    /// read from the writer, never applied from the tail, since the record
    /// may not hold it: a deposed writer's, of an owner before the one whose
    /// token is said, or of an epoch below that of the change last applied,
    /// which is all that tells one in a store whose heads say no token; and,
    /// in a store whose heads say tokens, any heard before a change was
    /// applied since its start, begin or reset. A writer frozen through a
    /// restore that minted its epoch again publishes a page only what was
    /// applied before it tells from the record's. A partition that goes on
    /// under a lower epoch costs one read: its change is then the last.
    pub(super) fn reads_from_writer(
        &self,
        partition: &str,
        page_epoch: u64,
        applied: Option<&Applied>,
    ) -> bool {
        let stands = self.followed.stands(partition);
        stands.is_some_and(|at| page_epoch < at.epoch)
            || applied.is_some_and(|last| page_epoch < last.1)
            || (self.followed.says_tokens() && applied.is_none())
    }

    /// The rows looked at now, for the reads held for a token above the one
    /// their partition stands under, where a look since they asked has not
    /// answered them. The token held is the row's as ever, never the one a
    /// read named.
    pub(super) async fn look_as_asked(
        &self,
        bus: &Bus,
        domain: &'static str,
        behind: &mut Behind<'_>,
    ) {
        let prompts = bus.reads_after().prompts();
        if !super::held_on_purpose() && prompts.awaited(domain, &self.followed.standing()) {
            self.look(bus, domain, behind).await;
        }
    }

    /// The rows looked at ([`Self::look_at_rows`]), and what the reads held
    /// for a token asked before it began answered with it.
    pub(super) async fn look(
        &self,
        bus: &Bus,
        domain: &'static str,
        behind: &mut Behind<'_>,
    ) -> Option<Looked> {
        let prompts = bus.reads_after().prompts();
        prompts.looks(domain);
        let looked = self.look_at_rows(bus, domain, behind).await;
        prompts.looked(domain, looked.as_ref().map(|looked| &looked.heads));
        looked
    }

    /// The primary's heads, as [`Self::heads`] reads them, each partition
    /// whose owner's row says another token than the one said of it held from that
    /// row: what is held of it dropped. Where they are of another generation,
    /// the tail is subscribed to again first and the rows read after, so no
    /// page heard before is applied, and none after the rows is missed.
    async fn look_at_rows(
        &self,
        bus: &Bus,
        domain: &'static str,
        behind: &mut Behind<'_>,
    ) -> Option<Looked> {
        let (mut rows, mut whole) = self
            .heads(domain, behind.at, behind.gaps, behind.unchecked)
            .await?;
        let generation = rows.values().map(|row| row.generation).max().unwrap_or(0);
        if generation != 0 && generation != behind.tail.generation {
            tracing::warn!(
                domain,
                generation,
                "the record is of another generation: the tail is subscribed to again"
            );
            *behind.tail = Tail {
                pages: bus.subscribe_every(&meridian_changes::every_changes_topic(domain)),
                generation,
            };
            (rows, whole) = self
                .heads(domain, behind.at, behind.gaps, behind.unchecked)
                .await?;
        }
        let mut moved = false;
        for (partition, row) in &rows {
            let said = self.followed.stands(partition).unwrap_or_default();
            if !row.is_an_owners() {
                continue;
            }
            if (row.generation, row.epoch) == (said.generation, said.epoch) {
                let last = behind.applied.get(partition);
                let wrote = last.is_none_or(|last| last.1 <= row.epoch);
                self.followed
                    .decided(partition, wrote.then_some(row.sequence));
            } else {
                self.hold_from(domain, partition, *row, behind);
                moved = true;
            }
        }
        Some(Looked {
            heads: rows,
            whole,
            moved,
        })
    }

    /// `partition` held from `row`, its head as read: nothing of it kept.
    fn hold_from(&self, domain: &str, partition: &str, row: Head, behind: &mut Behind<'_>) {
        let held = behind.at.insert(partition.to_string(), row.sequence);
        let dropped = held.map_or(0, |held| held.saturating_sub(row.sequence));
        DROPPED.fetch_add(dropped, Ordering::Relaxed);
        tracing::info!(domain, partition, ?held, %row, "held from its head, its owner's token another");
        self.apply.reset(partition);
        self.followed.say(partition, row);
        behind.chains.remove(partition);
        behind.applied.remove(partition);
        behind.unchecked.remove(partition);
        if behind.unchecked.is_empty() {
            *behind.unchecked_since = None;
        }
        Gap::ends_at(behind.gaps, partition, row.sequence);
    }

    /// Whether `partition`, read to a change of a higher epoch, is under the
    /// token its row says, as far as the row can be read: where it is not, a
    /// look holds it from the row before anything more is applied.
    // INTERIM(v33): a restore that mints the same epoch again is seen only at a reconcile, or once the chain refuses a page after it -- never where nothing was applied since the start or a reset: what comes first is taken, and the lost part stays until a reconcile --, a read naming no mark answered from what the record lost until then; ended by `ReadChangesReply` saying its generation
    pub(super) async fn under_its_token(&self, partition: &str) -> bool {
        if !self.followed.says_tokens() {
            return true;
        }
        let (primary, asked) = (self.primary.clone(), vec![partition.to_string()]);
        let read = move || primary.heads_under_tokens(&asked);
        let Ok(Ok(rows)) = tokio::task::spawn_blocking(read).await else {
            return true;
        };
        let said = self.followed.stands(partition).unwrap_or_default();
        rows.get(partition).is_none_or(|row| {
            !row.is_an_owners() || (row.generation, row.epoch) == (said.generation, said.epoch)
        })
    }
}

/// What a follower last applied of a partition: the change's sequence, its
/// epoch and its body's digest (contract v30, stage C).
pub(super) type Applied = (u64, u64, Vec<u8>);

pub(super) fn applied_of(change: &meridian_changes::Change) -> Applied {
    (
        change.sequence,
        change.epoch,
        meridian_changes::integrity::digest(&change.body),
    )
}

/// How far a catch-up came: where the partition stands, and the change it
/// last applied, where it applied any, with the epochs of all it did.
pub(super) struct Reached {
    pub(super) head: u64,
    pub(super) last: Option<Applied>,
    pub(super) epochs: Epochs,
}

impl Reached {
    /// Where one begins, nothing applied yet.
    pub(super) fn at(head: u64) -> Self {
        Self {
            head,
            last: None,
            epochs: Some(BTreeSet::new()),
        }
    }

    /// `changes` applied, in order, from where it stands.
    pub(super) fn by(&mut self, changes: &[meridian_changes::Change]) {
        let Some(last) = changes.last() else { return };
        self.head = last.sequence;
        self.last = Some(applied_of(last));
        let epochs = changes.iter().map(|change| change.epoch);
        self.epochs.get_or_insert_default().extend(epochs);
    }

    /// The record's head read at `head`: past the last change it said, who
    /// wrote up to there is not known.
    pub(super) fn ends_at(&mut self, head: u64) {
        if head > self.head {
            self.head = head;
            self.epochs = None;
        }
    }
}

/// The words a catch-up refuses with where the record's head is below what
/// the follower holds: the record lost what it applied.
pub(super) const DIVERGED: &str = "the record's head is below what this member applied";

/// The words a catch-up refuses with where the record no longer holds the
/// change the follower last applied, as a change of a higher epoch than it
/// showed: a database failover lost a tail it applied, and the writer took
/// those sequences again.
pub(super) const LINEAGE: &str = "the record no longer holds the change this member last applied";

/// A catch-up's page refused by a change's digest, or the book's chain: a
/// change corrupt, said as such ([`Gap::failed`]; review-c5m2 5).
pub(super) const REFUSED: &str = "a change did not verify";

/// Whether a read `failed` for want of the writer's answer in time, in the
/// words of `BusError::Timeout`: a handler's own refusal is an answer.
pub(super) fn timed_out(failed: &str) -> bool {
    failed.starts_with("call to `") && failed.contains("` timed out after ")
}

/// Changes followers of this process dropped, held past what the record
/// holds after a database failover or restore lost them (contract v30,
/// stage C): what `status` says of the lost committed tail.
pub static DROPPED: AtomicU64 = AtomicU64::new(0);

/// A follower reading back what it applied, once the writer's epoch rose
/// (contract v30, stage C; the resilience spec's section 3; Kafka's
/// KIP-101). The record keeps every change's epoch; where it still holds
/// the change this member last applied of a partition -- its sequence,
/// epoch and body -- nothing it applied was lost, and it follows on. Where
/// it does not -- the database's failover or restore lost a tail this
/// member had applied, and the writer took those sequences again -- what
/// it holds of the partition is dropped and the partition reloaded at the
/// record's head (a reader's hot layer holds each key's latest, never the
/// changes, so it cannot keep what came before and drop only the rest),
/// so it never holds a change the record does not.
pub(super) struct Lineage<'a> {
    pub(super) bus: &'a Bus,
    pub(super) domain: &'static str,
    pub(super) following: Option<&'a Following>,
}

impl Lineage<'_> {
    // INTERIM(v33): a reader whose read-back of a partition failed once can read ready without that partition's last changes: it stays unchecked, a page on the tail can empty the unchecked set between two asks, a kept change opens no gap, and no reconcile is owed at the next ask; older than PR 254, by reading, and ended by the partition's next page or a read left behind (the review of c2c7e322..b925dfdd, finding 1; DL 2026-12-23, "PR 254, a standby's verdict on a task of its own", 6)
    /// Each of `unchecked` read back. Answers those whose marks lost their
    /// token, their rows to be looked at.
    pub(super) async fn read_back(
        &self,
        unchecked: &mut std::collections::BTreeSet<String>,
        at: &mut HashMap<String, u64>,
        applied: &mut HashMap<String, Applied>,
        chains: &mut HashMap<String, meridian_changes::integrity::Chain>,
        gaps: &mut HashMap<String, Gap>,
    ) -> BTreeSet<String> {
        let domain = self.domain;
        let mut struck = BTreeSet::new();
        for partition in unchecked.clone() {
            let held = at.get(&partition).copied().unwrap_or(0);
            let last = applied.get(&partition).cloned();
            let found = match holds(self.bus, domain, &partition, held, last.as_ref()).await {
                Ok(found) => found,
                // The writer refused to read it back -- a change of the
                // record no longer matching its digest (bit rot), say --
                // so what this member applied cannot be shown to be the
                // record's: held from the record's head, as one lost is
                // (CI 42965355676: the conductor's standby, asking for ever,
                // stayed unready).
                //
                // One that said "not now" said nothing of the lineage: asked
                // again, as a read unanswered is (CTO 1228f, F5).
                Err(failed) if !failed.not_now && failed.words.contains("handler for") => {
                    match holds(self.bus, domain, &partition, i64::MAX as u64, None).await {
                        Ok((_, head)) => {
                            tracing::warn!(domain, partition, %failed, "what this member applied could not be read back from the record: held from its head");
                            (false, head)
                        }
                        Err(again) => {
                            tracing::warn!(domain, partition, %again, "what this member applied could not be read back; asking again");
                            continue;
                        }
                    }
                }
                Err(failed) => {
                    tracing::warn!(domain, partition, %failed, "what this member applied could not be read back; asking again");
                    continue;
                }
            };
            unchecked.remove(&partition);
            let (kept, head) = found;
            // Kept or reloaded, the partition holds all the record does to
            // its head, and a gap found before ends there at the latest: a
            // page past it was lost with the record's tail, and is never
            // waited for (review-c5c-ci1 M1).
            Gap::ends_at(gaps, &partition, head);
            if kept {
                continue;
            }
            let dropped = held.saturating_sub(head).max(1);
            DROPPED.fetch_add(dropped, Ordering::Relaxed);
            tracing::warn!(
                domain,
                partition,
                held,
                head,
                "the record no longer holds what this member applied (a database failover or restore lost it): dropped, the partition reloaded at the record's head"
            );
            if let Some(following) = self.following {
                following.apply.reset(&partition);
                if following.followed.set(&partition, head, &None) {
                    struck.insert(partition.clone());
                }
            }
            chains.remove(&partition);
            applied.remove(&partition);
            at.insert(partition, head);
        }
        struck
    }
}

/// `partition` handed to the read-back, the member behind since its gap was
/// found where it had one: the read-back's own wait measured from now, the
/// lag fell to nothing, and the member said it was ready while it held what
/// the record lost and the read-back went unanswered -- a gap the reconcile
/// then ended at the record's head, below where the partition stood, gone
/// too (review-c5i L1).
pub(super) fn hand_to_read_back(
    unchecked: &mut BTreeSet<String>,
    unchecked_since: &mut Option<Instant>,
    gaps: &HashMap<String, Gap>,
    partition: &str,
) {
    unchecked.insert(partition.to_string());
    let since = super::gap_since(gaps.get(partition));
    *unchecked_since = Some(unchecked_since.map_or(since, |was| was.min(since)));
}

/// Why the record was not read.
pub(super) struct NotRead {
    pub(super) words: String,
    /// Whether the writer refused for now: with a retry-after, or as past
    /// its caller's deadline or for load.
    not_now: bool,
}

impl std::fmt::Display for NotRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.words)
    }
}

impl From<NotRead> for String {
    fn from(failed: NotRead) -> Self {
        failed.words
    }
}

impl From<BusError> for NotRead {
    fn from(failed: BusError) -> Self {
        let passing = [RefusalReason::DeadlinePassed, RefusalReason::Overloaded];
        let not_now = match &failed {
            BusError::HandlerFailed { detail, .. } => {
                meridian_bus::refusal_retry_after(detail).is_some()
                    || meridian_bus::read_refusal(detail)
                        .is_some_and(|(said, _)| passing.iter().any(|one| *one as i32 == said))
            }
            _ => false,
        };
        Self {
            words: failed.to_string(),
            not_now,
        }
    }
}

/// Whether the record still holds what a follower stands at in a partition,
/// and its head: the change it last applied read back from the writer, the
/// same sequence, epoch and body, and the record's head not below where it
/// stands; or where it applied none, that head alone. Past the record's
/// retention, not held.
pub(super) async fn holds(
    bus: &Bus,
    domain: &str,
    partition: &str,
    at: u64,
    applied: Option<&Applied>,
) -> Result<(bool, u64), NotRead> {
    let ask = |after: u64| meridian_changes::ReadChangesRequest {
        partition: partition.to_string(),
        after_sequence: after,
        page_size: 1,
    };
    let call = |asked: meridian_changes::ReadChangesRequest| async move {
        let (_, body) = bus
            .call(
                &meridian_changes::read_changes_topic(domain),
                "meridian.v1.ReadChangesRequest",
                asked.encode_to_vec(),
                None,
                Some(Duration::from_secs(5)),
            )
            .await?;
        meridian_changes::ReadChangesReply::decode(body.as_slice()).map_err(|failed| NotRead {
            words: failed.to_string(),
            not_now: false,
        })
    };
    let after = applied.map_or(at, |(sequence, _, _)| sequence.saturating_sub(1));
    let reply = match call(ask(after)).await {
        Ok(reply) => reply,
        Err(failed) if meridian_changes::is_behind(&failed.words) => {
            let head = call(ask(i64::MAX as u64)).await?.head;
            return Ok((false, head));
        }
        Err(failed) => return Err(failed),
    };
    let kept = match applied {
        Some((sequence, epoch, digest)) => {
            reply.head >= at
                && reply.changes.first().is_some_and(|change| {
                    change.sequence == *sequence
                        && change.epoch == *epoch
                        && meridian_changes::integrity::digest(&change.body) == *digest
                })
        }
        // INTERIM(v32): with nothing applied yet, a record that lost its tail and was written past where the follower stands reads as kept, in a store whose heads say no token, until the lake's stream order (A2) names the lineage
        None => reply.head >= at,
    };
    Ok((kept, reply.head))
}
