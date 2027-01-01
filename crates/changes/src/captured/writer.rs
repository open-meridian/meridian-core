//! A captured store's writer: the token it holds, the database identity that
//! token was made good on, and what it does with the two (M2 3.3, 4.6).
//!
//! The street, configuration and instrument stores commit through one capture
//! trigger, so they have one writer. The store keeps the identity on its
//! head table's `control` row, beside the token, as the raise wrote both; the
//! writer holds the same pair ([`crate::Fence::pair`]) and names both in each
//! transaction ([`Spec::prepare`]). The trigger compares them in the statement
//! that locks the head: another identity than the database's, or none held,
//! is refused ([`NOT_GOOD_STATE`]), never as fenced, nothing written, and the
//! writer looks before it commits again. The rule is [`crate::timeline`]'s,
//! the book's and the lake's too.

use std::sync::Arc;

use super::*;
use crate::seat::retake_of;
use crate::serving::described;
use crate::timeline::{
    count_raised, discard, good_here, held_against, look, Look, NotGood, Timeline, Watch, Watching,
    DATABASE_TIMELINE, IDENTITY, NOT_RETAKEN,
};
use crate::token::Token;
use crate::{Fence, TookOver};

/// The SQLSTATE a commit is refused with where the writer's token was not
/// made good on the database's identity ([`crate::timeline::NOT_GOOD_HERE`]).
/// Not [`FENCED_STATE`]: no newer writer took the seat, and the writer is
/// asked again once it has looked.
pub const NOT_GOOD_STATE: &str = "MF002";

/// What a writer that holds no identity names. An empty setting can't say
/// it: Postgres reads a setting a session named once as empty for good, so
/// an older binary's transaction, naming none on a pooled session, reads the
/// same.
pub(super) const NONE_HELD: &str = "none";

/// What a transaction names to the capture trigger: a writer's token with
/// the identity it was made good on, or none held; or no writer. Made only
/// here, so a token is never named without what is held beside it, and an
/// empty identity is none held.
#[derive(Debug, Clone)]
pub struct Named {
    token: Token,
    good_on: Option<String>,
}

impl Named {
    /// The migration Job's: no writer, and not fenced.
    pub const NO_WRITER: Self = Self {
        token: Token {
            generation: 0,
            epoch: 0,
        },
        good_on: None,
    };

    /// What the writer holding `fence` presents, read as one.
    pub fn held(fence: &Fence) -> Self {
        let (token, good_on) = fence.pair();
        Self {
            token,
            good_on: good_on.filter(|identity| !identity.is_empty()),
        }
    }

    fn identity(&self) -> &str {
        self.good_on.as_deref().unwrap_or(NONE_HELD)
    }
}

/// The control row's pair, and the database's identity now.
struct Found {
    now: String,
    row: Option<Token>,
    good_on: String,
}

impl Spec {
    /// The connection setting a writer names the identity its token was made
    /// good on in.
    pub fn identity_setting(&self) -> String {
        format!("meridian.{}_identity", self.prefix)
    }

    /// Name the writer's token, the identity it was made good on and the
    /// deployment's time in the transaction `client` is in, as its first
    /// statement: its commits are fenced by the token (generation then
    /// epoch, M2 3.1), refused on another identity (3.3) and dated by the
    /// time. A token whose epoch is absent names no writer, not fenced. All
    /// last that transaction only (`set_config(.., true)`), never the
    /// session, so a pooler in transaction mode, which hands each
    /// transaction any backend, changes nothing (the record-store interface,
    /// 3.7). Outside a transaction it names nothing.
    pub fn prepare(
        &self,
        client: &mut impl GenericClient,
        named: &Named,
        now_ns: i64,
    ) -> Result<(), postgres::Error> {
        let (epoch, generation) = if named.token.epoch == 0 {
            (String::new(), String::new())
        } else {
            (
                named.token.epoch.to_string(),
                named.token.generation.to_string(),
            )
        };
        client.execute(
            "SELECT set_config($1, $2, true), set_config($3, $4, true),
                    set_config($5, $6, true), set_config($7, $8, true)",
            &[
                &self.epoch_setting(),
                &epoch,
                &self.generation_setting(),
                &generation,
                &self.identity_setting(),
                &named.identity(),
                &self.now_setting(),
                &now_ns.to_string(),
            ],
        )?;
        Ok(())
    }

    /// The database's identity and the control row's pair, read by one
    /// statement with no lock.
    fn found(&self, client: &mut impl GenericClient) -> Result<Found, postgres::Error> {
        let row = client.query_one(
            &format!(
                "SELECT now.identity, own.generation, own.epoch,
                        coalesce(own.database_identity, '')
                   FROM (SELECT {IDENTITY} AS identity) AS now
                   LEFT JOIN {} AS own ON own.partition = '{CONTROL}'",
                self.head
            ),
            &[],
        )?;
        Ok(Found {
            now: row.get(0),
            row: row
                .get::<_, Option<i32>>(1)
                .zip(row.get::<_, Option<i64>>(2))
                .map(|(generation, epoch)| stored(generation, epoch)),
            good_on: row.get(3),
        })
    }

    /// The identity the raise in `tx` was made on, now kept on the control
    /// row beside the token it set.
    pub(super) fn keep_identity(
        &self,
        tx: &mut postgres::Transaction<'_>,
    ) -> Result<String, postgres::Error> {
        tx.query_one(
            &format!(
                "UPDATE {} SET database_identity = {IDENTITY}
                  WHERE partition = '{CONTROL}' RETURNING database_identity",
                self.head
            ),
            &[],
        )
        .map(|row| row.get(0))
    }

    /// The identity the control row keeps beside `token`, empty where it
    /// holds another: what a raise made already answers, never the
    /// database's now, which that raise may not have been made on.
    pub(super) fn kept_identity(
        &self,
        tx: &mut postgres::Transaction<'_>,
        token: Token,
    ) -> Result<String, postgres::Error> {
        let found = self.found(tx)?;
        Ok(if found.row == Some(token) {
            found.good_on
        } else {
            String::new()
        })
    }
}

/// A captured store's writer. A store holds one, and takes every connection
/// it hands out through [`Writer::ready`] and every commit through
/// [`Writer::write`]. What it is refused with is words, which the store
/// answers as unavailable.
#[derive(Debug)]
pub struct Writer {
    spec: &'static Spec,
    fence: Fence,
    watch: Arc<Watch>,
}

impl Writer {
    pub fn new(spec: &'static Spec) -> Self {
        Self {
            spec,
            fence: Fence::new(),
            watch: Arc::new(Watch::default()),
        }
    }

    /// The watch each connection the store's pool opens is read by.
    pub fn watching(&self) -> Watching {
        Watching(Arc::clone(&self.watch))
    }

    /// The watch on the database's identity.
    pub fn watch(&self) -> &Watch {
        &self.watch
    }

    /// The token this writer commits under, both parts (M2 3.1); absent
    /// before it adopts one.
    pub fn token(&self) -> crate::token::Token {
        self.fence.token()
    }

    /// The epoch this writer commits under; 0 before it adopts one.
    pub fn epoch(&self) -> u64 {
        self.fence.epoch()
    }

    /// `client`, from the pool, looked at where the database may have moved
    /// since the last look: before it commits anything there. Refused where
    /// the look failed or the seat was not taken again, and the next
    /// connection looks.
    pub fn ready(&self, client: &mut postgres::Client) -> Result<(), String> {
        if !self.watch.moved() {
            return Ok(());
        }
        match self.follow(client) {
            Ok(Timeline::NotRetaken(why)) => Err(format!("{NOT_RETAKEN}: {why}")),
            Ok(_) => Ok(()),
            Err(failed) => {
                self.watch.unsettled();
                Err(failed)
            }
        }
    }

    /// The control row's token, adopted at a start where the row keeps the
    /// database's identity now; otherwise the seat is taken again (M2 4.6,
    /// "a start"), through the record where this process's writer holds its
    /// seat there. The heads are given this deployment as their origin where
    /// they had none.
    pub fn adopt(&self, client: &mut postgres::Client) -> Result<u64, String> {
        client
            .execute(
                &format!(
                    "UPDATE {} SET origin = $1 WHERE origin = '' AND $1 <> ''",
                    self.spec.head
                ),
                &[&origin()],
            )
            .map_err(|failed| described(&failed))?;
        let found = self.spec.found(client).map_err(|e| described(&e))?;
        if self.fence.epoch() == 0 && !found.now.is_empty() && found.good_on != found.now {
            let mut by = by_this_member();
            if let Some(retake) = retake_of(self.spec.component) {
                let taken = retake(&by, 0).map_err(|why| format!("{NOT_RETAKEN}: {why}"))?;
                by.token = Some(taken.token);
            }
            return self.take_over(client, &by);
        }
        let row = found
            .row
            .ok_or_else(|| format!("{} holds no control row", self.spec.head))?;
        Ok(self.fence.adopt_once_on(row, found.good_on).epoch)
    }

    /// Take the store over: raise its epoch, record who took it over and why
    /// ([`Spec::raise`]), and adopt it with the identity it was raised on.
    /// Every commit under the old one is refused in its own transaction. The
    /// record's answer is held first, so none of this writer's own passes
    /// between the take and its raise. `client` is as the pool gives it: a
    /// look first would raise under the token before.
    pub fn take_over(&self, client: &mut postgres::Client, by: &TookOver) -> Result<u64, String> {
        self.fence.hold_taken(by);
        // No look beside it, which would raise the same take, or a later
        // one, before this does; one a look raised here already is looked
        // at, never raised twice (M2 4.6).
        let alone = self.watch.alone();
        if !self.fence.unraised(by) {
            drop(alone);
            return match self.follow(client)? {
                Timeline::NotMine(above) => Err(crate::passed_by(above)),
                Timeline::NotRetaken(why) => Err(format!("{NOT_RETAKEN}: {why}")),
                _ if self.fence.presented_seat().1.is_none() => Err(NOT_RETAKEN.into()),
                _ => Ok(self.fence.epoch()),
            };
        }
        let (token, identity) = crate::transaction::write(
            client,
            |failed| failed,
            |tx| {
                crate::end_deposed_writers(&mut **tx, &[self.spec.head])?;
                let raised = self.spec.raise(tx, by)?;
                self.fence.raise_sent(raised.0, &raised.1);
                Ok(raised)
            },
        )
        .map_err(|failed| described(&failed))?;
        self.fence.adopt_raised(by, token, identity);
        Ok(token.epoch)
    }

    /// Hold no token and no identity of a take from here
    /// ([`Fence::forget_taken`]): what this store does where its member's
    /// attempt at the seat did not come through (the take-over's rule A,
    /// CTO 2026-12-24). Called in one place, where the attempt is given up
    /// (`seated_and_raised`, crates/member/src/member/taking.rs): a failed
    /// [`Self::take_over`] keeps its take, for a raise sent and not
    /// answered. No look runs beside it, and none in flight re-takes after.
    pub fn forget_taken(&self) {
        let _alone = self.watch.alone();
        self.fence.forget_taken();
    }

    /// Commit nothing more, for good ([`Fence::stop`]): a writer told to
    /// stop, drained (M5 5.5).
    pub fn stop(&self) {
        self.fence.stop();
    }

    /// Follow the database's timeline on `client` (M2 4.6): the pair held
    /// compared with the control row, one look at a time. Nothing where this
    /// store writes under no token.
    pub fn follow(&self, client: &mut postgres::Client) -> Result<Timeline, String> {
        let _alone = self.watch.alone();
        let (mine, held) = self.fence.pair();
        let sent = self.fence.sent_on();
        if mine.epoch == 0 {
            return Ok(Timeline::Same);
        }
        let retake = retake_of(self.spec.component);
        let decide = |found: &Found, seated: bool| {
            let held = held_against(held.as_deref(), sent.as_deref(), &found.now);
            look(mine, held, &found.now, found.row, seated)
        };
        let found = self.spec.found(client).map_err(|e| described(&e))?;
        let decided = decide(&found, retake.is_some());
        let retaken = decided == Look::Retake && retake.is_some();
        let by = match decided {
            Look::Same | Look::InRecovery => {
                self.watch.settled(&found.now);
                return Ok(Timeline::Same);
            }
            Look::Older => {
                discard(client);
                return Err(
                    "the connection reached an older timeline than the one this writer \
                            holds: ask again"
                        .into(),
                );
            }
            Look::NotMine(above) => {
                self.watch.settled(&found.now);
                return Ok(Timeline::NotMine(above.epoch));
            }
            // Its take, not raised here yet: raised now, nothing taken again.
            Look::Raise => self.fence.awaiting(0),
            // The seat taken again through the record under a fresh epoch,
            // with no transaction held across its call. Not taken again:
            // nothing raised, nothing settled.
            Look::Retake => {
                let mut by = by_this_member();
                if let Some(retake) = &retake {
                    match retake(&by, mine.epoch) {
                        Ok(taken) => by.token = Some(taken.token),
                        Err(why) => {
                            tracing::warn!(%why, "{NOT_RETAKEN}");
                            self.watch.unsettled();
                            return Ok(Timeline::NotRetaken(why));
                        }
                    }
                    self.fence.hold_taken(&by);
                }
                by
            }
        };
        enum Looked {
            NotMine(u64),
            Raised(Token, String),
        }
        // A seat taken again for a new timeline whose raise a look before
        // this one could not commit is that timeline's raise still.
        let moved = by.why == DATABASE_TIMELINE;
        crate::transaction::write_ending(
            client,
            |failed| described(&failed),
            |tx| {
                // The raise's first lock, so the row stands as read under it.
                // The record has said whose the seat is, where it was taken
                // again; where not, another writer may have raised since.
                if !retaken {
                    tx.execute(
                        &format!(
                            "SELECT 1 FROM {} WHERE partition = '{CONTROL}' FOR UPDATE",
                            self.spec.head
                        ),
                        &[],
                    )
                    .map_err(|e| described(&e))?;
                    let found = self.spec.found(&mut **tx).map_err(|e| described(&e))?;
                    if let Look::NotMine(above) = decide(&found, false) {
                        return Ok(Looked::NotMine(above.epoch));
                    }
                }
                let (token, identity) = self.spec.raise(tx, &by).map_err(|e| described(&e))?;
                Ok(Looked::Raised(token, identity))
            },
            |looked, commit| match looked {
                Looked::NotMine(epoch) => Ok(Timeline::NotMine(epoch)),
                Looked::Raised(token, identity) => {
                    // Its own raise is its pair, both parts as the raise
                    // answered them, before the raise can be read (R9).
                    self.fence
                        .adopt_committing_on(token, identity.clone(), || commit.commit())
                        .map_err(|e| described(&e))?;
                    // Counted first: a connection taken meanwhile waits for
                    // the watch to settle, so none reads before the count.
                    if moved {
                        count_raised();
                    }
                    self.watch.settled(&identity);
                    if !moved {
                        tracing::info!(
                            epoch = token.epoch,
                            identity,
                            component = self.spec.component,
                            "the store's database had no raise of this writer's: raised under the token it holds"
                        );
                        return Ok(Timeline::First);
                    }
                    tracing::warn!(
                        epoch = token.epoch,
                        identity,
                        component = self.spec.component,
                        "the database is on a new timeline: the epoch is raised, and followers past it reload"
                    );
                    Ok(Timeline::Moved(token.epoch))
                }
            },
        )
    }

    /// One write transaction through the helper, its first statement naming
    /// what this writer holds and the deployment's time ([`Spec::prepare`]):
    /// named in the transaction, never on the session. Refused where what it
    /// holds was not made good on the database's identity, the next
    /// connection looks; on an older timeline than the one held, `client` is
    /// dropped, and nothing is brought forward. Refused too where this writer
    /// was told to stop ([`Writer::stop`]), before `run` or while it ran.
    pub fn write<T, E: std::fmt::Display>(
        &self,
        client: &mut postgres::Client,
        fail: impl Fn(postgres::Error) -> E,
        run: impl FnOnce(&mut crate::transaction::Tx<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let named = Named::held(&self.fence);
        let written = crate::transaction::write(client, &fail, |tx| {
            self.spec
                .prepare(&mut **tx, &named, crate::now_ns())
                .map_err(&fail)?;
            let ran = run(tx)?;
            // The trigger knows a newer token alone, and a stop raises none.
            if self.fence.stopped() {
                super::refused_as_fenced(tx, crate::STOPPED).map_err(&fail)?;
            }
            Ok(ran)
        });
        if let Err(refused) = &written {
            if refused
                .to_string()
                .contains(&format!("[sqlstate {NOT_GOOD_STATE}]"))
            {
                self.not_good(client, &named);
            }
        }
        written
    }

    /// What a commit refused as not good here does next: the trigger's
    /// compare made again by the shared rule ([`good_here`]), which says
    /// whether to drop the connection or to look.
    fn not_good(&self, client: &mut postgres::Client, named: &Named) {
        let now = crate::timeline::database_identity(client).unwrap_or_default();
        match good_here(named.good_on.as_deref(), &now) {
            Err(NotGood::Older) => discard(client),
            Ok(()) | Err(NotGood::Look) => self.watch.unsettled(),
        }
    }

    /// Hold the record's answer to a take before its raise here (tests: what
    /// a take whose raise has not committed leaves).
    #[doc(hidden)]
    pub fn hold_taken(&self, by: &TookOver) {
        self.fence.hold_taken(by);
    }

    /// What this writer knows its database by, made `identity`: what a
    /// failover leaves it holding (tests).
    #[doc(hidden)]
    pub fn known_by(&self, identity: &str) {
        let _alone = self.watch.alone();
        self.watch.settled(identity);
        self.fence.known_by(identity);
    }
}

/// A takeover by this member for a new timeline, its token still to take.
fn by_this_member() -> TookOver {
    TookOver {
        member: crate::member().to_string(),
        ..TookOver::unnamed(DATABASE_TIMELINE)
    }
}
