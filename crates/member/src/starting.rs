//! How a reader of a store in several databases starts beside one that does
//! not answer (M2 6.2): its stores made without waiting for it, what the
//! ownership record names there refused by name, and begun as it answers. A
//! writer and a store of one database start from every database, each
//! waited for: a reader of one waits for its first heads too
//! ([`first_heads`]), where it read them once and ended if its database was
//! silent then. A reader of several with no record wired does not start.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use meridian_changes::answering::until;
use meridian_changes::as_read::LISTS_WITHIN;
use meridian_changes::databases::Databases;
use meridian_changes::not_begun::{Answered, NoneServes, NotBegun};
use meridian_clock::Deadline;
use tokio::sync::watch::Receiver;

use crate::member::{starts_as_reader, Followed};
use crate::{background, until_it_succeeds, var, wait_until, Wait};

/// What this process will not have begun of `store`, where it starts so.
pub fn not_begun(store: &'static str, databases: &Databases) -> Option<Arc<NotBegun>> {
    let beside_a_silent_one = databases.several()
        && starts_as_reader() == Ok(true)
        && var(crate::record::URL_VAR).is_some();
    beside_a_silent_one.then(|| Arc::new(NotBegun::new(store)))
}

/// How one database stands as a reader starts, in its own words.
pub enum Stands {
    /// It answers, at the schema this binary serves, and is seeded in the
    /// ownership record.
    Seeded,
    /// It answers, and is not there yet.
    Unseeded(String),
    Silent(String),
    /// It answers, its schema newer than this binary understands.
    Ahead(String),
}

/// Waited for until each of `databases` databases that answers is at the
/// schema this binary serves and seeded in the ownership record, and at
/// least one is; `what` names them. One that is silent is not waited for,
/// nor one that falls silent meanwhile, given up on as a listing is. One that says its schema is newer
/// ends the start; one that says so later is not begun.
pub fn one_answers(
    what: &str,
    databases: u32,
    stands: impl Fn(u32) -> Stands,
) -> Result<(), String> {
    wait_until(what, || {
        let mut seeded = false;
        let (mut silent, mut unseeded) = (None, None);
        for d in 0..databases {
            let said = |failed: String| Some(format!("database {d}: {failed}"));
            match until(Deadline::after(LISTS_WITHIN), || stands(d)) {
                Stands::Seeded => seeded = true,
                Stands::Unseeded(failed) => unseeded = unseeded.or(said(failed)),
                Stands::Silent(failed) => silent = silent.or(said(failed)),
                Stands::Ahead(failed) => return Err(Wait::Refused(failed)),
            }
        }
        match unseeded.or(silent.filter(|_| !seeded)) {
            Some(failed) => Err(Wait::NotYet(failed)),
            None => Ok(()),
        }
    })
}

/// What is left begun of each database that answers ([`Followed::begin`]),
/// asked now and every five seconds until the serving ends. A loop of its own
/// beside the look's, at one pace: where the record last said each item is, is
/// enough for one whose database answers, so a look that fails, and waits
/// longer each time, holds up no begin, nor one that fails a look. The first
/// failure of a run of them is warned of.
pub fn begins_every_few_seconds(followed: &Arc<Followed>) {
    let followed = Arc::clone(followed);
    background(async move {
        let mut failing = false;
        loop {
            let beginning = Arc::clone(&followed);
            let begun = tokio::task::spawn_blocking(move || beginning.begin()).await;
            let begun = begun.unwrap_or_else(|failed| Err(failed.to_string()));
            const WHAT: &str = "what a reader has not begun could not be begun: tried again";
            match &begun {
                Err(failed) if failing => tracing::debug!(%failed, "{WHAT}"),
                Err(failed) => tracing::warn!(%failed, "{WHAT}"),
                Ok(()) => {}
            }
            failing = begun.is_err();
            Deadline::after(Duration::from_secs(5)).passed().await;
        }
    });
}

/// The heads of those of a store's databases that answer, asked now, and
/// what the rest are named for in the record's word on each item.
pub trait Heads:
    Fn(&BTreeMap<String, Option<u32>>) -> Result<Answered, NoneServes> + Send + Sync + 'static
{
}

impl<F> Heads for F where
    F: Fn(&BTreeMap<String, Option<u32>>) -> Result<Answered, NoneServes> + Send + Sync + 'static
{
}

/// Where the reader starts following from: the heads `to_begin` reads of
/// those of its databases that answer, waited for until one does, the rest's
/// items in `left`; `to_reconcile` is what it reads as it runs
/// ([`Followed::from_answering`]). `named` is the record's word on each item,
/// as `follow` last followed it: again before each attempt, since nothing
/// else does until the reader has started. `what` names the heads.
pub async fn followed(
    what: &str,
    follow: impl Fn() -> Result<(), String>,
    named: impl Fn() -> Option<BTreeMap<String, Option<u32>>> + Clone + Send + Sync + 'static,
    to_begin: impl Heads + Clone,
    to_reconcile: impl Heads + Clone,
    left: &Arc<NotBegun>,
) -> Arc<Followed> {
    const UNREAD: &str = "where its items are was not read yet";
    let begins = named.clone();
    let to_begin = move || to_begin(&begins().ok_or(UNREAD)?);
    let to_reconcile = move || to_reconcile(&named().ok_or(UNREAD)?);
    let mut made = None;
    let pause = Duration::from_secs(1);
    until_it_succeeds(what, pause, pause, || {
        let asked = tokio::task::block_in_place(|| {
            follow()?;
            Followed::from_answering(to_begin.clone(), to_reconcile.clone(), Arc::clone(left))
        });
        std::future::ready(asked.map(|followed| made = Some(followed)))
    })
    .await;
    made.expect("asked until it was made")
}

/// Where a reader of a store in one database starts following from: the
/// heads `read` reads of it, `what` naming them, waited for as its writer
/// waits for the same database ([`crate::wait_until_unless`]). Read once,
/// a database silent for as long as a change of its leader takes ended the
/// reader as it started, and Kubernetes started it again (PR 275's `ha`
/// upgrade run, 2026-12-28).
///
/// [`Wait::NotYet`] is asked again, the pod not ready and saying so;
/// [`Wait::Refused`] ends the start, in the words it always ended with.
/// None where `told` -- to stop ([`crate::stopping`]) -- says so first:
/// the reader listens for its signals from this wait on, so a stop is
/// heard here or nowhere until Kubernetes kills the pod. Blocking: on this
/// thread, off the runtime's.
pub fn first_heads<H>(
    what: &str,
    told: &Receiver<bool>,
    read: impl FnMut() -> Result<H, Wait>,
) -> Result<Option<H>, String> {
    first_heads_every(what, crate::WAIT_AGAIN_AFTER, told, read)
}

/// [`first_heads`], asked again after `every`: a parameter so its tests
/// need not wait as long.
fn first_heads_every<H>(
    what: &str,
    every: Duration,
    told: &Receiver<bool>,
    read: impl FnMut() -> Result<H, Wait>,
) -> Result<Option<H>, String> {
    crate::wait_within_unless(what, None, every, Some(told), read)
        .map_err(|failed| format!("{what} could not be read: {failed}"))
}

#[cfg(test)]
mod tests;
