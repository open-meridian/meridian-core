//! A range's latest versions let go in each database it is not written in
//! (M2 4.2 step 5 and Abort; DL 2026-12-23, "The lake's latest rows",
//! amended): by the ownership record's word for where the range is, read
//! again under the lock its copy takes, as the book's are.

use std::collections::BTreeMap;

use meridian_changes::token::Token;

use super::*;

/// Where a range is written, as the record says it.
enum Written {
    /// No record is wired: the rows alone say it.
    Unwired,
    /// Not to be told now: its row `moving`, or none, or its range not
    /// open, or held unserved, in the database it names.
    Untold,
    /// Its row open, naming this database, where it is open, under this
    /// token.
    In(usize, Token),
}

/// The ranges found with nothing to let go in a database they are not
/// written in, by the record's token then: not looked for there again while
/// it stands and the mover's seat is the one it was. A copy is made by this
/// mover, which forgets the range, or by another, which took the seat.
#[derive(Default)]
pub(super) struct LetGone {
    seat: Option<Token>,
    ranges: BTreeMap<(usize, String), Token>,
}

impl Mover {
    /// The database `partition` is open in, by its row in the record, asked
    /// by the mover holding its seat.
    fn written_in(&self, partition: &str) -> Result<Written> {
        let Some((open, seated)) = &self.record else {
            return Ok(Written::Unwired);
        };
        Self::seated(seated).map_err(StoreError::Unavailable)?;
        let mut client = open()
            .map_err(|failed| StoreError::Unavailable(meridian_changes::seat::silent(&failed)))?;
        let item = Item {
            store: "lake".into(),
            item: partition.to_string(),
        };
        let row = assignment::now(&mut client, &item).map_err(StoreError::Unavailable)?;
        let named = row
            .filter(|row| row.moving_to.is_none())
            .and_then(|row| Some((row.database? as usize, row.token)));
        Ok(match named {
            Some((d, token)) if self.is_open(d, partition)? => Written::In(d, token),
            _ => Written::Untold,
        })
    }

    /// Whether `partition` is open and served in database `d`: once its
    /// move's target has opened, never while the open is owed, which is
    /// made from the source.
    fn is_open(&self, d: usize, partition: &str) -> Result<bool> {
        let Some(store) = self.stores.get(d) else {
            return Ok(false);
        };
        Ok(store.item_served(partition).is_ok()
            && store
                .range_tip(partition)?
                .is_some_and(|tip| !tip.let_go && !tip.closed))
    }

    /// `partition`'s latest versions let go in database `d`, its caller
    /// having read its row open elsewhere under `read`: only where the row
    /// still says so once no move is copying into `d` -- open, naming
    /// another database, under that token. A mover whose seat another took
    /// since reads there what the next mover did. The one let-go every
    /// caller with a record makes. Says how many went.
    fn let_go_in(&self, d: usize, partition: &str, read: Token) -> Result<Option<u64>> {
        // A test holds a let-go here, the record's row read and nothing let
        // go yet.
        meridian_changes::moves::points::reached("lake.copies.let-go", partition)
            .map_err(StoreError::Unavailable)?;
        self.stores[d].let_latest_go(partition, || {
            Ok(matches!(
                self.written_in(partition)?,
                Written::In(named, now) if named != d && now == read
            ))
        })
    }

    /// `store`'s number among the lake's databases.
    pub(super) fn number_of(&self, store: &Arc<PostgresStore>) -> usize {
        let found = self.stores.iter().position(|s| Arc::ptr_eq(s, store));
        found.expect("a database of this lake")
    }

    /// `partition`'s latest versions let go in `source`, which a finished
    /// move took it out of into `to`, `switched` the token the record's
    /// switch answered; where no record is wired, on the mover's word
    /// alone, and a later move's copy into `source` is not told from what
    /// this one left. Never an error: moved, whatever comes of this, and
    /// the sweep's where it is not made.
    pub(super) fn let_go_source(
        &self,
        source: &Arc<PostgresStore>,
        to: &Arc<PostgresStore>,
        partition: &str,
        switched: Option<Token>,
    ) {
        let (d, to) = (self.number_of(source), self.number_of(to));
        let gone = match switched {
            Some(token) => self.let_go_in(d, partition, token),
            None => source.let_latest_go(partition, || self.is_open(to, partition)),
        };
        said(partition, d, gone);
    }

    /// What a move from `source` that did not switch copied into `to` of
    /// `partition`'s latest versions let go there, its caller holding the
    /// one-at-a-time lock; left to the sweep where the record does not say
    /// yet where the range is.
    pub(super) fn let_go_aborted(
        &self,
        source: &Arc<PostgresStore>,
        to: &Arc<PostgresStore>,
        partition: &str,
    ) {
        let (from, d) = (self.number_of(source), self.number_of(to));
        self.copied(partition);
        let gone = match self.written_in(partition) {
            Ok(Written::Unwired) => to.let_latest_go(partition, || self.is_open(from, partition)),
            Ok(Written::In(written, token)) if written != d => self.let_go_in(d, partition, token),
            Ok(_) => Ok(None),
            Err(failed) => Err(failed),
        };
        said(partition, d, gone);
    }

    /// `partition` copied by this mover: looked for again in every database.
    pub(super) fn copied(&self, partition: &str) {
        let mut gone = self.let_gone.lock().expect("moves poisoned");
        gone.ranges.retain(|(_, range), _| range != partition);
    }

    /// Whether nothing was left to let go of `key`'s range in its database,
    /// found under `token`.
    fn is_let_gone(&self, key: &(usize, String), token: Token) -> bool {
        let gone = self.let_gone.lock().expect("moves poisoned");
        gone.ranges.get(key) == Some(&token)
    }

    fn found_let_gone(&self, key: (usize, String), token: Token) {
        let mut gone = self.let_gone.lock().expect("moves poisoned");
        gone.ranges.insert(key, token);
    }

    /// Each range of `listed`, the record's rows, let go in every database
    /// but the one its open row names: what a mover that stopped before it
    /// did left there. Its caller holds the one-at-a-time lock, so no
    /// database in `silent` is asked, and one that does not answer goes
    /// there: the next sweep looks in it again.
    pub(super) fn let_go_listed(&self, listed: &[assignment::ItemToken], silent: &mut Silent) {
        if self.stores.len() < 2 {
            return;
        }
        let Some(Ok(seat)) = self.record.as_ref().map(|(_, seated)| Self::seated(seated)) else {
            return;
        };
        {
            let mut gone = self.let_gone.lock().expect("moves poisoned");
            if gone.seat != Some(seat.seat) {
                *gone = LetGone {
                    seat: Some(seat.seat),
                    ..Default::default()
                };
            }
        }
        for held in listed {
            let (row, partition) = (&held.assigned, &held.item);
            let (None, Some(named)) = (row.moving_to, row.database) else {
                continue;
            };
            // Nothing is let go but beside its open row there.
            if silent.holds(named as usize) {
                continue;
            }
            for d in (0..self.stores.len()).filter(|d| *d != named as usize) {
                let key = (d, partition.clone());
                if silent.holds(d) || self.is_let_gone(&key, row.token) {
                    continue;
                }
                let gone = match self.stores[d].holds_latest(partition) {
                    Ok(false) => Ok(Some(0)),
                    // Its open owed still: that source is not asked for its
                    // lock, which one that does not answer holds up.
                    Ok(true) => match self.is_open(named as usize, partition) {
                        Ok(true) => silent.ask_record(|| self.let_go_in(d, partition, row.token)),
                        Ok(false) => Ok(None),
                        Err(failed) => {
                            silent.databases.insert(named as usize);
                            Err(failed)
                        }
                    },
                    Err(failed) => {
                        silent.databases.insert(d);
                        Err(failed)
                    }
                };
                if let Ok(Some(_)) = &gone {
                    self.found_let_gone(key, row.token);
                }
                said(partition, d, gone);
            }
        }
    }

    /// [`Self::let_go_listed`] where no record is wired: in each database
    /// whose row of a range is let go, where another's is open.
    pub(super) fn let_go_by_rows(&self) {
        if self.record.is_some() || self.stores.len() < 2 {
            return;
        }
        for (d, store) in self.stores.iter().enumerate() {
            let Ok(let_go) = store.let_go_ranges() else {
                continue;
            };
            for partition in let_go {
                let key = (d, partition.clone());
                if self.is_let_gone(&key, Token::default()) {
                    continue;
                }
                let gone = store.holds_latest(&partition).and_then(|holds| {
                    let named = (0..self.stores.len())
                        .filter(|other| holds && *other != d)
                        .find(|other| self.is_open(*other, &partition).unwrap_or(false));
                    let Some(named) = named else {
                        return Ok(None);
                    };
                    store.let_latest_go(&partition, || self.is_open(named, &partition))
                });
                if let Ok(Some(_)) = &gone {
                    self.found_let_gone(key, Token::default());
                }
                said(&partition, d, gone);
            }
        }
    }
}

/// A let-go's answer in the member's log.
fn said(partition: &str, database: usize, gone: Result<Option<u64>>) {
    match gone {
        Ok(Some(0)) | Ok(None) => {}
        Ok(Some(rows)) => tracing::info!(
            partition,
            database,
            rows,
            "a range written in another database: its latest versions here let go, its rows kept"
        ),
        Err(failed) => tracing::warn!(
            partition,
            database,
            %failed,
            "a range's latest versions in a database it is not written in are let go on the sweep"
        ),
    }
}
