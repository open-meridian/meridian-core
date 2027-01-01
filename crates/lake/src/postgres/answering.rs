//! What a reader of the lake in several databases reads of those that
//! answer (M2 6.2: with one silent, the items in the others are served):
//! its stores made without waiting for one that does not, and each asked
//! for its heads only as a start asks one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use meridian_bus::read_after::Head;
use meridian_changes::answering::{NoSession, Sessions};
use meridian_changes::moves::LET_GO;
use meridian_changes::not_begun::{self, Answered, NoneServes, Withheld};

use super::{PostgresStore, Standing};
use crate::migrations;
use crate::store::{Result, StoreError};

/// A range's head as a row of it says it, under no token.
fn head_of(sequence: u64, let_go: bool) -> Head {
    Head {
        let_go,
        ..sequence.into()
    }
}

impl Standing {
    /// Its head, as [`PostgresStore::heads_to_merge`] says one.
    pub(crate) fn head_to_merge(&self) -> Head {
        head_of(self.head, !self.written)
    }
}

const UNSEEDED: &str = "it is not seeded in the ownership record yet";

impl PostgresStore {
    /// [`Self::connect`], whether its database answers or not: each session
    /// is asked for as it is wanted, and refused by the database's name
    /// while there is none.
    pub fn connect_without_waiting(url: &str, pool_size: u32) -> Result<Self> {
        Self::over(url, pool_size, Sessions::without_waiting)
    }

    /// The heads of those of `databases`, by number, a reader starts from
    /// or begins what is left from: that answer now, each [`Self::seeded`].
    /// `named` is the record's word on each item, what the rest are left
    /// to begin by. Refused where none answers so.
    pub fn heads_to_begin(
        databases: &[Arc<Self>],
        named: &BTreeMap<String, Option<u32>>,
    ) -> std::result::Result<Answered, NoneServes> {
        Self::heads_answering(databases, named, Self::heads_to_serve)
    }

    /// The heads a running reader reconciles with: [`Self::heads_to_begin`],
    /// of each that answers, whatever its schema and stamp. An upgrade
    /// migrates it while the reader runs, and a schema newer than this
    /// binary refuses a start and no more (M2 2.5).
    pub fn heads_to_reconcile(
        databases: &[Arc<Self>],
        named: &BTreeMap<String, Option<u32>>,
    ) -> std::result::Result<Answered, NoneServes> {
        Self::heads_answering(databases, named, |store| {
            let heads = store.heads_to_merge();
            heads.map_err(|failed| failed.to_string().into())
        })
    }

    fn heads_answering(
        databases: &[Arc<Self>],
        named: &BTreeMap<String, Option<u32>>,
        ask: impl Fn(&Self) -> std::result::Result<HashMap<String, Head>, Withheld> + Sync,
    ) -> std::result::Result<Answered, NoneServes> {
        not_begun::heads_answering(named, databases.len() as u32, |d| {
            ask(&databases[d as usize])
        })
    }

    /// Each range's head here and whether its row is let go, what
    /// [`Head::over`] merges several databases' by. Under no token: a lake
    /// reader is held to sequences alone.
    pub(crate) fn heads_to_merge(&self) -> Result<HashMap<String, Head>> {
        let held = self.listed(|conn| {
            let asked = "SELECT dataset, head, state FROM lake_partition";
            conn.query(asked, &[]).map_err(unavailable)
        })?;
        Ok(held
            .iter()
            .map(|row| {
                let let_go = row.get::<_, &str>(2) == LET_GO;
                (row.get(0), head_of(row.get::<_, i64>(1) as u64, let_go))
            })
            .collect())
    }

    /// Whether its database answers at all, whatever it holds.
    pub fn answers(&self) -> Result<()> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        conn.simple_query("SELECT 1").map_err(unavailable)?;
        Ok(())
    }

    /// `control`'s head here, where the database is at the schema this
    /// binary serves and its migrate has stamped it: until then the record
    /// may lack its items, and one it lacks would be answered as never begun
    /// (M2 2.5 rule 1).
    pub fn seeded(&self) -> Result<u64> {
        self.verify()?;
        let head = self.control_stamped()?;
        head.ok_or_else(|| StoreError::Unavailable(UNSEEDED.into()))
    }

    /// Its heads, where it is [`Self::seeded`]. `control`'s among them, read
    /// first: a reader begun from it reads what was committed since.
    fn heads_to_serve(&self) -> std::result::Result<HashMap<String, Head>, Withheld> {
        let silent = |failed: StoreError| Withheld::Silent(failed.to_string());
        let applied = self.applied().map_err(silent)?;
        // Newer, older or none: it answered, and waiting is not what it needs.
        migrations::verify(applied).map_err(|failed| Withheld::Refused(failed.to_string()))?;
        let head = self.control_stamped().map_err(silent)?;
        let head = head.ok_or_else(|| Withheld::Refused(UNSEEDED.into()))?;
        let mut heads = self.heads_to_merge().map_err(silent)?;
        heads.insert(meridian_changes::CONTROL.to_string(), head.into());
        Ok(heads)
    }

    /// `control`'s head here, or none until the migrate has stamped it
    /// ([`Self::stamped`]).
    pub(super) fn control_stamped(&self) -> Result<Option<u64>> {
        let mut conn = self.pool.get().map_err(unavailable)?;
        let head = conn
            .query_one(
                "SELECT sequence, generation FROM lake_change_head WHERE partition = 'control'",
                &[],
            )
            .map_err(unavailable)?;
        let stamped = head.get::<_, i32>(1) > 0;
        Ok(stamped.then(|| head.get::<_, i64>(0).max(0) as u64))
    }
}

/// A failure of a session, or of an ask on one, as the lake refuses it: for
/// load where none was free for its request in time (M3 4.5, check 3).
pub(super) fn unavailable(failed: impl std::error::Error + 'static) -> StoreError {
    let refused: &(dyn std::error::Error + 'static) = &failed;
    if let Some(NoSession::NoneFree(why)) = refused.downcast_ref() {
        return StoreError::Overloaded(why.clone());
    }
    // With each cause, because this driver's own message for most failures
    // is the words "db error" and everything useful is one level down; and
    // its SQLSTATE, so a query cancelled at the serving session's
    // statement_timeout is answered with this component's own refusal for
    // load (the resilience spec's section 10a).
    StoreError::Unavailable(meridian_changes::serving::described(&failed))
}
