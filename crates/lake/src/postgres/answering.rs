//! What a reader of the lake in several databases reads of those that
//! answer (M2 6.2: with one silent, the items in the others are served):
//! its stores made without waiting for one that does not, and each asked
//! for its heads only as a start asks one.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use meridian_changes::answering::Sessions;
use meridian_changes::not_begun::{self, Answered};

use super::PostgresStore;
use crate::store::{Result, Store, StoreError};

impl PostgresStore {
    /// [`Self::connect`], whether its database answers or not: each session
    /// is asked for as it is wanted, and refused by the database's name
    /// while there is none.
    pub fn connect_without_waiting(url: &str, pool_size: u32) -> Result<Self> {
        Self::over(url, pool_size, Sessions::without_waiting)
    }

    /// The heads of those of `databases`, by number, that answer now, and
    /// what `named` -- the record's word on each item -- is left to begin of
    /// the rest. Refused where none answers.
    pub fn heads_answering(
        databases: &[Arc<Self>],
        named: &BTreeMap<String, Option<u32>>,
    ) -> std::result::Result<Answered, String> {
        not_begun::heads_answering(named, databases.len() as u32, |d| {
            let heads = databases[d as usize].heads_to_serve();
            heads.map_err(|failed| failed.to_string())
        })
    }

    /// Its heads, where it is at the schema this binary serves and its
    /// migrate has stamped it: until then the record may lack its items, and
    /// one it lacks would be answered as never begun (M2 2.5 rule 1).
    fn heads_to_serve(&self) -> Result<HashMap<String, u64>> {
        self.verify()?;
        if !self.stamped()? {
            return Err(StoreError::Unavailable(
                "it is not seeded in the ownership record yet".into(),
            ));
        }
        Ok(self.heads()?.into_iter().collect())
    }
}
