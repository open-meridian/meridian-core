//! The book's side of a reader's start beside a silent database
//! ([`meridian_member::starting`]): what its stores answer.

use std::sync::Arc;

use meridian_bor::store::StoreError;
use meridian_bor::PostgresStore;
use meridian_changes::not_begun::NotBegun;
use meridian_member::member::Followed;
use meridian_member::starting::{self, Stands};

/// [`starting::one_answers`], of `stores`.
pub fn one_answers(stores: &[Arc<PostgresStore>]) -> Result<(), String> {
    let what = "each of the book's databases that answers";
    starting::one_answers(what, stores.len() as u32, |d| {
        let store = &stores[d as usize];
        if let Err(failed) = store.answers_at_all() {
            return Stands::Silent(failed.to_string());
        }
        match store.seeded() {
            Ok(_) => Stands::Seeded,
            Err(failed @ StoreError::SchemaAhead(_)) => Stands::Ahead(failed.to_string()),
            Err(failed) => Stands::Unseeded(failed.to_string()),
        }
    })
}

/// [`starting::followed`], of `stores`.
pub async fn followed(stores: &[Arc<PostgresStore>], left: &Arc<NotBegun>) -> Arc<Followed> {
    let what = "the heads of the book's databases that answer";
    let first = Arc::clone(&stores[0]);
    let follow = || stores[0].look_out_of_reach();
    let (starting, running) = (stores.to_vec(), stores.to_vec());
    let named = move || first.named_in_record();
    let to_begin = move |named: &_| PostgresStore::heads_to_begin(&starting, named);
    let to_reconcile = move |named: &_| PostgresStore::heads_to_reconcile(&running, named);
    starting::followed(what, follow, named, to_begin, to_reconcile, left).await
}
