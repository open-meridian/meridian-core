//! A captured store's follower checks: the snapshot a follower reloads from,
//! and whether what it built follows the log ([`Spec::snapshot`],
//! [`Spec::check_follows`], [`Spec::check_tables`]).

use super::*;

impl Spec {
    /// The partition's head and the tables' state, read in one snapshot:
    /// what a follower reloads before following from that head.
    pub fn snapshot(&self, client: &mut postgres::Client) -> Result<Snapshot, String> {
        crate::transaction::read(
            client,
            |e| e.to_string(),
            |tx| {
                let head: i64 = tx
                    .query_one(
                        &format!("SELECT sequence FROM {} WHERE partition = $1", self.head),
                        &[&self.partition],
                    )
                    .map_err(|e| e.to_string())?
                    .get(0);
                let state = self.state(&mut **tx).map_err(|e| e.to_string())?;
                let held = self.held(&mut **tx).map_err(|e| e.to_string())?;
                Ok((head as u64, state, held))
            },
        )
    }

    /// What every store's tests hold its log to (step 3a's done-when): a
    /// follower that reloaded the partition at `from` and is given the log
    /// after it, in any page split, builds the writer's state. Read in one
    /// snapshot: the tables, the head and every page of the log, the
    /// follower's state built from them and compared with the tables', page
    /// size by page size, with no hole in the sequence. Answers how many
    /// changes it followed.
    pub fn check_follows(
        &self,
        client: &mut postgres::Client,
        from: &Snapshot,
    ) -> Result<u64, String> {
        crate::transaction::read(
            client,
            |e| e.to_string(),
            |tx| {
                let keys = self.keys(&mut **tx).map_err(|e| e.to_string())?;
                // A captured table there at the reload and gone now is an error,
                // even an empty one, which the comparison below would pass over
                // (review-core-3c N7). One made since is not: a migration made it,
                // and each of its rows must then be in the log, which the
                // comparison checks. One missing at both is passed over: a store a
                // release before left, before the migration that makes it.
                let now = self.held(&mut **tx).map_err(|e| e.to_string())?;
                if let Some(gone) = from.2.difference(&now).next() {
                    return Err(format!(
                        "the captured table {gone} was there at {} and is gone",
                        from.0
                    ));
                }
                let held = self.state(&mut **tx).map_err(|e| e.to_string())?;
                // Each page read as `read` reads it, by key (in `read`'s own
                // transaction, there; in this snapshot, here).
                tx.batch_execute(BY_KEY).map_err(|e| e.to_string())?;
                let mut followed_changes = 0;
                for page in [1usize, 700, 4096, crate::PAGE_MOST] {
                    let mut followed = from.1.clone();
                    let mut changes = 0u64;
                    let mut last = from.0;
                    let mut holed = None;
                    let reached = crate::catch_up(
                        |after| self.read_by_key(&mut **tx, self.partition, after, page),
                        from.0,
                        |change| {
                            if change.sequence != last + 1 && holed.is_none() {
                                holed = Some(change.sequence);
                            }
                            last = change.sequence;
                            changes += 1;
                            self.apply(&keys, &mut followed, change);
                        },
                    )
                    .map_err(|e| e.to_string())?;
                    if let Some(at) = holed {
                        return Err(format!("the log has a hole before {at} (page {page})"));
                    }
                    if followed != held {
                        let missing: Vec<_> = held
                            .keys()
                            .filter(|k| !followed.contains_key(*k))
                            .take(3)
                            .collect();
                        let extra: Vec<_> = followed
                            .keys()
                            .filter(|k| !held.contains_key(*k))
                            .take(3)
                            .collect();
                        let differ: Vec<_> = held
                            .iter()
                            .filter(|(k, v)| followed.get(*k).is_some_and(|f| f != *v))
                            .map(|(k, _)| k)
                            .take(3)
                            .collect();
                        return Err(format!(
                            "page {page}: the follower's state at {reached} is not the tables': \
                     missing {missing:?}, extra {extra:?}, different {differ:?}"
                        ));
                    }
                    followed_changes = changes;
                }
                Ok(followed_changes)
            },
        )
    }

    /// The store's tables, each held to one list or the other: every table
    /// the schema holds whose name the store's tables share a prefix with,
    /// or that `also` names, captured or said why not.
    pub fn check_tables(&self, client: &mut postgres::Client, also: &[&str]) -> Result<(), String> {
        let named: Vec<String> = client
            .query(
                "SELECT table_name::text FROM information_schema.tables
                  WHERE table_schema = current_schema() AND table_type = 'BASE TABLE'",
                &[],
            )
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        let prefix = format!("{}_", self.prefix);
        for table in named {
            let ours = table.starts_with(&prefix)
                || table == self.prefix
                || also.contains(&table.as_str());
            // The log's own, and integrity at rest's beside it (step 3b):
            // its findings and its scrubs are the log's working records,
            // never the store's changes.
            let own = table == self.head
                || table == format!("{}_change", self.prefix)
                || table == format!("{}_integrity_finding", self.prefix)
                || table == format!("{}_scrub", self.prefix)
                || table.ends_with("_schema_migration");
            if !ours || own {
                continue;
            }
            let listed = self.tables.contains(&table.as_str())
                || self.not_captured.iter().any(|(name, _)| *name == table);
            if !listed {
                return Err(format!(
                    "{table} is neither captured in the change log nor said why not"
                ));
            }
        }
        Ok(())
    }
}
