//! A database per writer group (step 3d; spec/a-deployment-scales-out-and-
//! fails-over-by-configuration section 6.4, ruled 2026-11-10):
//! `lake.databases` and `bor.databases` databases, writer group `g` writing
//! to database `g mod count`.
//!
//! - **Database 0** is the store's home: its `control` partition and its
//!   assignments. Database 0 keeps today's URL variable
//!   (`MERIDIAN_<STORE>_DATABASE_URL`); database `d` past it is read from
//!   `MERIDIAN_<STORE>_DATABASE_URL_<d>`, and its record-read replica from
//!   `MERIDIAN_<STORE>_READ_DATABASE_URL_<d>` (approved 2026-11-14).
//! - **Writes** go to the writer group's own database alone; **reads**
//!   across databases fan out and merge in the reader.
//! - **The lowest group of each database leads it**: group `d` for database
//!   `d`. It follows that database's timeline and raises every epoch there,
//!   as group 0 does database 0's (section 3).
//!
//! With one database, the default, nothing here changes anything.

use std::collections::BTreeMap;

use crate::groups::Groups;

/// The words a takeover is refused with where one of its databases was not
/// raised (M2 4.1 step 2, E3, 6.2; T11): `store`'s database `database`,
/// named, and why, never said to be silent -- it may have answered with a
/// refusal. Its items are not served by this member.
pub fn not_raised(store: &str, database: u32, why: &str) -> String {
    format!(
        "{store} database {database} was not raised by the takeover, and nothing of it is \
         served until it is: {why}"
    )
}

/// A take's databases that did not answer its raise (M2 4.1 step 2, E3;
/// T11), kept by a member that serves the others' items: each with why,
/// and the take to raise it with again. An act refused for one of its
/// items raises it again ([`Unraised::take`]); once that commits, its items
/// are served (E4's completion, under the same seat).
#[derive(Debug, Default)]
pub struct Unraised {
    kept: std::sync::Mutex<Option<(crate::TookOver, BTreeMap<u32, String>)>>,
}

impl Unraised {
    fn kept(&self) -> std::sync::MutexGuard<'_, Option<(crate::TookOver, BTreeMap<u32, String>)>> {
        self.kept.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Keep `by`'s `silent` databases, each with why ([`not_raised`]'s
    /// words), replacing what was kept before. Answers each item the record
    /// names in one of them, with the words an act needing it is refused
    /// with ([`crate::not_served`]): what each writer holds unserved.
    pub fn keep(
        &self,
        by: &crate::TookOver,
        silent: BTreeMap<u32, String>,
    ) -> BTreeMap<String, String> {
        let unserved = by
            .items
            .iter()
            .filter_map(|held| {
                let why = silent.get(&held.assigned.database?)?;
                Some((held.item.clone(), crate::not_served(&held.item, why)))
            })
            .collect();
        *self.kept() = (!silent.is_empty()).then(|| (by.clone(), silent));
        unserved
    }

    /// The take and the databases still to raise; none where every one
    /// answered.
    pub fn take(&self) -> Option<(crate::TookOver, Vec<u32>)> {
        self.kept()
            .as_ref()
            .map(|(by, silent)| (by.clone(), silent.keys().copied().collect()))
    }

    /// `database` answered `by`'s raise at last: the items the record names
    /// there, each with the words [`Unraised::keep`] had it held with, which
    /// hold it no more ([`crate::Fence::serve_held_for`]). None where it was
    /// not kept for `by`.
    pub fn answered(&self, by: &crate::TookOver, database: u32) -> BTreeMap<String, String> {
        let mut kept = self.kept();
        let Some((held, silent)) = kept.as_mut() else {
            return BTreeMap::new();
        };
        if held != by {
            return BTreeMap::new();
        }
        let Some(why) = silent.remove(&database) else {
            return BTreeMap::new();
        };
        let items = held
            .items
            .iter()
            .filter(|item| item.assigned.database == Some(database))
            .map(|item| (item.item.clone(), crate::not_served(&item.item, &why)))
            .collect();
        if silent.is_empty() {
            *kept = None;
        }
        items
    }
}

/// `raise` run in each of `databases` at once, one thread each, and each
/// one's answer in the order given (M2 4.1 step 2: "one transaction per
/// database, in parallel"): a silent database holds up its own answer, not
/// the others' raises.
pub fn in_parallel<T, E, F>(databases: &[u32], raise: F) -> Vec<(u32, Result<T, E>)>
where
    T: Send,
    E: Send,
    F: Fn(u32) -> Result<T, E> + Sync,
{
    std::thread::scope(|scope| {
        let raise = &raise;
        let running: Vec<_> = databases
            .iter()
            .map(|d| (*d, scope.spawn(move || raise(*d))))
            .collect();
        running
            .into_iter()
            .map(|(d, raising)| {
                let answered = match raising.join() {
                    Ok(answered) => answered,
                    Err(panicked) => std::panic::resume_unwind(panicked),
                };
                (d, answered)
            })
            .collect()
    })
}

/// Refuses a start whose configured counts cannot be served, naming both:
/// `store`'s `databases` more than its writer `groups` (each database is
/// led by the group of its number, so one past the last has no writer; DL
/// 2026-12-24 00:14, D), or several with no ownership record, which
/// `record_var` would name: the record alone says which database holds an
/// item, and no database is asked in its place (Batch n, point 2).
pub fn refuse_unserved(
    store: &str,
    databases: u32,
    groups: u32,
    record_var: &str,
    recorded: bool,
) -> Result<(), String> {
    let (name, counted) = (count_var(store), crate::groups::COUNT_VAR);
    if databases > groups {
        return Err(format!(
            "{name} is {databases} and {counted} is {groups}: a store has no more databases \
             than writer groups"
        ));
    }
    if databases > 1 && !recorded {
        return Err(format!(
            "{name} is {databases} and {record_var} names no ownership record: a store of \
             several databases is read and written by it"
        ));
    }
    Ok(())
}

/// The most databases a store takes: never more than its writer groups
/// ([`refuse_unserved`]).
pub const MOST: u32 = crate::groups::MOST;

/// A store's count of databases and its member's URL for each, database 0
/// first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Databases {
    urls: Vec<String>,
}

/// The count's variable for `store` (`lake` or `bor`): `MERIDIAN_LAKE_DATABASES`,
/// `MERIDIAN_BOR_DATABASES` (approved 2026-11-14, by the ruled pattern).
pub fn count_var(store: &str) -> String {
    format!("MERIDIAN_{}_DATABASES", store.to_ascii_uppercase())
}

/// `store`'s count of databases as the chart sets it ([`count_var`]), 1
/// where unset; refused where it is no count from 1 to [`MOST`].
pub fn count_from_env(store: &str) -> Result<u32, String> {
    let name = count_var(store);
    let count = match std::env::var(&name) {
        Err(_) => 1,
        Ok(said) if said.trim().is_empty() => 1,
        Ok(said) => said
            .trim()
            .parse::<u32>()
            .map_err(|_| format!("{name} is {said:?}; a whole number of databases"))?,
    };
    if count == 0 || count > MOST {
        return Err(format!("{name} is {count}; from 1 to {MOST}"));
    }
    Ok(count)
}

/// Database `d`'s URL variable for `store`: today's for database 0,
/// `MERIDIAN_<STORE>_DATABASE_URL_<d>` past it.
pub fn url_var(store: &str, d: u32) -> String {
    let store = store.to_ascii_uppercase();
    if d == 0 {
        format!("MERIDIAN_{store}_DATABASE_URL")
    } else {
        format!("MERIDIAN_{store}_DATABASE_URL_{d}")
    }
}

/// Database `d`'s record-read replica's URL variable for `store`.
pub fn read_url_var(store: &str, d: u32) -> String {
    let store = store.to_ascii_uppercase();
    if d == 0 {
        format!("MERIDIAN_{store}_READ_DATABASE_URL")
    } else {
        format!("MERIDIAN_{store}_READ_DATABASE_URL_{d}")
    }
}

impl Databases {
    /// One database, at `url`: the default.
    pub fn one(url: impl Into<String>) -> Self {
        Self {
            urls: vec![url.into()],
        }
    }

    /// The databases at `urls`, database 0 first; refused where there are
    /// none or more than [`MOST`].
    pub fn new(urls: Vec<String>) -> Result<Self, String> {
        if urls.is_empty() || urls.len() > MOST as usize {
            return Err(format!(
                "a store's databases are {}; from 1 to {MOST}",
                urls.len()
            ));
        }
        Ok(Self { urls })
    }

    /// From what the chart sets for `store`: its count ([`count_var`], 1
    /// where unset) and each database's URL, database 0's `database_0`
    /// (already read) and each past it its own variable, refused where one
    /// is missing.
    pub fn from_env(store: &str, database_0: &str) -> Result<Self, String> {
        let (name, count) = (count_var(store), count_from_env(store)?);
        let mut urls = vec![database_0.to_string()];
        for d in 1..count {
            let var = url_var(store, d);
            match std::env::var(&var) {
                Ok(url) if !url.trim().is_empty() => urls.push(url),
                _ => {
                    return Err(format!(
                    "{name} is {count}, and {var} names no database: database {d}'s URL is missing"
                ))
                }
            }
        }
        Self::new(urls)
    }

    /// The store's count of databases.
    pub fn count(&self) -> u32 {
        self.urls.len() as u32
    }

    /// Whether the store has more than one.
    pub fn several(&self) -> bool {
        self.urls.len() > 1
    }

    /// Each database's URL, database 0 first.
    pub fn urls(&self) -> &[String] {
        &self.urls
    }

    /// The database writer group `group` writes to: `group mod count`.
    pub fn of_group(&self, group: u32) -> u32 {
        of_group(group, self.count())
    }

    /// The database holding `partition` with `groups`' count of writer
    /// groups: its owner's.
    pub fn of_partition(&self, groups: &Groups, partition: &str) -> u32 {
        self.of_group(groups.owner(partition))
    }
}

/// The database writer group `group` writes to, of `count`.
pub fn of_group(group: u32, count: u32) -> u32 {
    if count <= 1 {
        0
    } else {
        group % count
    }
}

/// Whether writer group `group` leads its database of `count`: the lowest
/// group writing to it, which follows its timeline and raises every epoch
/// there (group 0 for database 0).
pub fn leads(group: u32, count: u32) -> bool {
    group < count.max(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_writes_to_its_number_modulo_the_count_and_the_lowest_leads() {
        assert_eq!(of_group(0, 1), 0);
        assert_eq!(of_group(3, 1), 0);
        assert_eq!(of_group(3, 2), 1);
        assert_eq!(of_group(2, 2), 0);
        assert!(leads(0, 1) && !leads(1, 1));
        assert!(leads(1, 2) && !leads(3, 2));
    }

    #[test]
    fn a_start_is_refused_with_more_databases_than_groups_or_several_and_no_record() {
        let refused = |databases, groups, recorded| {
            refuse_unserved("lake", databases, groups, "THE_RECORD", recorded).err()
        };
        assert_eq!(refused(1, 1, false), None);
        assert_eq!(refused(1, 3, false), None);
        assert_eq!(refused(2, 2, true), None);
        let more = refused(3, 2, true).unwrap();
        assert!(
            more.contains("MERIDIAN_LAKE_DATABASES is 3")
                && more.contains("MERIDIAN_WRITER_GROUPS is 2")
        );
        let unrecorded = refused(2, 2, false).unwrap();
        assert!(
            unrecorded.contains("MERIDIAN_LAKE_DATABASES is 2")
                && unrecorded.contains("THE_RECORD")
        );
    }

    #[test]
    fn database_zero_keeps_its_variable_and_each_past_it_has_its_own() {
        assert_eq!(url_var("lake", 0), "MERIDIAN_LAKE_DATABASE_URL");
        assert_eq!(url_var("bor", 1), "MERIDIAN_BOR_DATABASE_URL_1");
        assert_eq!(read_url_var("lake", 0), "MERIDIAN_LAKE_READ_DATABASE_URL");
        assert_eq!(read_url_var("lake", 2), "MERIDIAN_LAKE_READ_DATABASE_URL_2");
        assert_eq!(count_var("bor"), "MERIDIAN_BOR_DATABASES");
        assert!(Databases::new(Vec::new()).is_err());
        assert_eq!(Databases::one("u").count(), 1);
    }
}
