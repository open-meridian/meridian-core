//! The records an instrument record became, one replacement after another.
//!
//! An alias says which record replaced one, at the time it did, and is never
//! rewritten: the record that stays can itself be replaced later, and what
//! was recorded under the first is then two aliases away. Nothing outside
//! this file walks from one alias to the next.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// How many replacements in turn are followed.
const STEPS: usize = 64;

/// `record`, then each one it became, in turn: once round where they ring.
fn followed<'a>(aliases: &'a BTreeMap<String, String>, record: &'a str) -> Vec<&'a str> {
    let mut way = vec![record];
    while way.len() <= STEPS {
        match aliases.get(way[way.len() - 1]) {
            Some(stays) if !way.contains(&stays.as_str()) => way.push(stays),
            _ => break,
        }
    }
    way
}

/// Whether two subjects name one record: replaced by, or merged into, one
/// another or one that stays. A record is replaced by one other, so two that
/// meet stay as the same.
pub(crate) fn same_record(aliases: &BTreeMap<String, String>, was: &str, is: &str) -> bool {
    let of_was = followed(aliases, was);
    let of_is = followed(aliases, is);
    of_is.iter().any(|at| of_was.contains(at))
}

/// Whether a read by `stays` answers what was recorded under `replaced`.
pub(crate) fn leads_to(aliases: &BTreeMap<String, String>, replaced: &str, stays: &str) -> bool {
    followed(aliases, replaced).contains(&stays)
}

/// The records a read asks for, with every one that became one of them
/// (W10.8), and the one each row is answered under.
#[derive(Debug, Default)]
pub struct Asked {
    subjects: Vec<String>,
    /// Each record answered under another, and that one.
    under: BTreeMap<String, String>,
}

impl Asked {
    /// Of a read of `subjects`: one pass over `aliases`, however many are
    /// asked, and a second only where one of them did replace another.
    pub(crate) fn of(subjects: Vec<String>, aliases: &BTreeMap<String, String>) -> Asked {
        let asked: HashSet<&str> = subjects.iter().map(String::as_str).collect();
        if !aliases.values().any(|stays| asked.contains(stays.as_str())) {
            let under = BTreeMap::new();
            return Asked { subjects, under };
        }
        let mut became: HashMap<&str, Vec<&str>> = HashMap::new();
        for (replaced, stays) in aliases {
            became.entry(stays).or_default().push(replaced);
        }
        let mut found: BTreeSet<&str> = asked.iter().copied().collect();
        let mut reached: Vec<&str> = found.iter().copied().collect();
        for _ in 0..STEPS {
            let before = reached.iter().filter_map(|at| became.get(at)).flatten();
            reached = before.copied().filter(|at| found.insert(at)).collect();
            if reached.is_empty() {
                break;
            }
        }
        // The farthest asked: a record asked beside the one it became is
        // answered under that one, once.
        let under = found.iter().filter_map(|record| {
            let way = followed(aliases, record);
            let last = way.into_iter().rev().find(|at| asked.contains(at))?;
            (last != *record).then(|| (record.to_string(), last.to_string()))
        });
        let under = under.collect();
        Asked { subjects, under }
    }

    /// Every record to read: those asked, then those that became them.
    pub(crate) fn records(&self) -> Vec<String> {
        let asked: HashSet<&String> = self.subjects.iter().collect();
        let became = self.under.keys().filter(|record| !asked.contains(record));
        self.subjects.iter().chain(became).cloned().collect()
    }

    /// The record a row recorded under `record` is answered under.
    pub(crate) fn under<'a>(&'a self, record: &'a str) -> &'a str {
        self.under.get(record).map_or(record, String::as_str)
    }
}
