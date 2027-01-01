//! A read of every account, answered a page at a time from each database
//! in turn (step 3d; section 6.4): what a page is filled with, and the
//! cursor naming the database it reached.

use std::collections::BTreeSet;

use meridian_domain::v1;

use crate::store::{Mark, OrdersPage, Page, Result, StoreError, CONTROL_PARTITION};

/// A page some read answers, filled from one database after another.
pub(super) trait Filled: Default {
    fn len(&self) -> usize;
    fn cursor(&self) -> &str;
    fn set_cursor(&mut self, cursor: String);
    fn as_of(&mut self) -> &mut Mark;
    fn take(&mut self, other: Self);
    /// The accounts its rows name, where a replica may answer it: none of an
    /// order's history, which replicas answer too and whose rows name none,
    /// nor of a page that is the primary's alone.
    fn accounts(&self) -> BTreeSet<&str> {
        BTreeSet::new()
    }
}

/// A row of a [`Page`], and the account it is of where [`Filled::accounts`]
/// asks for it.
pub(super) trait Row {
    fn account(&self) -> Option<&str> {
        None
    }
}

impl Row for v1::BookPosition {
    fn account(&self) -> Option<&str> {
        Some(&self.account_id)
    }
}

impl Row for v1::Break {}
impl Row for v1::AccountFigures {}
impl Row for v1::AccountAttributes {}
impl Row for v1::EntryMeta {}
impl Row for v1::Locate {}
impl Row for v1::TradingInstruction {}
impl Row for v1::Booking {}
impl Row for v1::Alert {}

impl<T: Default + Row> Filled for Page<T> {
    fn len(&self) -> usize {
        self.records.len()
    }
    fn cursor(&self) -> &str {
        &self.next_cursor
    }
    fn set_cursor(&mut self, cursor: String) {
        self.next_cursor = cursor;
    }
    fn as_of(&mut self) -> &mut Mark {
        &mut self.as_of
    }
    fn take(&mut self, other: Self) {
        self.records.extend(other.records);
        merge_mark(&mut self.as_of, other.as_of);
    }
    fn accounts(&self) -> BTreeSet<&str> {
        self.records.iter().filter_map(Row::account).collect()
    }
}

impl Filled for OrdersPage {
    fn len(&self) -> usize {
        self.orders.len() + self.placements.len() + self.executions.len() + self.unplaced.len()
    }
    fn cursor(&self) -> &str {
        &self.next_cursor
    }
    fn set_cursor(&mut self, cursor: String) {
        self.next_cursor = cursor;
    }
    fn as_of(&mut self) -> &mut Mark {
        &mut self.as_of
    }
    fn take(&mut self, other: Self) {
        self.orders.extend(other.orders);
        self.placements.extend(other.placements);
        self.executions.extend(other.executions);
        self.unplaced.extend(other.unplaced);
        merge_mark(&mut self.as_of, other.as_of);
    }
}

/// The heads `database` answered, without its `control` where it is not the
/// first's: its row there is a writer group's own epoch, with no record.
pub(super) fn without_its_control(database: u32, heads: &mut Mark) {
    if database != 0 {
        heads.remove(CONTROL_PARTITION);
    }
}

/// Each partition at the later of its two heads ([`Head::later`]): one let
/// go in every database a page came to is marked by the look the page began
/// with, in the end (`Look::marks`).
///
/// [`Head::later`]: meridian_bus::read_after::Head::later
fn merge_mark(into: &mut Mark, from: Mark) {
    for (partition, head) in from {
        let at = into.entry(partition).or_insert(head);
        *at = at.later(head);
    }
}

/// A fanned-out read's cursor: the database it reached, the record's
/// sequence its first page was read by, and that database's own cursor,
/// `<d>@<sequence>:<cursor>`. One with no sequence, as the release before
/// wrote it, is none this read gave.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Reached {
    pub database: usize,
    pub first_read_at: u64,
    pub within: String,
}

impl Reached {
    /// None of an empty cursor: a first page.
    pub(super) fn read(cursor: &str) -> Result<Option<Self>> {
        if cursor.is_empty() {
            return Ok(None);
        }
        let read = || {
            let (reached, within) = cursor.split_once(':')?;
            let (database, first_read_at) = reached.split_once('@')?;
            Some(Self {
                database: database.parse().ok()?,
                first_read_at: first_read_at.parse().ok()?,
                within: within.to_string(),
            })
        };
        read().map(Some).ok_or_else(|| {
            StoreError::Invalid(format!("cursor {cursor:?} is no cursor this read gave"))
        })
    }

    pub(super) fn cursor(database: usize, first_read_at: u64, within: &str) -> String {
        format!("{database}@{first_read_at}:{within}")
    }
}

#[cfg(test)]
mod tests {
    use meridian_bus::read_after::Head;

    use super::*;

    /// A partition's owner in one database and a copy let go in another: the
    /// owner's head, though the copy went further on in a tail the owner
    /// lost, and though the copy only points to it and says no token.
    #[test]
    fn a_partition_in_two_databases_is_marked_at_its_owners_head() {
        let at = |epoch, sequence| Head {
            generation: 1,
            epoch,
            sequence,
            ..Head::default()
        };
        let merged = |a: Head, b: Head| {
            let one = |head| Mark::from([("P0".to_string(), head)]);
            let mut into = one(a);
            merge_mark(&mut into, one(b));
            into["P0"]
        };
        let let_go = |head: Head| Head {
            let_go: true,
            ..head
        };
        for (copy, owner) in [
            (at(5, 100), at(6, 85)),
            (at(0, 85), at(6, 85)),
            (let_go(at(0, 90)), at(7, 85)),
        ] {
            assert_eq!(merged(copy, owner), owner);
            assert_eq!(merged(owner, copy), owner);
        }
        assert_eq!(merged(Head::from(7), Head::from(9)), Head::from(9));
    }

    #[test]
    fn a_fanned_cursor_names_its_database_and_what_its_first_page_was_read_by() {
        assert_eq!(Reached::read("").unwrap(), None);
        let reached = Reached {
            database: 1,
            first_read_at: 42,
            within: "abc:def".into(),
        };
        assert_eq!(Reached::cursor(1, 42, "abc:def"), "1@42:abc:def");
        assert_eq!(Reached::read("1@42:abc:def").unwrap(), Some(reached));
        // The release before's, its inner cursor beginning with a number too.
        for none in ["nope", "1:", "1:7:ACC-ONE", "1@:abc", "@4:abc"] {
            let refused = Reached::read(none).unwrap_err().to_string();
            assert!(refused.contains("is no cursor this read gave"), "{refused}");
        }
    }
}
