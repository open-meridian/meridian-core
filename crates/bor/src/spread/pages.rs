//! A read of every account, answered a page at a time from each database
//! in turn (step 3d; section 6.4): what a page is filled with, and the
//! cursor naming the database it reached.

use crate::store::{Mark, OrdersPage, Page, Result, StoreError};

/// A page some read answers, filled from one database after another.
pub(super) trait Filled: Default {
    fn len(&self) -> usize;
    fn cursor(&self) -> &str;
    fn set_cursor(&mut self, cursor: String);
    fn take(&mut self, other: Self);
}

impl<T: Default> Filled for Page<T> {
    fn len(&self) -> usize {
        self.records.len()
    }
    fn cursor(&self) -> &str {
        &self.next_cursor
    }
    fn set_cursor(&mut self, cursor: String) {
        self.next_cursor = cursor;
    }
    fn take(&mut self, other: Self) {
        self.records.extend(other.records);
        merge_mark(&mut self.as_of, other.as_of);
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
    fn take(&mut self, other: Self) {
        self.orders.extend(other.orders);
        self.placements.extend(other.placements);
        self.executions.extend(other.executions);
        self.unplaced.extend(other.unplaced);
        merge_mark(&mut self.as_of, other.as_of);
    }
}

pub(super) fn merge_mark(into: &mut Mark, from: Mark) {
    for (partition, head) in from {
        let at = into.entry(partition).or_insert(head);
        *at = (*at).max(head);
    }
}

/// A fanned-out read's cursor: the database it reached and that database's
/// own cursor, `<d>:<cursor>`.
pub(super) fn split_cursor(cursor: &str) -> Result<(usize, String)> {
    if cursor.is_empty() {
        return Ok((0, String::new()));
    }
    let (d, rest) = cursor.split_once(':').ok_or_else(|| {
        StoreError::Invalid(format!("cursor {cursor:?} is no cursor this read gave"))
    })?;
    let d = d.parse().map_err(|_| {
        StoreError::Invalid(format!("cursor {cursor:?} is no cursor this read gave"))
    })?;
    Ok((d, rest.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fanned_cursor_names_its_database() {
        assert_eq!(split_cursor("").unwrap(), (0, String::new()));
        assert_eq!(split_cursor("1:abc:def").unwrap(), (1, "abc:def".into()));
        assert!(split_cursor("nope").is_err());
    }
}
