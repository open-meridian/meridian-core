//! The four reads (W9.10 to W9.12, W9.14), the parts every store shares: the
//! order records are paged in, their cursors, what a read since a watermark
//! and a read by business date answer.
//!
//! Every read answers within the reader's scope, and an empty scope is
//! nothing (W4.11). Records are paged in key order -- account, then the
//! record's own key -- and a cursor is the whole key of a page's last record,
//! each part prefixed with its length, so no identifier's own characters can
//! be read as a separator. Each page answers the watermark it was read at.

use meridian_domain::v1::{AccountAttributes, AccountFigures, BookPosition, Break, JournalRef};

use crate::book::agreement_key;
use crate::store::{FiguresRead, Mark, Page, PositionsRead, Result, Store, StoreError};

fn prefixed(parts: &[&str]) -> String {
    parts
        .iter()
        .map(|part| format!("{}:{part}", part.len()))
        .collect()
}

/// A cursor read back into its parts, or refused: one this store did not
/// write would start the page somewhere nobody asked for.
pub fn parts(cursor: &str, count: usize) -> Result<Vec<String>> {
    let unreadable = || StoreError::UnreadableCursor(cursor.to_string());
    let mut rest = cursor;
    let mut out = Vec::new();
    for _ in 0..count {
        let (length, after) = rest.split_once(':').ok_or_else(unreadable)?;
        let length: usize = length.parse().map_err(|_| unreadable())?;
        out.push(after.get(..length).ok_or_else(unreadable)?.to_string());
        rest = after.get(length..).ok_or_else(unreadable)?;
    }
    if !rest.is_empty() {
        return Err(unreadable());
    }
    Ok(out)
}

/// A position's key: account, instrument, side and, from contract v22, its
/// sleeve.
pub fn position_key(record: &BookPosition) -> (String, String, i32, String) {
    (
        record.account_id.clone(),
        record.instrument_id.clone(),
        record.side,
        record.sleeve.clone(),
    )
}

pub fn position_cursor(record: &BookPosition) -> String {
    prefixed(&[
        &record.account_id,
        &record.instrument_id,
        &record.side.to_string(),
        &record.sleeve,
    ])
}

/// A cursor read back: four parts from contract v22, three from before
/// (the sleeve then empty).
pub fn from_position_cursor(cursor: &str) -> Result<(String, String, i32, String)> {
    let held = parts(cursor, 4).or_else(|_| {
        parts(cursor, 3).map(|mut held| {
            held.push(String::new());
            held
        })
    })?;
    let side = held[2]
        .parse()
        .map_err(|_| StoreError::UnreadableCursor(cursor.to_string()))?;
    Ok((held[0].clone(), held[1].clone(), side, held[3].clone()))
}

pub fn break_cursor(record: &Break) -> String {
    prefixed(&[&record.account_id, &record.break_id])
}

pub fn figures_key(record: &AccountFigures) -> (String, String, String) {
    (
        record.account_id.clone(),
        agreement_key(record.agreement.as_ref()),
        record.business_date.clone(),
    )
}

pub fn figures_cursor(record: &AccountFigures) -> String {
    let (account, agreement, date) = figures_key(record);
    prefixed(&[&account, &agreement, &date])
}

pub fn attributes_cursor(record: &AccountAttributes) -> String {
    prefixed(&[&record.account_id])
}

/// Whether a record's last change is above the watermark a read is since: a
/// partition the watermark does not name is read from its start.
// INTERIM(v33): a `since` is compared by its sequences alone, so after a failover or a restore that lost a tail, one taken before it leaves out the records written at the sequences taken again, and nothing says so; until a caller sends its token and an older one reads the partition from its start
pub fn above(last_change: Option<&JournalRef>, since: &Mark) -> bool {
    let Some(change) = last_change else {
        return false;
    };
    change.sequence > since.get(&change.partition).map_or(0, |at| at.sequence)
}

/// A page of records already in key order and within the read: the first
/// `limit`, and the cursor of the last when more follow.
// INTERIM(v33): a cursor carries a record's key and no head, so a page made after a restore, or after a takeover that lost records, is answered from the record as it then is and may repeat a row or leave one out; the token in its watermark, another than the first page's, is all that says so; until a cursor carries the token it was read under
pub fn paged<T>(
    records: Vec<T>,
    limit: usize,
    cursor_of: impl Fn(&T) -> String,
    as_of: Mark,
) -> Page<T> {
    let more = records.len() > limit;
    let mut records = records;
    records.truncate(limit);
    let next_cursor = if more {
        records.last().map(&cursor_of).unwrap_or_default()
    } else {
        String::new()
    };
    Page {
        records,
        next_cursor,
        as_of,
    }
}

/// What a replayed read answers as of: `at` where it names one, its sequences
/// alone, since the token it names is the asker's word and not this record's;
/// else the heads, read before what is replayed.
// INTERIM(v33): analytics names an `at` by its sequences and no token, so after a restore, or a takeover that lost a tail, a past book asked for at one is answered from the records written at the sequences taken again, as if it were the book of then; until it names the token and an older one is refused
fn as_of(store: &dyn Store, at: Option<&Mark>) -> Result<Mark> {
    let heads = store.heads()?;
    let Some(at) = at else { return Ok(heads) };
    let sequences = at.iter().map(|(p, at)| (p.clone(), at.sequence.into()));
    Ok(sequences.collect())
}

/// W9.10 by replay (Q22): the positions at the end of a business date as
/// known at a watermark, or now, from the journal, since no dated projection
/// exists in step 4. A re-run at the same watermark reproduces it.
pub fn positions_as_of(store: &dyn Store, read: &PositionsRead) -> Result<Page<BookPosition>> {
    let as_of = as_of(store, read.at.as_ref())?;
    let until = (!read.business_date.is_empty()).then_some(read.business_date.as_str());
    let after = if read.cursor.is_empty() {
        None
    } else {
        Some(from_position_cursor(&read.cursor)?)
    };
    // An account at a time, in the key's order -- its first part is the
    // account -- from the cursor's on, until the page and one more are held
    // (stage M; the store memory audit of 2026-11-09, item 7): one book
    // replayed at a time and a page's records kept, never every account's.
    let mut records = Vec::new();
    for account in accounts_from(
        replayed_accounts(store, &read.scope, &read.account_id)?,
        after.as_ref().map(|after| after.0.as_str()),
    ) {
        if records.len() > read.limit {
            break;
        }
        // From the latest snapshot holding nothing later (contract v25).
        let book = store.book_as_of(&account, &as_of, until)?;
        let mut held = Vec::new();
        for position in book.positions.values() {
            if position.removed {
                continue;
            }
            let record = position.record(&account)?;
            if after
                .as_ref()
                .is_some_and(|after| position_key(&record) <= *after)
            {
                continue;
            }
            held.push(record);
        }
        held.sort_by_key(position_key);
        records.extend(held);
    }
    records.truncate(read.limit + 1);
    Ok(paged(records, read.limit, position_cursor, as_of))
}

/// W9.12 at a watermark: each agreement's figures as they stood then.
pub fn figures_as_of(store: &dyn Store, read: &FiguresRead) -> Result<Page<AccountFigures>> {
    let as_of = as_of(store, read.at.as_ref())?;
    let after = if read.cursor.is_empty() {
        None
    } else {
        let held = parts(&read.cursor, 3)?;
        Some((held[0].clone(), held[1].clone(), held[2].clone()))
    };
    // An account at a time, in the key's order, until the page and one more
    // are held (stage M; audit item 7), as the positions are.
    let mut records: Vec<AccountFigures> = Vec::new();
    for account in accounts_from(
        replayed_accounts(store, &read.scope, &read.account_id)?,
        after.as_ref().map(|after| after.0.as_str()),
    ) {
        if records.len() > read.limit {
            break;
        }
        let book = store.book_as_of(&account, &as_of, None)?;
        let mut held: Vec<AccountFigures> = book
            .figures
            .into_values()
            .filter(|record| figures_match(record, read))
            .filter(|record| {
                after
                    .as_ref()
                    .is_none_or(|after| figures_key(record) > *after)
            })
            .collect();
        held.sort_by_key(figures_key);
        records.extend(held);
    }
    records.truncate(read.limit + 1);
    Ok(paged(records, read.limit, figures_cursor, as_of))
}

/// Whether a figures record answers a read's agreement and dates.
pub fn figures_match(record: &AccountFigures, read: &FiguresRead) -> bool {
    let wanted = agreement_key(read.agreement.as_ref());
    (wanted.is_empty() || agreement_key(record.agreement.as_ref()) == wanted)
        && (read.from_date.is_empty() || record.business_date >= read.from_date)
        && (read.to_date.is_empty() || record.business_date <= read.to_date)
}

/// The accounts in order, from `from` on (inclusive): a page's walk.
fn accounts_from(mut accounts: Vec<String>, from: Option<&str>) -> Vec<String> {
    accounts.sort();
    if let Some(from) = from {
        accounts.retain(|account| account.as_str() >= from);
    }
    accounts
}

/// Whole books read one after another, marked so that what is written
/// meanwhile is past the mark: a caller that asks again since it is given
/// that again, and never misses it (M2 section 5, rule 3; DL 2026-12-25
/// 03:47, 4). One account's is marked by its writer as far as its own book
/// goes, and no head is read: a book held can be behind its partition's
/// (rule 5). Any other is marked by the heads as they were before the books,
/// each then read from the record and never as its writer holds it: a
/// reader's heads are what it applied, and the books it holds are there.
pub struct MarkedBefore<'a> {
    store: &'a dyn Store,
    /// One account's, at its writer: marked by its book, never by a head.
    by_book: bool,
    asked: std::collections::BTreeSet<String>,
    heads: Mark,
    /// The partitions of the books read, and of each lifecycle event in
    /// them, each at its head.
    pub mark: Mark,
}

impl<'a> MarkedBefore<'a> {
    /// Before the books of `named`, or of every account where it is empty.
    pub fn reading(store: &'a dyn Store, named: &str) -> Result<Self> {
        let mut read = MarkedBefore {
            store,
            by_book: !named.is_empty() && store.writes(named),
            heads: Mark::new(),
            asked: Default::default(),
            mark: Mark::new(),
        };
        if !read.by_book {
            let partitions: Vec<String> = if named.is_empty() {
                let all = 0..store.partition_count();
                all.map(crate::store::partition_named).collect()
            } else {
                store.partition_of(named).into_iter().collect()
            };
            read.heads = store.heads_of(&partitions)?;
            read.asked = partitions.into_iter().collect();
        }
        Ok(read)
    }

    /// `account`'s book: read again where it is in a partition whose head
    /// was not read before it. One moved again by then leaves its partition
    /// out of the mark, which is then read from its start.
    pub fn book(&mut self, account: &str) -> Result<crate::book::Book> {
        let mut book = match self.by_book {
            true => self.store.book(account)?,
            false => self.store.book_in_record(account)?,
        };
        if self.by_book {
            // As far as its last entry in the partition it is in: none yet
            // leaves that out of the mark. It says no token: a book held is
            // marked by its entries, which name none.
            let mut last = book.entries.iter().rev().map(|entry| &entry.first);
            if let Some(last) = last.find(|at| at.partition == book.partition) {
                self.mark
                    .insert(last.partition.clone(), last.sequence.into());
            }
        } else if self.asked.insert(book.partition.clone()) {
            let heads = self.store.heads_of(std::slice::from_ref(&book.partition))?;
            self.heads.extend(heads);
            book = self.store.book_in_record(account)?;
        }
        if let Some(head) = self.heads.get(&book.partition) {
            self.mark.insert(book.partition.clone(), *head);
        }
        // An event stays numbered in the partition it was written in, its
        // account moved on since. A listing of every account read that one's
        // head too. One naming this account did not, and is marked there by
        // the account's own last event: its database may be silent.
        for event in book.lifecycle_events.values() {
            let Some(change) = &event.last_change else {
                continue;
            };
            let read = match self.heads.get(&change.partition) {
                Some(head) => *head,
                None if self.asked.contains(&change.partition) => continue,
                None => change.sequence.into(),
            };
            let marked = self.mark.entry(change.partition.clone()).or_insert(read);
            if read.reached(marked) {
                *marked = read;
            }
        }
        Ok(book)
    }
}

/// The accounts a replayed read answers for: the one it names, which its own
/// read holds to this member's reach, and no other listed for it (DL
/// 2026-12-25 03:47, 3); else each of its scope's.
fn replayed_accounts(
    store: &dyn Store,
    scope: &crate::store::Scope,
    named: &str,
) -> Result<Vec<String>> {
    scope.admit(named)?;
    if !named.is_empty() {
        return Ok(vec![named.to_string()]);
    }
    Ok(store
        .accounts()?
        .into_iter()
        .filter(|account| scope.answers(named, account))
        .collect())
}
