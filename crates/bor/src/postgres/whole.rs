//! The mark a head keeps that says this database holds its partition whole
//! (`copy_whole`, a candidate name; M2 3.3, 4.2 step 5). An account placed
//! writes no entry, so neither the sequence nor the digest of a head at its
//! last move's close says whether the accounts the move copied are there.
//! The mark is set by the copy's last commit ([`PostgresStore::point_to`])
//! and by a let-go within one database, cleared by a copy's first act and by
//! a let-go toward another database, and kept by everything else.

use super::*;
use meridian_changes::as_read::AsRead;
use meridian_changes::assignment::Assigned;
use meridian_changes::token::Token;

/// Whether an entry or the mark, `marked`, says that a head at `sequence`
/// holds whole what its partition's last move closed at `closed`. An entry
/// past the close was written here since that move opened here. No close, no
/// move brought it: nothing is asked.
///
/// A partition held by this is served once it is copied again from the one
/// other database that holds it whole; where none does, nothing ends it.
// INTERIM(v32): a book partition at its last move's close whose head is not marked whole, and that no other database holds whole, stays held though its accounts may all be there; ended by the mover comparing them with the record's, which answers one account at a time and not a partition's
// INTERIM(v32): a book partition whose move was switched with its close recorded by an image without the mark -- moved empty before the upgrade, or across databases by an older mover during its roll -- is held for good though it is whole; ended by releasing the recorded close and the mark together, none before both are on main
pub(crate) fn known_whole(closed: Option<u64>, sequence: u64, marked: bool) -> bool {
    closed.is_none_or(|closed| marked || sequence > closed)
}

/// The words `partition` is held unserved with where `place`'s head of it is
/// not known to hold what its last move copied.
pub(crate) fn not_whole_words(partition: &str, place: &str) -> String {
    meridian_changes::not_served(
        partition,
        &format!(
            "its last move placed it in {place}, which is not known to hold what the move copied: \
             unserved until it is copied again"
        ),
    )
}

impl PostgresStore {
    /// The first act of a copy of `partition` into this database: under its
    /// head's lock, on the record's word, and before any row of it is
    /// written, the mark cleared. No head is held while it copies. Where
    /// this database has none, one is made let go at 0, as the copy's last
    /// commit would make it: an account's row names its partition's head.
    pub(crate) fn begin_copy(&self, partition: &str, read: Option<&AsRead>) -> Result<()> {
        self.first_act("book.look.copy", partition, read, true)
    }

    /// The first act of a move finished from the record: as
    /// [`Self::begin_copy`], the mark kept. What is copied again is entries
    /// alone, and the mark is what says the accounts came with the copy.
    pub(crate) fn begin_finish(&self, partition: &str, read: &AsRead) -> Result<()> {
        self.first_act("book.look.finish", partition, Some(read), false)
    }

    fn first_act(
        &self,
        act: &'static str,
        partition: &str,
        read: Option<&AsRead>,
        copies: bool,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let Some(held) = self.lock_as_read(act, tx, partition, read, None)? else {
                return match read.map(AsRead::row).filter(|_| copies) {
                    Some(row) => {
                        let to = row.moving_to.map_or(row.writer_group, |(group, _)| group);
                        make_let_go(tx, partition, to)
                    }
                    None => {
                        tx.undo();
                        Ok(())
                    }
                };
            };
            self.not_served_since(partition, &held, read)?;
            if copies && held.whole {
                mark(tx, partition, false)?;
            } else {
                tx.undo();
            }
            Ok(())
        })
    }

    /// `partition`'s source here, let go at `closing` by the move `read`
    /// holds moving, as it is left before the record ends that move: marked
    /// whole again before an undo, and no more before a switch to another
    /// database. Refused, and the record left as it is, where the head is
    /// not let go at `closing` any more, or, before a switch, is not at the
    /// record's token ([`PostgresStore::at_the_records_token`]). It was
    /// whole when the move was intended, and nothing is let go of it while
    /// the record holds it moving: its accounts let go say so in its
    /// digest's place. Undone past the count of writer groups at its row's
    /// close, it names the row's group again: its open is owed as it was.
    // INTERIM(v32): a failover of the source's database to before its copy's last commit, while a move out is intended, leaves an earlier stay's head let go at the same close, which the undo marks whole and opens without the accounts placed since; ended by the mark naming the item's epoch, by its own proposal
    pub(crate) fn mark_source(
        &self,
        partition: &str,
        read: &AsRead,
        closing: u64,
        before: Before,
    ) -> Result<()> {
        let row = read.row();
        let mut conn = self.conn()?;
        transaction::write(&mut conn, unavailable, |tx| {
            let held =
                self.lock_as_read("book.look.mark-source", tx, partition, Some(read), None)?;
            let Some(held) = held.filter(|held| held.let_go && held.sequence == closing) else {
                return Err(StoreError::Unavailable(format!(
                    "{partition}'s head in {} is not let go at {closing}, where its move closed: \
                     neither switched nor undone",
                    self.named_here()
                )));
            };
            let whole = match before {
                Before::Undo => true,
                Before::Switch { across } => {
                    self.at_the_records_token(partition, &held, read)?;
                    held.whole && !across
                }
            };
            let owed =
                before == Before::Undo && left_owed(row, closing, held.token, self.groups.count());
            let names = Some(row.writer_group)
                .filter(|_| owed)
                .or(held.writer_group);
            let marked = held.digest != placing::ACCOUNTS_LET_GO;
            if marked && (held.whole, held.writer_group) != (whole, names) {
                tx.execute(
                    "UPDATE book_partition_head SET copy_whole = $2, writer_group = $3
                      WHERE partition = $1",
                    &[&partition, &whole, &names.map(|group| group as i32)],
                )
                .map_err(unavailable)?;
            } else {
                tx.undo();
            }
            Ok(())
        })
    }
}

/// What the record is about to do with a move whose source is let go.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Before {
    Undo,
    /// Its switch, to another database or within one.
    Switch {
        across: bool,
    },
}

/// Whether a move of a partition let go at `closing`, undone back to its
/// `row`, leaves that head let go: its last move closed there, and its open
/// is owed to a writer group past the `count`. Nobody writes for that group,
/// so the next sweep moves it on instead. A head whose `token` is above the
/// row's was open, raised by the group the count places it in, and is opened
/// again.
pub(crate) fn left_owed(row: &Assigned, closing: u64, token: Token, count: u32) -> bool {
    row.writer_group >= count && row.closed_sequence == Some(closing) && token <= row.token
}

/// `partition`'s head made here let go at 0, at epoch 0 and not marked,
/// naming writer group `group`, whose it is once open.
fn make_let_go(tx: &mut Transaction<'_>, partition: &str, group: u32) -> Result<()> {
    tx.execute(
        "INSERT INTO book_partition_head (partition, sequence, epoch, origin, writer_group, state)
         VALUES ($1, 0, 0, $2, $3, 'let-go')
         ON CONFLICT (partition) DO NOTHING",
        &[&partition, &meridian_changes::origin(), &(group as i32)],
    )
    .map_err(unavailable)?;
    Ok(())
}

fn mark(tx: &mut Transaction<'_>, partition: &str, whole: bool) -> Result<()> {
    tx.execute(
        "UPDATE book_partition_head SET copy_whole = $2 WHERE partition = $1",
        &[&partition, &whole],
    )
    .map_err(unavailable)?;
    Ok(())
}
