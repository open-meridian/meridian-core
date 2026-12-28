//! What a range let go in the database the record names is owed. Naming
//! its own group: copied again only from the database its last move left, as
//! the record says it (M2 4.2 step 5, 6.2; DL 2026-12-25, "CTO batch
//! 1225v", 2). To be opened from its own rows: only where that database did
//! not let its latest versions go.

use super::*;

impl Mover {
    /// What `partition` is owed where its row in `here`, let go at `tip`,
    /// names its own group: a move's copy, not opened. Copied from `source`,
    /// the database the record says its last move left, where one of `rows`
    /// there holds it whole at that head, let go to that group; held by name
    /// where only others do, which an earlier move left or one the record
    /// lost. No source said: from the one that holds it so, held where more
    /// than one does; at the row's own close any does, each holding what
    /// `here` does. Held by none: opened again from its own rows, its
    /// let-go a move's under a row undone since (4.2, Abort).
    pub(super) fn let_go_here(
        &self,
        partition: &str,
        row: &Assigned,
        here: &Arc<PostgresStore>,
        tip: &RangeTip,
        rows: &[Row],
        source: Option<usize>,
    ) -> Owed<'_> {
        let group = row.writer_group;
        let held: Vec<usize> = (0..self.stores.len())
            .filter(|d| self.let_go_whole_in(*d, group, (here, tip), rows))
            .collect();
        let at_its_close = row.closed_sequence == Some(tip.head);
        let (why, next) = match (source, &held[..]) {
            (_, []) => return Owed::Reopen,
            (Some(source), _) if held.contains(&source) => {
                return Owed::Switch(&self.stores[source], group)
            }
            (None, [one]) => return Owed::Switch(&self.stores[*one], group),
            (None, [first, ..]) if at_its_close => {
                return Owed::Switch(&self.stores[*first], group)
            }
            (Some(source), others) => {
                let source = self.stores[source].named_here();
                (
                    last_switch::source_not_whole(&source, others.len()),
                    last_switch::next_restore(&source, &source, tip.head),
                )
            }
            (None, several) => {
                let places: Vec<_> = (several.iter())
                    .map(|d| self.stores[*d].named_here())
                    .collect();
                let why = format!(
                    "{} hold it there too, and which is its source is not known",
                    places.join(" and ")
                );
                (why, format!(" ({})", back_open::NO_COMMAND_YET))
            }
        };
        let why = format!(
            "{} let it go at sequence {}, not at its last move's close, and {why}: not copied again",
            here.named_here(),
            tip.head
        );
        let words = meridian_changes::not_served(partition, &why) + &next;
        Owed::Hold(words, self.beside(here, Vec::new()), Found::Mismatch)
    }

    /// Whether database `d`'s row among `rows` is let go to `group` with the
    /// whole of the range at the head of its copy `here`, let go at `tip`.
    fn let_go_whole_in(
        &self,
        d: usize,
        group: u32,
        (here, tip): (&Arc<PostgresStore>, &RangeTip),
        rows: &[Row],
    ) -> bool {
        !Arc::ptr_eq(&self.stores[d], here)
            && rows[d].tip().is_some_and(|its| {
                its.let_go && its.writer_group == Some(group) && its.whole_for(tip.head, Some(tip))
            })
    }

    /// `partition`, let go in `here` at `tip`, opened again from its own
    /// rows: only where `here` did not let its latest versions go
    /// ([`PostgresStore::let_its_latest_go`]). It did where the range moved
    /// out, opened elsewhere and moved home with nothing written between,
    /// and a failover then lost what came home: its rows reach the close,
    /// and its latest reads would answer nothing (M2 4.2 step 5). It is owed
    /// them from the database its last move left, as the record says it,
    /// where that one of `rows` is let go to the row's group at the same
    /// head: that switch run again, which copies them or, let go there too,
    /// holds the range by name ([`Self::hold_without_latest`]). No such
    /// database: held by name. One whose move was undone kept them all.
    pub(super) fn reopened_whole(
        &self,
        partition: &str,
        row: &Assigned,
        (here, tip): (&Arc<PostgresStore>, &RangeTip),
        rows: &[Row],
        by: Deadline,
        from: &From,
    ) -> Owed<'_> {
        let held = |why: &str, found| {
            let words = meridian_changes::not_served(partition, why);
            Owed::Hold(words, self.beside(here, Vec::new()), found)
        };
        let gone = read_by(here, partition, by, |here, of| here.let_its_latest_go(of));
        match gone {
            Ok(false) => return Owed::Reopen,
            Ok(true) => {}
            Err(failed) => {
                let why = format!(
                    "whether {} holds its latest versions still is not known: {failed}",
                    here.named_here()
                );
                return held(&why, Found::Waits);
            }
        }
        let source = match last_switch::reached(from, self.stores.len(), "lake") {
            Ok(source) => source,
            Err(why) => {
                let why = format!("the database its last move left is not known: {why}");
                return held(&why, Found::Waits);
            }
        };
        let its_source = |store: &Arc<PostgresStore>| {
            source.is_some_and(|source| Arc::ptr_eq(store, &self.stores[source]))
        };
        if let Some(words) = self.silent(partition, here, rows, its_source) {
            return Owed::Hold(words, self.beside(here, Vec::new()), Found::Waits);
        }
        let group = row.writer_group;
        let left = match source {
            Some(source) if self.let_go_whole_in(source, group, (here, tip), rows) => {
                return Owed::Switch(&self.stores[source], group)
            }
            Some(source) => format!(
                "{}, which its last move left, does not hold it whole there",
                self.stores[source].named_here()
            ),
            None => "the record does not say which database its last move left".to_string(),
        };
        let why = format!(
            "{} let its latest versions go once it had opened elsewhere, and holds its rows \
             through sequence {} without them, and {left}: not opened until {0} holds them \
             again",
            here.named_here(),
            tip.head
        );
        held(&why, Found::Mismatch)
    }
}
