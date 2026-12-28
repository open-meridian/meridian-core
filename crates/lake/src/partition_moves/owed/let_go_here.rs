//! What a range let go in the database the record names, naming its own
//! group, is owed: copied again only from the database its last move left,
//! as the record says it (M2 4.2 step 5, 6.2; DL 2026-12-25, "CTO batch
//! 1225v", 2).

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
        let holds = |d: usize| {
            !Arc::ptr_eq(&self.stores[d], here)
                && rows[d].tip().is_some_and(|its| {
                    its.let_go
                        && its.writer_group == Some(group)
                        && (its.head, its.reach()) == (tip.head, tip.head)
                })
        };
        let held: Vec<usize> = (0..self.stores.len()).filter(|d| holds(*d)).collect();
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
}
