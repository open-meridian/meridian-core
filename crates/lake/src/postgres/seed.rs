//! The lake's half of the ownership record's seed (M2 2.4, 2.5; v32 item
//! 1's stage, part 2): what one of the lake's databases holds of its items
//! -- each dataset and range, and the lake's `control` -- read by its
//! migrate container and seeded in the record by `meridian_member::record`,
//! which keeps the greatest epoch across databases and decides, once every
//! database has seeded, that each item has an open head somewhere.

use std::collections::HashMap;

use meridian_changes::assignment::Head;

use super::*;

impl PostgresStore {
    /// This database's items for the record's seed, at `count` writer
    /// groups, this database `database` of `databases` (M2 2.5): each
    /// dataset's and range's group its `writer_group`, else its dataset's
    /// rendezvous owner at the count (a range stays with its dataset's group
    /// until moved); its epoch, -1 for a move's pointer; the takeover's time
    /// that raised it there, where `lake_writer_took_over` keeps one. A row
    /// no one has written (head 0) is this database's only where it is the
    /// home of its group, and a written row of the item in another database
    /// outranks it. The lake's `control` (M2 2.2, a reserved item) is
    /// database 0's, at group 0.
    pub fn seed_heads(&self, count: u32, database: u32, databases: u32) -> Result<Vec<Head>> {
        let mut conn = self.conn()?;
        let took: HashMap<i64, i64> = conn
            .query(
                "SELECT epoch, max(at_ns) FROM lake_writer_took_over GROUP BY epoch",
                &[],
            )
            .map_err(unavailable)?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let mut heads = Vec::new();
        if database == 0 {
            if let Some(row) = conn
                .query_opt(
                    "SELECT epoch FROM lake_change_head WHERE partition = 'control'",
                    &[],
                )
                .map_err(unavailable)?
            {
                let epoch: i64 = row.get(0);
                heads.push(Head {
                    item: meridian_changes::CONTROL.to_string(),
                    writer_group: 0,
                    epoch,
                    valid_from_ns: took.get(&epoch).copied(),
                    written: true,
                });
            }
        }
        for row in conn
            .query(
                "SELECT dataset, writer_group, epoch, head FROM lake_partition ORDER BY dataset",
                &[],
            )
            .map_err(unavailable)?
        {
            let partition: String = row.get(0);
            let named: Option<i32> = row.get(1);
            let epoch: i64 = row.get(2);
            let written: i64 = row.get(3);
            let group = named
                .and_then(|group| u32::try_from(group).ok())
                .filter(|group| *group < count)
                .unwrap_or_else(|| {
                    meridian_changes::groups::owner(crate::range::dataset_of(&partition), count)
                });
            let pointer = epoch == meridian_changes::moves::POINTER_EPOCH;
            let home = meridian_changes::databases::of_group(group, databases.max(1)) == database;
            if !pointer && written <= 0 && !home {
                continue;
            }
            heads.push(Head {
                valid_from_ns: (!pointer).then(|| took.get(&epoch).copied()).flatten(),
                item: partition,
                writer_group: group,
                epoch,
                written: written > 0,
            });
        }
        Ok(heads)
    }
}
