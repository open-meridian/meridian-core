//! The `control` partition's changes told to the followers.

use std::sync::Mutex;

use meridian_changes::timeline::raised;
use meridian_changes::CONTROL;

use super::Lake;
use crate::store::Store;

/// How far the `control` partition's tail has published (step 3b): what an
/// assessment, an amendment, a priority or an alias committed after it is
/// published from.
pub(super) struct Published(Mutex<Upto>);

struct Upto {
    sequence: u64,
    /// The raises on a new database timeline counted as it was reached.
    timelines: u64,
}

impl Published {
    /// To the head, as the lake starts.
    pub(super) fn at_the_head(store: &dyn Store) -> Self {
        let timelines = raised();
        let head = store.read_changes(CONTROL, i64::MAX as u64, 1);
        Self(Mutex::new(Upto {
            sequence: head.map_or(0, |at| at.head),
            timelines,
        }))
    }
}

impl Upto {
    /// Set back where the database lost what was published (contract v30,
    /// stage C): it was raised on a new timeline since, or its head is
    /// below. To just under the head, not to where the loss began, which
    /// nothing here says: the last change is told, and a follower short of
    /// it finds the gap and reads the rest. Whether it was.
    fn set_back(&mut self, head: u64) -> bool {
        let raised = raised();
        let lost = raised != self.timelines || head < self.sequence;
        self.timelines = raised;
        let back = lost && head <= self.sequence && head > 0;
        if back {
            self.sequence = head - 1;
        }
        back
    }
}

impl Lake {
    /// Publish what the `control` partition committed since it was last
    /// published, after commit (step 3b; ruling 1062's carried item): read
    /// back from the log, so a follower's quality states, flags, priorities
    /// and aliases match the writer's whichever act wrote them.
    pub(super) fn publish_control(&self) {
        let mut published = self.control_published.0.lock().expect("control poisoned");
        loop {
            let after = published.sequence;
            let page = self
                .store
                .read_changes(CONTROL, after, meridian_changes::PAGE_MOST);
            let page = match page {
                Ok(page) => page,
                Err(failed) => {
                    tracing::warn!(%failed, "the control partition's changes were not published");
                    return;
                }
            };
            if published.set_back(page.head) {
                continue;
            }
            let Some(last) = page.changes.last().map(|change| change.sequence) else {
                return;
            };
            meridian_changes::publish(&self.bus, "lake", after, &page.changes);
            published.sequence = last;
            if last >= page.head {
                return;
            }
        }
    }
}
