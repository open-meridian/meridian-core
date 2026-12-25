//! What a move is under way in, marked while it is.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

/// The names marked as under way, each by one holder at a time.
#[derive(Default)]
pub struct UnderWay(Arc<Mutex<BTreeSet<String>>>);

/// One name marked, by whoever holds this: free once it is dropped, whichever
/// way out its move took, and where the move never began.
pub struct Marked {
    marks: Arc<Mutex<BTreeSet<String>>>,
    name: String,
}

/// A set of names is whole whoever panicked with it.
fn names(marks: &Mutex<BTreeSet<String>>) -> MutexGuard<'_, BTreeSet<String>> {
    marks.lock().unwrap_or_else(|held| held.into_inner())
}

impl UnderWay {
    /// `name` marked: none where it is marked already.
    pub fn mark(&self, name: &str) -> Option<Marked> {
        self.mark_kept(name).then(|| self.taken_over(name))
    }

    /// `name` marked until [`Self::taken_over`]'s holder is dropped: false
    /// where it is marked already.
    pub fn mark_kept(&self, name: &str) -> bool {
        names(&self.0).insert(name.to_string())
    }

    /// The holder of a name [`Self::mark_kept`] marked, made once for it.
    pub fn taken_over(&self, name: &str) -> Marked {
        Marked {
            marks: Arc::clone(&self.0),
            name: name.to_string(),
        }
    }

    pub fn contains(&self, name: &str) -> bool {
        names(&self.0).contains(name)
    }
}

impl Drop for Marked {
    fn drop(&mut self) {
        names(&self.marks).remove(&self.name);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_moved_into_a_thread_that_does_not_start_is_free() {
        let under_way = UnderWay::default();
        let marked = under_way.mark("p0").expect("free at first");
        assert!(under_way.mark("p0").is_none(), "marked by one at a time");
        // What a thread that is not started does with its closure: dropped,
        // not run.
        let carried = move || drop(marked);
        drop(carried);
        assert!(!under_way.contains("p0"));
    }

    #[test]
    fn a_marks_end_does_not_free_another_name() {
        let under_way = UnderWay::default();
        let _other = under_way.mark("p1");
        drop(under_way.mark("p0"));
        assert!(under_way.contains("p1") && !under_way.contains("p0"));
    }
}
