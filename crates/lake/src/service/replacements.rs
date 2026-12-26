//! The replacements heard and not yet kept.
//!
//! A replacement is announced once, by an event no one answers and nothing
//! sends again, and the lake asks no store for those it missed. So one heard
//! while database 0 does not take it is held in memory and kept by the
//! sweep that runs already ([`Lake::sweep_wants`]). Until then no alias
//! joins the two records; what a writer that ends meanwhile loses is the
//! register's (tools/code-structure.toml, the lake's instrument-replaced).

use std::collections::BTreeMap;
use std::sync::Mutex;

use super::Lake;

/// By the replaced record: the one that stays, and when it was heard.
#[derive(Default)]
pub(super) struct Unkept(Mutex<BTreeMap<String, (String, i64)>>);

impl Lake {
    /// A replacement heard by the writer that keeps it, kept now or by a
    /// later sweep. The first heard of a record stands, as the first kept
    /// does.
    pub(super) fn heard_replaced(&self, replaced: String, stays: String, now: i64) {
        let mut unkept = self.unkept.0.lock().expect("unkept poisoned");
        unkept.entry(replaced).or_insert((stays, now));
        drop(unkept);
        self.keep_replacements();
    }

    /// Every replacement held, kept. The first the store does not take ends
    /// it, so a silent database is waited for once: the rest stay held too.
    pub(super) fn keep_replacements(&self) {
        let held = self.unkept.0.lock().expect("unkept poisoned").clone();
        let mut kept = false;
        for (replaced, (stays, at)) in &held {
            if let Err(failed) = self.store.keep_alias(replaced, stays, *at) {
                tracing::warn!(%failed, held = held.len(), "a replacement was not kept; tried again at the next sweep");
                break;
            }
            let mut unkept = self.unkept.0.lock().expect("unkept poisoned");
            unkept.remove(replaced);
            kept = true;
        }
        if kept {
            self.publish_control();
        }
    }
}
