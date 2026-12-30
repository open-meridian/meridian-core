//! The deployment's data configuration as this lake holds it: the one kept
//! in database 0, until the conductor publishes another. A reader starts
//! beside a silent database (M2 6.2), so it may not have read it: what
//! depends on it is then refused, never answered as of a deployment with no
//! dataset (M2 section 5 rule 8).

use super::*;

/// The configuration held; or, a reader's alone, why none has been read yet.
/// Nothing makes it unread again.
pub(super) type Held = Result<DataConfig, String>;

fn of(kept: Option<EntitlementsChangedEvent>) -> DataConfig {
    kept.as_ref()
        .map(DataConfig::from_event)
        .unwrap_or_default()
}

/// The one `store` keeps, as a lake starts. A writer's store waits for
/// every database before this.
pub(super) fn at_start(store: &dyn Store, reads_only: bool) -> Held {
    match store.configuration() {
        Ok(kept) => Ok(of(kept)),
        Err(failed) if reads_only => {
            tracing::warn!(%failed, "the data configuration could not be read: a reader refuses what depends on it until it is");
            Err(failed.to_string())
        }
        Err(failed) => {
            tracing::warn!(%failed, "the data configuration could not be read: a writer starts from the default one");
            Ok(DataConfig::default())
        }
    }
}

impl Lake {
    /// The configuration applied: a writer's own acts'. What a reader
    /// answers goes by [`Self::config_read`].
    pub fn config(&self) -> DataConfig {
        let held = self.config.read().expect("config poisoned");
        held.as_ref().cloned().unwrap_or_default()
    }

    /// The configuration a read is answered by: refused, to be asked again,
    /// where this reader has not read it yet.
    pub(crate) fn config_read(&self) -> Held {
        let held = self.config.read().expect("config poisoned");
        held.clone().map_err(|failed| {
            refusal_with_status(
                RefusalStatus::Unavailable,
                &[],
                format!(
                    "the lake's data configuration is in database 0 of the lake store, which has \
                     not answered this reader since it started ({failed}): which datasets there \
                     are, and who may read them, is known here once that database answers. Next: \
                     ask again"
                ),
            )
        })
    }

    /// The configuration read, where this reader has not read it yet: asked
    /// every few seconds, and nothing once it is. One heard meanwhile stands:
    /// events are heard from before this first asks, in the order they were
    /// published, and each is the whole configuration, so what is kept is
    /// never newer than the last this hears.
    pub fn read_configuration_again(&self) -> Result<(), String> {
        let unread = |held: &Held| held.is_err();
        if !unread(&self.config.read().expect("config poisoned")) {
            return Ok(());
        }
        let kept = self.store.configuration();
        let kept = of(kept.map_err(|failed| failed.to_string())?);
        let mut held = self.config.write().expect("config poisoned");
        if unread(&held) {
            *held = Ok(kept);
            drop(held);
            self.generation
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tracing::info!("the data configuration is read: what depends on it is answered");
        }
        Ok(())
    }

    /// The data configuration heard, applied and kept.
    pub fn configured(&self, event: &EntitlementsChangedEvent) {
        *self.config.write().expect("config poisoned") = Ok(DataConfig::from_event(event));
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.heard.send_replace(true);
        // A reader holds it; the writer keeps it, group 0's (step 3d).
        if !self.keeps() {
            return;
        }
        if let Err(failed) = self.store.keep_configuration(event) {
            tracing::warn!(%failed, "the data configuration was not kept");
        }
    }
}
