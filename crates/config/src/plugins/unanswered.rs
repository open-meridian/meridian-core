//! A launcher answer not heard is unknown, never a failure (G8 item 41;
//! decisions-log 2026-12-06, "The lost launch answer: layers" and "The
//! late-create race"). The launcher may have made the workload and its
//! answer been lost on the way back, and the broker admits a plugin from
//! its labelled workload (`launched.rs`), so none may run with no live
//! launch of it:
//! - a launch clears its instance before it creates, so a workload a lost
//!   answer or 31 left is removed and never adopted into the launch
//!   (decisions/031); not cleared, the launch is recorded failed and no
//!   create is asked;
//! - a create not answered as made -- refused, failed or unanswered -- is
//!   followed by a remove before the launch is recorded failed; where that
//!   remove is not answered either, the launch stays live, so its stop can
//!   be asked again;
//! - a create answered as made, for a launch no longer live -- stopped or
//!   moved while it was made -- is removed, and the error says so; where
//!   that remove is not answered, the records are left as they are, and the
//!   next launch of the instance clears it.
//!
//! Each handler ends only the launch it began, matched on its
//! `launched_at_ns`, never a newer one begun while it waited.
//!
//! Launch, restart and the move to another version each create through
//! here. The remove touches only what carries the launcher's label, so the
//! chart's own workloads are never removed.

use meridian_domain::v1::{
    CreatePluginReply, CreatePluginRequest, PluginLaunchState, RemovePluginReply,
    RemovePluginRequest,
};

use super::{Plugins, CREATE_PLUGIN, REMOVE_PLUGIN};
use crate::store::Ending;

impl Plugins {
    /// The instance's launched workload removed, where there is one.
    fn remove_launched(&self, instance: &str) -> Result<bool, String> {
        self.ask_launcher::<_, RemovePluginReply>(
            REMOVE_PLUGIN,
            "meridian.v1.RemovePluginRequest",
            RemovePluginRequest {
                instance_id: instance.to_string(),
            },
        )
        .map(|answer| answer.removed)
    }

    /// A launch's instance cleared, after its record is begun at
    /// `launched_at_ns` and before its create. Not cleared, that launch is
    /// recorded failed and nothing is made.
    pub(super) fn clear_before_create(
        &self,
        instance: &str,
        launched_at_ns: i64,
    ) -> Result<(), String> {
        match self.remove_launched(instance) {
            Ok(removed) => {
                if removed {
                    tracing::info!(
                        instance,
                        "a launched workload with no live launch removed before the launch makes \
                         its own"
                    );
                }
                Ok(())
            }
            Err(failed) => {
                self.end_failed(instance, launched_at_ns, &failed)?;
                Err(format!(
                    "the launcher did not clear {instance} before making it, so nothing was \
                     made: {failed}"
                ))
            }
        }
    }

    /// A create asked of the launcher, for the instance's live launch begun
    /// at `launched_at_ns`. Not answered as made, it is removed before that
    /// launch is recorded failed; the remove not answered either, the launch
    /// stays live and the error says so. Made for a launch no longer live,
    /// it is removed ([`Plugins::made_for_a_live_launch`]).
    pub(super) fn create_or_remove(
        &self,
        instance: &str,
        launched_at_ns: i64,
        create: CreatePluginRequest,
    ) -> Result<CreatePluginReply, String> {
        let failed = match self.ask_launcher::<_, CreatePluginReply>(
            CREATE_PLUGIN,
            "meridian.v1.CreatePluginRequest",
            create,
        ) {
            Ok(made) => return self.made_for_a_live_launch(instance, launched_at_ns, made),
            Err(failed) => failed,
        };
        match self.remove_launched(instance) {
            Ok(removed) => {
                self.end_failed(instance, launched_at_ns, &failed)?;
                tracing::info!(
                    instance,
                    removed,
                    %failed,
                    "a create not answered as made: its instance removed, its launch recorded \
                     failed"
                );
                Err(failed)
            }
            Err(unremoved) => {
                tracing::warn!(
                    instance,
                    %failed,
                    %unremoved,
                    "a create not answered as made, and the remove after it not answered: the \
                     launch stays live, for its stop to be asked again"
                );
                Err(format!(
                    "{failed}; and the remove after it was not answered ({unremoved}), so the \
                     launch of {instance} stays live, for its stop to be asked again"
                ))
            }
        }
    }

    /// A made workload kept only while the launch it was made for is still
    /// live: a stop or a move may have ended it while the create was asked,
    /// finding nothing yet to remove (review finding 1). Else it is removed,
    /// and the error says so; that remove not answered, the records are
    /// left as they are, and the next launch of the instance clears it.
    fn made_for_a_live_launch(
        &self,
        instance: &str,
        launched_at_ns: i64,
        made: CreatePluginReply,
    ) -> Result<CreatePluginReply, String> {
        let live = self
            .store
            .launches()
            .map_err(|f| f.to_string())?
            .iter()
            .any(|held| {
                held.instance_id == instance
                    && held.launched_at_ns == launched_at_ns
                    && held.state == PluginLaunchState::Launched as i32
            });
        if live {
            return Ok(made);
        }
        let ended = format!(
            "the launch of {instance} was ended -- stopped or moved -- while its workload was made"
        );
        match self.remove_launched(instance) {
            Ok(removed) => {
                tracing::info!(instance, removed, "{ended}: the workload removed");
                Err(format!("{ended}, so the workload was removed"))
            }
            Err(unremoved) => {
                tracing::warn!(instance, %unremoved, "{ended}: the remove not answered");
                Err(format!(
                    "{ended}, and the remove after it was not answered ({unremoved}), so the \
                     workload may still run: the next launch of {instance} clears it"
                ))
            }
        }
    }

    /// The launch begun at `launched_at_ns` recorded failed, and no other:
    /// a newer launch begun while this handler waited is never ended by it
    /// (review finding 2).
    fn end_failed(&self, instance: &str, launched_at_ns: i64, failed: &str) -> Result<(), String> {
        let ending = Ending::failed(self.clock.now_ns(), failed.to_string());
        self.store
            .end_launch_begun_at(instance, launched_at_ns, &ending)
            .map_err(|f| f.to_string())?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
