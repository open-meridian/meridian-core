//! A plugin's serving: its sidecar's front door and its shards. What every
//! process shares is meridian-member's, re-exported here so the module's
//! paths are what they were.

pub mod sidecar_serving;

pub use meridian_member::*;

#[cfg(test)]
mod tests {
    /// The sidecar carries a fenced commit's retry-after to the plugin by
    /// its words (review G3): they are the change log's own, and every
    /// fenced writer's answer begins with one of them.
    #[test]
    fn the_sidecars_fenced_commit_words_are_the_change_logs() {
        assert_eq!(
            meridian_sidecar::FENCED_COMMIT,
            [meridian_changes::FENCED, meridian_changes::STOPPED]
        );
        for fenced in [
            meridian_changes::Fenced { mine: 3, head: 4 },
            meridian_changes::Fenced {
                mine: meridian_changes::Fenced::STOPPED,
                head: 4,
            },
        ] {
            let said = fenced.on_the_bus();
            let (_, _, words) = meridian_bus::read_refusal_status(&said).expect("a status refusal");
            assert!(
                meridian_sidecar::FENCED_COMMIT
                    .iter()
                    .any(|begins| words.starts_with(begins)),
                "{said}"
            );
        }
    }
}
