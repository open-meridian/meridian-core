//! What of the data configuration the broker grants a launched plugin by,
//! as its Deployment's annotations carry it.

use meridian_domain::v1::EntitlementsChangedEvent;

use crate::launched::{DATASETS_ANNOTATION, DECLARED_ANNOTATION};

/// `instance`'s datasets, each annotation with its value: those it is
/// entitled to, and those it declares (bundle 32.1).
pub fn annotated(event: &EntitlementsChangedEvent, instance: &str) -> [(&'static str, String); 2] {
    let entitled = event
        .entitlements
        .iter()
        .filter(|e| e.allowed && e.instance_id == instance)
        .filter(|e| event.datasets.iter().any(|d| d.dataset == e.dataset))
        .map(|e| e.dataset.as_str())
        .collect();
    let declared = event
        .datasets
        .iter()
        .filter(|d| d.instance_id == instance)
        .map(|d| d.dataset.as_str())
        .collect();
    [
        (DATASETS_ANNOTATION, listed(entitled)),
        (DECLARED_ANNOTATION, listed(declared)),
    ]
}

fn listed(mut datasets: Vec<&str>) -> String {
    datasets.sort_unstable();
    datasets.dedup();
    datasets.join(",")
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use meridian_bus::sender::{Class, Sender, Verified};
    use meridian_config::store::{KnownPlugin, Store as _};
    use meridian_domain::v1::DatasetEntitlement;
    use meridian_grants::Contract;
    use meridian_pb::v1::{Catalogue, DatasetDeclaration};

    use super::*;
    use crate::broker::{instance_user, Password};
    use crate::launched::from_deployments;

    /// What the broker lets a launched plugin hear the owner map change on
    /// is what the conductor lets it read of that map, from the same
    /// configuration: a data plugin the two datasets it declares, one
    /// entitled to a dataset that one alone, one whose role asks the book the
    /// book, and each the lake.
    #[test]
    fn the_scopes_a_plugin_hears_are_those_it_may_read() {
        let store = meridian_config::MemoryStore::new();
        let plugins = [("feed-1", "data"), ("signal-1", "signal"), ("oms-1", "oms")];
        for (instance, role) in plugins {
            store
                .record_plugin(&KnownPlugin {
                    plugin_instance_id: instance.into(),
                    roles: vec![role.into()],
                    last_reported_at_ns: 0,
                })
                .unwrap();
        }
        let declared = |key: &str| DatasetDeclaration {
            key: key.into(),
            ..Default::default()
        };
        let datasets = vec![declared("daily"), declared("minute")];
        store
            .record_catalogue("feed-1", &Catalogue { datasets }, 0)
            .unwrap();
        for (dataset, allowed) in [("feed-1:daily", true), ("feed-1:minute", false)] {
            store
                .set_dataset_entitlement(&DatasetEntitlement {
                    dataset: dataset.into(),
                    instance_id: "signal-1".into(),
                    allowed,
                    ..Default::default()
                })
                .unwrap();
        }
        let snapshot = store.snapshot().unwrap();
        let event = meridian_config::data::configuration(&snapshot, 0);
        let mut heard_by = Vec::new();
        for (instance, role) in plugins {
            let mut deployment = serde_json::json!({"metadata": {
                "labels": {"meridian.dev/instance": instance},
                "annotations": {"meridian.dev/roles": role},
            }});
            for (annotation, value) in annotated(&event, instance) {
                deployment["metadata"]["annotations"][annotation] = value.into();
            }
            let launched = from_deployments(&serde_json::json!({"items": [deployment]}));
            let user = instance_user(
                Contract::embedded(),
                &launched[0].instance(),
                Password::Env("X".into()),
            )
            .unwrap();
            let heard: BTreeSet<String> = user
                .subscribe
                .iter()
                .filter_map(|subject| subject.strip_suffix(".event.owner-map-changed"))
                .filter_map(|subject| subject.strip_prefix("platform.config."))
                .map(String::from)
                .collect();
            let asking = Verified::Sender(Sender {
                name: instance.into(),
                class: Class::Plugin,
            });
            let read = meridian_config::owner_map::scopes(&snapshot, &asking).unwrap();
            assert_eq!(heard, read.expect("a plugin's are limited"), "{instance}");
            heard_by.push(heard.into_iter().collect::<Vec<_>>());
        }
        assert_eq!(
            heard_by,
            [
                vec!["feed-1:daily", "feed-1:minute", "lake"],
                vec!["feed-1:daily", "lake"],
                vec!["bor", "lake"],
            ]
        );
    }
}
