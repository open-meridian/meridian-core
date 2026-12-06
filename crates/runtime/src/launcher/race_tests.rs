//! The late-create race (brief build-lost-launch-fix; decisions-log "The
//! lost launch answer: layers"): can a create the launcher is still making
//! land after the remove the conductor asks once its wait has passed?
//!
//! The launcher's two handlers as `bin/launcher.rs` composes them: a create
//! holds `launching` from its look for a workload to its Deployment
//! (`Launcher::create`), and runs to its end once admitted, whether its
//! caller still waits or not (the bus drops a request only before it is
//! admitted: `meridian_bus::router::admitted`); a remove calls
//! [`stop_launched`] and takes no lock (`Launcher::remove`). The binary's
//! handlers ask a concrete API server, so the two are composed here from
//! the same lock and the same [`stop_launched`], on a namespace in memory.

use super::*;

const INSTANCE: &str = "snaptrade-1";

#[derive(Default)]
struct Namespace {
    deployments: std::sync::Mutex<Vec<String>>,
}

impl Workloads for Namespace {
    async fn deployments(&self, _selector: &str) -> Result<serde_json::Value, String> {
        let held = self.deployments.lock().unwrap();
        let items: Vec<_> = held
            .iter()
            .map(|name| serde_json::json!({"metadata": {"name": name}}))
            .collect();
        Ok(serde_json::json!({ "items": items }))
    }
    async fn pods(&self, _selector: &str) -> Result<serde_json::Value, String> {
        Ok(serde_json::json!({"items": []}))
    }
    async fn delete_deployment(&self, name: &str) -> Result<bool, String> {
        let mut held = self.deployments.lock().unwrap();
        let there = held.iter().any(|held| held == name);
        held.retain(|held| held != name);
        Ok(there)
    }
}

/// A remove answered after a create was asked must leave no workload of the
/// instance behind it: else the conductor records the launch failed while
/// its workload runs, and the broker admits it. Red: the remove neither
/// waits for the create in hand nor can see it, so the create's Deployment
/// lands after the remove has answered that there was nothing to remove.
#[test]
#[ignore = "the late-create race: a proposal decides it (brief build-lost-launch-fix)"]
fn a_remove_answered_while_a_create_is_making_leaves_no_workload_behind_it() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let api = std::sync::Arc::new(Namespace::default());
        let launching = std::sync::Arc::new(tokio::sync::Mutex::new(()));
        let (looked, has_looked) = tokio::sync::oneshot::channel();
        let (go_on, goes_on) = tokio::sync::oneshot::channel::<()>();

        // The create, as the launcher's: the lock held from its look to
        // its Deployment, and slow between -- the API server, a storage
        // copy's pods, the instance's own account and Leases.
        let creating = {
            let api = std::sync::Arc::clone(&api);
            let launching = std::sync::Arc::clone(&launching);
            tokio::spawn(async move {
                let _launching = launching.lock().await;
                let found = api.deployments("").await.unwrap();
                assert!(found["items"].as_array().unwrap().is_empty());
                looked.send(()).unwrap();
                goes_on.await.unwrap();
                api.deployments
                    .lock()
                    .unwrap()
                    .push(format!("r-plugin-{INSTANCE}"));
            })
        };
        has_looked.await.unwrap();

        // The conductor's wait has passed: its remove, as the launcher
        // answers one. Given its while to wait for the create, if it did.
        let removing = {
            let api = std::sync::Arc::clone(&api);
            tokio::spawn(async move { stop_launched(&*api, INSTANCE).await.unwrap() })
        };
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let answered_first = removing.is_finished();
        go_on.send(()).unwrap();
        creating.await.unwrap();
        let removed = removing.await.unwrap();

        let left = api.deployments.lock().unwrap().clone();
        assert!(
            left.is_empty(),
            "the remove answered {removed:?} (before the create ended: {answered_first}), \
             and the create's {left:?} landed after it"
        );
    });
}
