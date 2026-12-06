//! The late-create race (decisions-log 2026-12-06, "The late-create race:
//! CONSENSUS as amended"): a create the launcher is still making must not
//! land after the remove the conductor asks once its wait has passed.
//!
//! The launcher's two handlers as `bin/launcher.rs` composes them: a create
//! holds `launching` from its look for a workload to its Deployment
//! (`Launcher::create`), and makes its Deployment only while its caller
//! still waits ([`turns::make_if_waited_for`]); a remove takes the same
//! lock around its look for the instance's account and its Deployments'
//! deletion, and refuses once its caller has gone
//! ([`turns::remove_in_turn`]). The binary's handlers ask a concrete API
//! server, so the two are composed here from the same lock and the same
//! steps, on a namespace in memory.

use std::time::{Duration, Instant};

use meridian_bus::read_after::within_deadline;

use super::turns::{make_if_waited_for, remove_in_turn};
use super::*;

const INSTANCE: &str = "snaptrade-1";

#[derive(Default)]
struct Namespace {
    deployments: std::sync::Mutex<Vec<String>>,
}

impl Namespace {
    fn make(&self) -> Result<(), String> {
        self.deployments
            .lock()
            .unwrap()
            .push(format!("r-plugin-{INSTANCE}"));
        Ok(())
    }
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

/// No instance here runs as several pods, so no account is looked for.
impl Objects for Namespace {
    async fn get(&self, _kind: Kind, _name: &str) -> Result<Option<serde_json::Value>, String> {
        Ok(None)
    }
    async fn create(&self, _kind: Kind, _object: &serde_json::Value) -> Result<bool, String> {
        Ok(true)
    }
    async fn replace(&self, _kind: Kind, _object: &serde_json::Value) -> Result<(), String> {
        Ok(())
    }
    async fn delete(&self, _kind: Kind, _name: &str) -> Result<bool, String> {
        Ok(false)
    }
}

/// A deadline its caller has already stopped waiting at.
fn passed() -> Option<Instant> {
    Some(
        Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("a second since the host started"),
    )
}

/// A remove answered after a create was asked must leave no workload of the
/// instance behind it: else the conductor records the launch failed while
/// its workload runs, and the broker admits it. The remove waits for the
/// create already holding `launching` (A), so it sees what that create made.
#[test]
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
                make_if_waited_for(INSTANCE, || api.make()).unwrap();
            })
        };
        has_looked.await.unwrap();

        // The conductor's wait has passed: its remove, as the launcher
        // answers one. Given its while to wait for the create, if it does.
        let removing = {
            let api = std::sync::Arc::clone(&api);
            let launching = std::sync::Arc::clone(&launching);
            tokio::spawn(async move {
                remove_in_turn(&*api, &launching, None, INSTANCE)
                    .await
                    .unwrap()
                    .gone
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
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

/// B: a create admitted in time and slow to its Deployment -- behind
/// another instance's create at the lock, or its own storage -- makes
/// nothing once its caller has stopped waiting, its deadline counted from
/// the request's receipt (`read_after::deadline`). Still waited for, it
/// makes it.
#[test]
fn a_create_whose_caller_has_stopped_waiting_makes_nothing() {
    let api = Namespace::default();
    let refused = within_deadline(passed(), || make_if_waited_for(INSTANCE, || api.make()))
        .expect_err("its caller has stopped waiting");
    assert!(refused.contains("stopped waiting"), "{refused}");
    assert!(api.deployments.lock().unwrap().is_empty());

    let waits = Instant::now().checked_add(Duration::from_secs(60));
    within_deadline(waits, || make_if_waited_for(INSTANCE, || api.make())).unwrap();
    within_deadline(None, || make_if_waited_for(INSTANCE, || api.make())).unwrap();
    assert_eq!(api.deployments.lock().unwrap().len(), 2);
}

/// A remove whose caller has stopped waiting removes nothing, under the
/// lock: nobody hears its answer.
#[test]
fn a_remove_whose_caller_has_stopped_waiting_removes_nothing() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let api = Namespace::default();
    api.make().unwrap();
    let launching = tokio::sync::Mutex::new(());
    let Err(refused) = within_deadline(passed(), || {
        runtime.block_on(remove_in_turn(&api, &launching, None, INSTANCE))
    }) else {
        panic!("its caller has stopped waiting, and it removed");
    };
    assert!(refused.contains("stopped waiting"), "{refused}");
    assert_eq!(api.deployments.lock().unwrap().len(), 1);

    let removed = runtime
        .block_on(remove_in_turn(&api, &launching, None, INSTANCE))
        .unwrap();
    assert_eq!(removed.gone, [format!("r-plugin-{INSTANCE}")]);
}
