//! The configuration while the conductor is silent, refuses, or announces a
//! change.

use std::sync::{mpsc, Mutex};

use meridian_bus::MemoryBackend;

use super::*;

const T0: i64 = 1_790_000_000_000_000_000;

fn memory() -> Arc<Bus> {
    Arc::new(Bus::single(
        "snaptrade-1",
        Arc::new(MemoryBackend::new()),
        Arc::new(meridian_clock::SystemClock),
    ))
}

fn answer(account: &str) -> meridian_bus::HandlerReply {
    Ok((
        "meridian.v1.PluginConfiguration".into(),
        PluginConfiguration {
            read_account_ids: vec![account.into()],
            ..Default::default()
        }
        .encode_to_vec(),
    ))
}

/// What the conductor does with a read, by how many it had before.
fn conductor(
    bus: &Bus,
    does: impl Fn(usize) -> meridian_bus::HandlerReply + Send + Sync + 'static,
) -> Arc<Mutex<usize>> {
    let asked = Arc::new(Mutex::new(0));
    let counting = Arc::clone(&asked);
    bus.serve(PLUGIN_CONFIGURATION, move |_| {
        let before = {
            let mut asked = counting.lock().unwrap();
            *asked += 1;
            *asked - 1
        };
        does(before)
    });
    asked
}

/// Silent until the sender is let go of, which a test's end does.
fn silence() -> (mpsc::Sender<()>, impl Fn() + Send + Sync + 'static) {
    let (let_go, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    (let_go, move || {
        let _ = held.lock().unwrap().recv();
    })
}

fn accounts(read: Result<PluginConfiguration, Status>) -> Vec<String> {
    read.expect("answered").read_account_ids
}

#[tokio::test(flavor = "multi_thread")]
async fn ten_calls_at_once_with_the_conductor_silent_end_within_one_reads_bound() {
    let bus = memory();
    let (let_go, silent) = silence();
    let asked = conductor(&bus, move |before| {
        if before > 0 {
            silent();
        }
        answer("ACC-1")
    });
    let configuration = Configuration::new(Arc::clone(&bus), "snaptrade-1".into());
    assert_eq!(accounts(configuration.current(T0).await), ["ACC-1"]);

    let stale = T0 + REFRESH_NS + SECOND_NS;
    let calls: Vec<_> = (0..10)
        .map(|_| {
            let configuration = configuration.clone();
            tokio::spawn(async move { configuration.current(stale).await })
        })
        .collect();
    let every = async {
        for call in calls {
            assert_eq!(accounts(call.await.unwrap()), ["ACC-1"], "as last read");
        }
    };
    meridian_clock::within(Duration::from_secs(7), every)
        .await
        .expect("each within one read's 5 seconds");
    assert_eq!(*asked.lock().unwrap(), 2, "one read between them");
    drop(let_go);
}

#[tokio::test(start_paused = true)]
async fn a_read_that_failed_is_made_again_a_few_seconds_later_and_not_before() {
    let bus = memory();
    let asked = conductor(&bus, |before| match before {
        1 => Err("the conductor is down".into()),
        0 => answer("ACC-1"),
        _ => answer("ACC-2"),
    });
    let configuration = Configuration::new(Arc::clone(&bus), "snaptrade-1".into());
    assert_eq!(accounts(configuration.current(T0).await), ["ACC-1"]);

    let stale = T0 + REFRESH_NS + SECOND_NS;
    for _ in 0..3 {
        assert_eq!(accounts(configuration.current(stale).await), ["ACC-1"]);
    }
    assert_eq!(*asked.lock().unwrap(), 2, "refused once, and remembered");
    meridian_clock::wait(Duration::from_secs(5)).await;
    assert_eq!(accounts(configuration.current(stale).await), ["ACC-2"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_change_announced_while_a_read_is_under_way_wins() {
    let bus = memory();
    let (let_go, silent) = silence();
    let (asking, began) = mpsc::channel();
    let asked = conductor(&bus, move |before| {
        if before > 0 {
            return answer("AFTER");
        }
        asking.send(()).unwrap();
        silent();
        answer("BEFORE")
    });
    let configuration = Configuration::new(Arc::clone(&bus), "snaptrade-1".into());
    let mut changes = configuration.changes();
    let first = configuration.clone();
    let first = tokio::spawn(async move { first.current(T0).await });
    tokio::task::spawn_blocking(move || began.recv().unwrap())
        .await
        .unwrap();

    bus.publish(
        PLUGIN_CONFIGURATION_CHANGED,
        "meridian.v1.PluginConfigurationChangedEvent",
        PluginConfigurationChangedEvent {
            plugin_instance_id: "snaptrade-1".into(),
            changed_at_ns: 1,
        }
        .encode_to_vec(),
        None,
        None,
    )
    .unwrap();
    let soon = Duration::from_secs(2);
    meridian_clock::within(soon, changes.changed())
        .await
        .expect("heard while the read is under way")
        .unwrap();
    let after = meridian_clock::within(soon, configuration.current(T0))
        .await
        .expect("not held up by the read the change overtook");
    assert_eq!(accounts(after), ["AFTER"]);
    assert_eq!(accounts(first.await.unwrap()), ["AFTER"]);

    // What the first read brings back, late, changes nothing.
    drop(let_go);
    meridian_clock::wait(Duration::from_millis(100)).await;
    assert_eq!(accounts(configuration.current(T0).await), ["AFTER"]);
    assert_eq!(*asked.lock().unwrap(), 2);
}
