//! A plugin's accounts and its owner map (M5 5.1): which of them the
//! conductor is asked about, what a refused one's request does, and one the
//! plugin gains.

use meridian_bus::{Answer, Backend, BusError, Subscription};
use meridian_domain::v1::{BookEntryReply, Envelope, OwnerMapEntry, PluginConfiguration};
use meridian_pb::plugin::v1::plugin_operations_server::PluginOperations;
use meridian_pb::plugin::v1::RecordBreakParams;
use meridian_pb::v1::sidecar_service_server::SidecarService;
use meridian_pb::v1::RegisterRequest;
use tonic::{Code, Request, Status};

use super::*;
use crate::configuration::PLUGIN_CONFIGURATION;

const RECORD_BREAK: &str = "platform.book.command.record-break";

/// The memory bus with the book's members behind it, who answer every break
/// alike.
#[derive(Default)]
struct Broker {
    bus: MemoryBackend,
    /// Each break asked: the owner it was addressed, and its routed tokens.
    sent: Mutex<Vec<String>>,
}

impl Backend for Broker {
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
        self.bus.publish(topic, envelope)
    }
    fn subscribe(&self, pattern: &str) -> Subscription {
        self.bus.subscribe(pattern)
    }
    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
        self.bus.subscribe_shared(pattern, group)
    }
    fn dropped(&self) -> u64 {
        self.bus.dropped()
    }
    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        if topic != RECORD_BREAK {
            return self.bus.request_to(topic, owner, envelope, timeout);
        }
        let mut said = owner.to_string();
        for token in envelope.meta.unwrap_or_default().routed_tokens {
            said += &format!(" {}@{}", token.item, token.epoch);
        }
        self.sent.lock().unwrap().push(said);
        Box::pin(async {
            Ok(Envelope {
                meta: None,
                payload_type: "meridian.v1.BookEntryReply".into(),
                payload: BookEntryReply::default().encode_to_vec(),
            })
        })
    }
}

/// What the conductor holds of the plugin, and the accounts it was asked
/// the owner of.
#[derive(Default)]
struct Conductor {
    /// The accounts it tells the sidecar the plugin reads and writes.
    told: Vec<String>,
    /// The accounts it answers the plugin's lookup of.
    answers: Vec<String>,
    looked_up: Vec<String>,
}

/// An operations plugin's sidecar, routing by its map; ACC-1 and ACC-2 are
/// in P1, which group 1 owns at epoch 4, and no other account exists.
struct Served {
    sidecar: Arc<Sidecar>,
    bus: Arc<Bus>,
    broker: Arc<Broker>,
    conductor: Arc<Mutex<Conductor>>,
}

fn named(accounts: &[&str]) -> Vec<String> {
    accounts.iter().map(|account| account.to_string()).collect()
}

async fn served(told: &[&str], answers: &[&str]) -> Served {
    let broker = Arc::new(Broker::default());
    let backend: Arc<dyn Backend> = broker.clone();
    let clock = Arc::new(meridian_clock::ManualClock::at(1));
    let bus = Arc::new(Bus::single("p-1", backend, clock));
    let conductor = Arc::new(Mutex::new(Conductor {
        told: named(told),
        answers: named(answers),
        looked_up: Vec::new(),
    }));
    let telling = Arc::clone(&conductor);
    bus.serve(PLUGIN_CONFIGURATION, move |_| {
        let told = telling.lock().unwrap().told.clone();
        let reply = PluginConfiguration {
            plugin_instance_id: "p-1".into(),
            read_account_ids: told.clone(),
            write_account_ids: told,
            ..Default::default()
        };
        Ok((
            "meridian.v1.PluginConfiguration".into(),
            reply.encode_to_vec(),
        ))
    });
    let asked = Arc::clone(&conductor);
    bus.serve(READ_OWNER_MAP, move |envelope| {
        let request = ReadOwnerMapRequest::decode(&envelope.payload[..]).unwrap();
        let mut reply = ReadOwnerMapReply {
            map_position: 5,
            generation: 1,
            ..Default::default()
        };
        let account = request.account_id;
        if account.is_empty() {
            reply.shapes = vec![StoreShape {
                store: "bor".into(),
                shape_number: 1,
            }];
        } else {
            let mut conductor = asked.lock().unwrap();
            conductor.looked_up.push(account.clone());
            let exists = ["ACC-1", "ACC-2"].contains(&account.as_str());
            if !conductor.answers.contains(&account) {
                // Told apart here, as the conductor never does: words of it
                // that reached the plugin would say which account exists.
                return Err(format!("not this sender's to read; it exists: {exists}"));
            }
            if exists {
                reply.entries = vec![OwnerMapEntry {
                    store: "bor".into(),
                    item: "P1".into(),
                    owner_segment: "g1".into(),
                    epoch: 4,
                    generation: 1,
                    map_position: 5,
                    ..Default::default()
                }];
            }
        }
        Ok((
            "meridian.v1.ReadOwnerMapReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let identity = Identity::new("p-1", vec!["operations".into()]);
    let sidecar = Arc::new(Sidecar::new(Arc::clone(&bus), "d-1", identity));
    let registering = RegisterRequest {
        schema_version: "v31".into(),
        ..Default::default()
    };
    let registered = sidecar.register(Request::new(registering)).await.unwrap();
    let registered = registered.into_inner();
    assert!(registered.admitted, "{}", registered.refusal_reason);
    let reader = follow(&sidecar).unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert!(reader.map().read_position().is_some());
    Served {
        sidecar,
        bus,
        broker,
        conductor,
    }
}

impl Served {
    /// The plugin records a break of `account`: what it is answered, the
    /// accounts the conductor was asked of for it, and how it was sent.
    async fn breaks(&self, account: &str) -> (Result<(), Status>, Vec<String>, Vec<String>) {
        let answered = self
            .sidecar
            .record_break(Request::new(RecordBreakParams {
                account_id: account.into(),
                business_date: "2026-09-09".into(),
                ..Default::default()
            }))
            .await;
        let looked_up = std::mem::take(&mut self.conductor.lock().unwrap().looked_up);
        let sent = std::mem::take(&mut *self.broker.sent.lock().unwrap());
        (answered.map(|_| ()), looked_up, sent)
    }

    /// The plugin's accounts are changed to these, and the change announced.
    async fn changed(&self, told: &[&str], answers: &[&str]) {
        {
            let mut conductor = self.conductor.lock().unwrap();
            conductor.told = named(told);
            conductor.answers = named(answers);
        }
        let event = PluginConfigurationChangedEvent {
            plugin_instance_id: "p-1".into(),
            ..Default::default()
        };
        let named = "meridian.v1.PluginConfigurationChangedEvent";
        let payload = event.encode_to_vec();
        self.bus
            .publish(PLUGIN_CONFIGURATION_CHANGED, named, payload, None, None)
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// An account the plugin has not is refused by its own sidecar: the
/// conductor is asked nothing of it, though it would answer, and nothing is
/// sent.
#[tokio::test(start_paused = true)]
async fn an_account_outside_the_plugins_scope_asks_the_conductor_nothing() {
    let served = served(&["ACC-1"], &["ACC-1", "ACC-2"]).await;
    let (answered, looked_up, sent) = served.breaks("ACC-2").await;
    assert_eq!(looked_up, [""; 0]);
    assert_eq!(sent, [""; 0]);
    assert_eq!(answered.unwrap_err().code(), Code::PermissionDenied);

    let (answered, looked_up, sent) = served.breaks("ACC-1").await;
    answered.unwrap();
    assert_eq!(looked_up, ["ACC-1"]);
    assert_eq!(sent, ["g1 P1@4"]);
}

/// An account the sidecar still holds and the conductor refuses goes to
/// `any` under no token, and the plugin is answered what the book answers:
/// nothing in either says whether the account exists, or where.
#[tokio::test(start_paused = true)]
async fn an_account_the_conductor_refuses_goes_to_any_whether_it_exists_or_not() {
    let served = served(&["ACC-2", "ACC-9"], &[]).await;
    let mut answers = Vec::new();
    for account in ["ACC-2", "ACC-9"] {
        let (answered, looked_up, sent) = served.breaks(account).await;
        assert_eq!(looked_up, [account]);
        answers.push((format!("{answered:?}"), sent));
    }
    assert_eq!(answers[0], ("Ok(())".to_string(), named(&["any"])));
    assert_eq!(answers[0], answers[1]);
}

/// An account the plugin gains is routed to its owner from the change on,
/// by the same sidecar; and one the conductor refused is asked of it again
/// at its next request, no refusal being kept.
#[tokio::test(start_paused = true)]
async fn an_account_newly_in_scope_is_routed_to_its_owner_without_a_restart() {
    let served = served(&["ACC-1"], &["ACC-1"]).await;
    let (answered, _, sent) = served.breaks("ACC-2").await;
    assert_eq!(answered.unwrap_err().code(), Code::PermissionDenied);
    assert_eq!(sent, [""; 0]);

    served.changed(&["ACC-1", "ACC-2"], &["ACC-1"]).await;
    let (answered, looked_up, sent) = served.breaks("ACC-2").await;
    answered.expect("the account is the plugin's");
    assert_eq!((looked_up, sent), (named(&["ACC-2"]), named(&["any"])));

    served.conductor.lock().unwrap().answers = named(&["ACC-1", "ACC-2"]);
    let (answered, looked_up, sent) = served.breaks("ACC-2").await;
    answered.unwrap();
    assert_eq!((looked_up, sent), (named(&["ACC-2"]), named(&["g1 P1@4"])));
}
