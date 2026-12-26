//! The bus over a broker. Decision 010.
//!
//! Everything above [`Backend`] is unchanged: routing rules, correlation and
//! the topic grammar are the bus's, and this carries bytes between processes.
//! That is the bargain 010 struck — the contract stays ours and the transport
//! is somebody else's problem, solved by people who have clustered one for a
//! decade.
//!
//! # The grammar maps exactly
//!
//! Our `*` is one segment and NATS' `*` is one token; our `**` is a tail of
//! one or more and NATS' `>` is the same. Nothing here has to approximate a
//! pattern, which is the kind of translation that quietly delivers a message
//! nobody subscribed to.
//!
//! # At-most-once, still
//!
//! A publish hands the bytes to the client and does not wait for them to
//! leave. A subscriber whose queue is full loses the message, alone, exactly
//! as in memory: the newest is dropped and counted, on the subscription and
//! on the backend, and the broker's stream for that subscription keeps being
//! drained so nothing backs up behind it. What changes is that a message can also be lost between
//! processes, which is the same guarantee said out loud rather than a weaker
//! one.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use meridian_domain::v1::Envelope;
use prost::Message as _;
use tokio::sync::mpsc;
use tokio::sync::Notify;

use crate::backend::{Answer, Backend, BusError, Delivery, DropCount, Handler, Subscription};
use crate::topic;

mod address;
mod owned;
mod refused;
mod subscribing;
mod unanswered;
pub use address::INTERNAL_TLS_CA;
use address::{credential_in, redacted};

/// Same bound as the in-memory backend, and for the same reason: a subscriber
/// that has stopped consuming is noticed rather than hidden behind a backlog.
const SUBSCRIBER_QUEUE: usize = 1024;

/// Where a refusal travels. Not in the payload, because the payload is the
/// answer's shape and a refusal is not an answer of that shape.
pub(crate) const REFUSAL_HEADER: &str = "Meridian-Refusal";

/// Words carried in a header, on one line: a header's value may hold no
/// line break, and the client panics on one, so the answer is never sent and
/// its caller waits out its whole timeout (step 3d; CI 43621875619, a
/// database's error with its DETAIL line). Each line break read as a space.
pub fn header_words(words: &str) -> String {
    words.replace("\r\n", " ").replace(['\r', '\n'], " ")
}

/// How long a request's caller waits for its answer, in milliseconds, carried
/// beside the request as gRPC's own `grpc-timeout` is: relative, so no two
/// clocks are compared. The answering side holds a read to its `read_after`
/// no longer than its caller waits (contract v30, ruled 2026-11-10).
pub(crate) const TIMEOUT_HEADER: &str = "Meridian-Timeout-Ms";

/// How often a client asks its server to hand a message back to it, and how
/// long it waits for it before moving to another server (step 3b): the
/// servers' 2 s rule for a client, said from the client's side. A server
/// cut off from its clients, or on a node that stopped, sends no reset and
/// no error, and the library's own ping is put off by every message the
/// client sends, so a client that publishes often never pings at all
/// ([`UNWRITTEN`] is what is left for it). Meanwhile its subscriptions, a writer's change log among
/// them, are served by nobody. The round trip is on an inbox of its own,
/// under its credential's prefix ([`crate::inbox`]).
const HEARTBEAT: Duration = Duration::from_secs(1);
const UNANSWERED: Duration = Duration::from_secs(2);

/// How long the client library waits, having taken nothing from this client
/// and heard nothing from its server, before it pings the server itself; at
/// the third ping unanswered it gives the connection up. The heartbeat
/// cannot: it moves the client by asking the library to, which takes
/// nothing it is asked while it holds more than it can write -- a
/// publisher's messages, to a server that stopped. Three are within
/// [`HEARTBEAT`] and twice [`UNANSWERED`]; one outlasts a heartbeat.
/// Counted from the last thing the library took or heard, not from the
/// server's stopping: a client whose library goes on taking what it is
/// asked is the heartbeat's to move.
const UNWRITTEN: Duration = Duration::from_millis(1500);

/// How long [`Backend::subscribed`] waits for the subscriptions to be made,
/// and then for the broker's answer: a caller asks again.
const SUBSCRIBED_WITHIN: Duration = Duration::from_secs(5);

pub struct NatsBackend {
    client: async_nats::Client,

    /// The runtime this was built on, so a synchronous `publish` can hand work
    /// to it. Captured rather than created: two runtimes in one process is a
    /// deadlock waiting for an afternoon nobody has.
    handle: tokio::runtime::Handle,

    sequences: Mutex<HashMap<String, u64>>,

    /// Shared with every subscription's forwarding task, which is where a
    /// drop happens.
    dropped: Arc<AtomicU64>,

    /// What `publish` hands the broker, in the order it was published: one
    /// task takes each in turn, so a publisher's messages reach the broker,
    /// and so each subscriber, in the order they were sent. A batch of the
    /// lake's trades is heard in its sequence (contract v19), which a task
    /// per message did not keep.
    outbox: mpsc::UnboundedSender<(String, Vec<u8>)>,

    /// The client's heartbeat, stopped with it.
    heartbeat: tokio::task::AbortHandle,

    /// Every live subscription's drop count, each counted a loss when the
    /// connection is lost (the resilience spec's section 10a).
    listening: Arc<Listening>,

    /// The subscriptions asked for and not yet made at the broker, and
    /// those never made, by subject ([`Backend::subscribed`];
    /// `nats/subscribing.rs`).
    subscriptions: Arc<subscribing::Subscriptions>,

    /// The subscriptions a server of the broker refused, counted on the
    /// connection each refusal was said on: sent again on the next, where
    /// a server holding the grants takes them (`nats/refused.rs`).
    refused: Arc<refused::Refused>,

    /// What this member has left to its group's other members
    /// ([`Backend::withdraw`]); every offer and shared subscription
    /// watches it.
    withdrawn: Arc<tokio::sync::watch::Sender<Option<crate::backend::Withdrawn>>>,

    /// The URL it connected by, for a connection of its own to each other
    /// server of the broker's cluster ([`Backend::subscribed`]).
    url: String,

    /// Its sender segment, and the owner values it serves (M5 4.1, 4.2).
    owned: owned::Owned,

    /// The requests delivered here and not answered yet (M5 5.5).
    unanswered: Arc<unanswered::Unanswered>,

    /// The bus's clock, once the bus is made with it
    /// ([`Backend::keep_time_by`]): what the sender check's drops are
    /// logged by (M5 3.4).
    clock: Arc<std::sync::OnceLock<Arc<dyn meridian_clock::Clock>>>,
}

/// Every live subscription's drop count, so a connection lost counts a loss
/// on each (the resilience spec's section 10a; decisions/024's at-most-once
/// deliveries). Whatever the broker held for them while the connection was
/// down -- a slow consumer cut off at `broker.limits.maxPending`, a server
/// lost -- is gone, and the library's reconnection and resubscription say
/// nothing of it. Counted, a sidecar puts a `Lost` in its plugin's stream
/// and the plugin reads again from the store, as after any loss.
#[derive(Default)]
struct Listening(Mutex<Vec<std::sync::Weak<AtomicU64>>>);

impl Listening {
    /// Those gone are let go whenever the list is full, before it grows: it
    /// holds no more than twice the subscriptions live, however many were
    /// ever made.
    fn hold(&self, count: &DropCount) {
        let mut held = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if held.len() == held.capacity() {
            held.retain(|weak| weak.strong_count() > 0);
        }
        held.push(count.weak());
    }

    /// A loss counted on every subscription still live, those gone let go:
    /// how many it was counted on.
    fn lost(&self) -> u64 {
        let mut held = self
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        held.retain(|weak| match weak.upgrade() {
            Some(count) => {
                count.fetch_add(1, Ordering::Relaxed);
                true
            }
            None => false,
        });
        held.len() as u64
    }
}

impl Drop for NatsBackend {
    fn drop(&mut self) {
        self.heartbeat.abort();
    }
}

impl NatsBackend {
    /// How often its client hands itself a message by its server.
    pub const HEARTBEAT: Duration = HEARTBEAT;
    /// How long it waits for one before moving to another server.
    pub const UNANSWERED: Duration = UNANSWERED;

    /// Connect, or say why not.
    ///
    /// The credential is in the URL, because that is where a broker's client
    /// expects it and inventing a second way to pass one would be a second
    /// place for it to be wrong. What matters is where the URL comes from: a
    /// file mounted into this container alone, which the plugin beside it has
    /// no mount for. Containers in a pod share a network namespace and not a
    /// filesystem, and that is the whole of the boundary decision 010 rests
    /// on.
    ///
    /// Must be called from a Tokio runtime: the handle it captures is what
    /// lets the synchronous half of [`Backend`] reach an async client.
    pub async fn connect(url: &str) -> Result<Self, BusError> {
        let (options, address) = credential_in(url);
        let listening = Arc::new(Listening::default());
        let dropped = Arc::new(AtomicU64::new(0));
        let refused = Arc::new(refused::Refused::default());
        let options = options.event_callback({
            let (listening, dropped) = (Arc::clone(&listening), Arc::clone(&dropped));
            let refused = Arc::clone(&refused);
            move |event| {
                let (listening, dropped) = (Arc::clone(&listening), Arc::clone(&dropped));
                let refused = Arc::clone(&refused);
                async move {
                    // A subscription or a publish the server refused --
                    // this member's login may not subscribe or ask there --
                    // is said so here, and nowhere else: counted on this
                    // connection (`nats/refused.rs`), so the member never
                    // says it serves a topic the broker does not hold for
                    // it.
                    refused.heard(&event);
                    if matches!(event, async_nats::Event::Disconnected) {
                        let lost = listening.lost();
                        dropped.fetch_add(lost, Ordering::Relaxed);
                        tracing::warn!(
                            subscriptions = lost,
                            "the connection to the broker was lost: what it held for each \
                             subscription meanwhile is counted lost, and read again"
                        );
                    }
                }
            }
        });
        let client = options
            .connect(&address)
            .await
            .map_err(|failed| BusError::HandlerFailed {
                topic: redacted(url),
                detail: failed.to_string(),
            })?;
        refused.of(client.statistics());
        let heartbeat = tokio::spawn(heartbeat(client.clone())).abort_handle();

        let (outbox, mut sending) = mpsc::unbounded_channel::<(String, Vec<u8>)>();
        let publishing = client.clone();
        tokio::spawn(async move {
            while let Some((subject, bytes)) = sending.recv().await {
                if let Err(failed) = publishing.publish(subject.clone(), bytes.into()).await {
                    tracing::warn!(topic = subject, %failed, "the broker did not take a message");
                }
            }
        });
        Ok(Self {
            client,
            handle: tokio::runtime::Handle::current(),
            sequences: Mutex::new(HashMap::new()),
            dropped,
            outbox,
            heartbeat,
            listening,
            subscriptions: Arc::default(),
            refused,
            withdrawn: Arc::new(tokio::sync::watch::channel(None).0),
            url: url.to_string(),
            owned: owned::Owned::new(url),
            unanswered: Arc::default(),
            clock: Arc::default(),
        })
    }

    /// Give up this connection and make it again, as the heartbeat does on
    /// a server that stopped answering: every subscription is counted a
    /// loss, and resubscribed.
    pub async fn reconnect(&self) -> Result<(), BusError> {
        self.client
            .force_reconnect()
            .await
            .map_err(|failed| BusError::HandlerFailed {
                topic: "the broker".into(),
                detail: failed.to_string(),
            })
    }

    /// A client of its own on the broker the URL names, with its credential,
    /// for a component that speaks to JetStream itself (step 3b: the
    /// analytics units' work queue). Everything else goes by the bus.
    /// Its heartbeat runs as long as the process does.
    pub async fn client(url: &str) -> Result<async_nats::Client, BusError> {
        let (options, address) = credential_in(url);
        let client = options
            .connect(&address)
            .await
            .map_err(|failed| BusError::HandlerFailed {
                topic: redacted(url),
                detail: failed.to_string(),
            })?;
        tokio::spawn(heartbeat(client.clone()));
        Ok(client)
    }

    /// Our pattern as a NATS subject.
    ///
    /// Only the tail wildcard differs, and the grammar already restricts `**`
    /// to the tail, so this cannot produce a subject that means something else.
    pub fn subject(pattern: &str) -> String {
        if let Some(head) = pattern.strip_suffix(".**") {
            format!("{head}.>")
        } else if pattern == "**" {
            ">".to_string()
        } else {
            pattern.to_string()
        }
    }

    fn next_sequence(&self, topic: &str) -> u64 {
        let mut sequences = self.sequences.lock().expect("sequence lock poisoned");
        let entry = sequences.entry(topic.to_string()).or_insert(0);
        *entry += 1;
        *entry
    }
}

/// Hand a message to this client by its server every [`HEARTBEAT`]; where
/// none comes back ([`answered`]), move to another server. Ends when the
/// client does.
///
/// What is bounded is the deciding: within [`HEARTBEAT`] and twice
/// [`UNANSWERED`] of a server's silence. The moving is the client
/// library's. Asked to, it moves when it takes the asking, in its turn
/// behind everything the client had queued before it; unasked
/// ([`Heard::Unwritten`]), at its own third ping ([`UNWRITTEN`]). Either
/// way it drops all it held to write -- up to 64 KiB and the sixteen
/// messages it takes at a time on top, whole messages and no mere end of
/// one -- which nothing counts: a known gap.
async fn heartbeat(client: async_nats::Client) {
    use async_nats::connection::State;

    let inbox = client.new_inbox();
    let Ok(mut back) = client.subscribe(inbox.clone()).await else {
        return;
    };
    let mut sent: u64 = 0;
    // The connection last asked to move, by the library's count of them.
    let mut asked = None;
    loop {
        tokio::time::sleep(HEARTBEAT).await;
        // Already moving: the library reconnects, and resubscribes this.
        if client.connection_state() != State::Connected {
            continue;
        }
        sent += 1;
        match answered(&client, &inbox, &mut back, sent).await {
            Heard::Back => {}
            Heard::Gone => return,
            Heard::Silent(connection) if client.connection_state() == State::Connected => {
                // Asked once, the library has the asking, in its turn. A
                // second, behind what the client queued since, is taken
                // by its next connection (review 231c, finding 4). Nor is
                // one made since the verdict asked for the one judged.
                let now = client.statistics().connects.load(Ordering::Relaxed);
                if now != connection || asked.replace(connection) == Some(connection) {
                    continue;
                }
                tracing::warn!(
                    server = %client.server_info().server_name,
                    "the broker's server did not answer within {} s: moving to another",
                    UNANSWERED.as_secs()
                );
                if client.force_reconnect().await.is_err() {
                    return;
                }
            }
            // Asked now, the library would take the asking on its next
            // connection, and give that one up for it.
            Heard::Unwritten if client.connection_state() == State::Connected => {
                tracing::warn!(
                    server = %client.server_info().server_name,
                    "the broker's server takes nothing of what this client has to write: \
                     the client library gives it up at its third ping unanswered"
                );
            }
            Heard::Silent(_) | Heard::Unwritten => {}
        }
    }
}

/// What became of one heartbeat.
enum Heard {
    Back,
    /// The client is gone, and with it what this watched.
    Gone,
    /// The message did not come back, and the client library takes what
    /// it is asked, or is still writing what it took: on the connection
    /// of this number, by the library's count of them.
    Silent(u64),
    /// The message did not come back, and the client library takes nothing
    /// and writes nothing: it holds more than it can write, to a server
    /// that stopped ([`UNWRITTEN`]).
    Unwritten,
}

/// What became of heartbeat `sent`, looked for in `back`.
///
/// The heartbeat's message is queued behind whatever the client was already
/// sending. Counting [`UNANSWERED`] from the queueing gave up a connection
/// whose server was answering, and the client drops what it had not
/// finished writing when it does, counted by nobody (CI 48930736324, the
/// last of 512 messages). So the message is given [`UNANSWERED`] from when
/// the library's flush says what the client had queued left it, where that
/// is within [`UNANSWERED`] of the heartbeat's start. That is not to say
/// reached the server, nor even written: the library's flush also resolves
/// where its last write wrote nothing, with the message still held.
///
/// Twice [`UNANSWERED`] bounds all of it, the queueing included, whatever
/// the client is sending, the message watched for throughout: one that
/// comes back while the client is still writing counts at once. What was
/// queued leaving within the first [`UNANSWERED`] begins the second there;
/// leaving later, the message has what is left of the second, which may be
/// nothing. A server that reads and never answers is given up by the end
/// (review 231), and so is one whose client takes longer than that to
/// write what it had queued, though it answers.
///
/// Where the message did not come back, the client library is asked to
/// move only if it took a published message, or the kernel took any of
/// what it holds, in the last eighth of the second [`UNANSWERED`] (a
/// sixteenth of the whole wait), at whose start it is handed this one once
/// more, so that a client sending nothing else, or only asking, gives it
/// one to take (review 231b, finding 5). That it took one then does not
/// say it will take the asking: the one taken may be the one that filled
/// it, a known gap, narrowed and not closed. Asked to move, the library moves when it
/// takes the asking. One that holds more than it can write, to a server
/// that takes none of it, takes nothing, and an asking left queued is taken
/// by its next connection, which it then gives up, and what the client was
/// writing to it (review 231b, finding 4). That it took a message earlier
/// in the wait does not say it takes one now: it may have filled since.
///
/// A wait in which the library made another connection judges neither:
/// the one before dropped this message with what it held, and the one
/// made is not to be given up for it (review 231c, finding 4).
async fn answered(
    client: &async_nats::Client,
    inbox: &str,
    back: &mut async_nats::Subscriber,
    sent: u64,
) -> Heard {
    use futures_util::StreamExt as _;

    // What the library has taken of the client's published messages, and
    // what the kernel has taken from the library, counted in the same
    // bytes. A request is not in them, and its count is not read: where
    // requests alone were taken late, the library has just filled, and
    // would not take the asking. What moves a client that only asks is
    // the message handed once more below, a publish (review 231b, finding
    // 5; review 231c, finding 2).
    let moved = || client.statistics().out_bytes.load(Ordering::Relaxed);
    let connects = || client.statistics().connects.load(Ordering::Relaxed);
    let connection = connects();
    let message = || sent.to_be_bytes().to_vec().into();
    // This one back, past any a slow server handed back late.
    let back = async {
        while let Some(message) = back.next().await {
            if message.payload.as_ref() == sent.to_be_bytes() {
                return Heard::Back;
            }
        }
        Heard::Gone
    };
    let leaving = async {
        let queued = client.publish(inbox.to_string(), message()).await.is_ok();
        if queued {
            let _ = client.flush().await;
        }
        queued
    };
    // Waits for room among what the client had queued, where that is full:
    // a library that takes any of it makes room.
    let once_more = async {
        let _ = client.publish(inbox.to_string(), message()).await;
    };
    tokio::pin!(back, leaving, once_more);
    let late = UNANSWERED / 8;
    let (mut left, mut handed, before) = (false, false, moved());
    let mut lately = before;
    for (wait, within) in [UNANSWERED, UNANSWERED - late, late]
        .into_iter()
        .enumerate()
    {
        let last = wait == 2;
        if last {
            lately = moved();
        }
        let waited = tokio::time::timeout(within, async {
            loop {
                tokio::select! {
                    biased;
                    heard = &mut back => break Some(heard),
                    queued = &mut leaving, if !left => {
                        // Not sent, so not judged: the next heartbeat is.
                        if !queued {
                            break Some(Heard::Back);
                        }
                        left = true;
                        if wait == 0 {
                            break None;
                        }
                    }
                    _ = &mut once_more, if last && !handed => handed = true,
                }
            }
        })
        .await;
        match waited {
            Ok(Some(heard)) => return heard,
            Ok(None) => {}
            // Nothing taken and nothing written for the whole of it, the
            // heartbeat's own message among what was not.
            Err(_) if wait == 0 && !left && moved() == before => {
                return if connects() == connection {
                    Heard::Unwritten
                } else {
                    Heard::Back
                };
            }
            Err(_) => {}
        }
    }
    if connects() != connection {
        Heard::Back
    } else if moved() == lately {
        Heard::Unwritten
    } else {
        Heard::Silent(connection)
    }
}

impl Backend for NatsBackend {
    /// As the broker says it; its default where it states none.
    fn payload_most(&self) -> usize {
        match self.client.server_info().max_payload {
            0 => 1024 * 1024,
            most => most,
        }
    }

    /// Publish, without waiting for the broker.
    ///
    /// The sequence returned is this publisher's own count for the topic, not
    /// a position in a broker-wide order: core NATS has no such number, and
    /// inventing one here would be a lie a reader could act on. A total order
    /// is a JetStream property and arrives with the workflow that needs it.
    fn publish(&self, topic: &str, envelope: Envelope) -> Result<u64, BusError> {
        if !topic::is_publishable(topic) {
            return Err(BusError::NotPublishable(topic.to_string()));
        }

        let sequence = self.next_sequence(topic);
        let bytes = envelope.encode_to_vec();

        // Queued rather than awaited: publish is synchronous above this
        // trait, and blocking a caller on a broker round trip would make every
        // publisher wait for the slowest link in the deployment. One queue,
        // taken in order, so what is published in order arrives in order.
        if self.outbox.send((topic.to_string(), bytes)).is_err() {
            tracing::warn!(
                topic,
                "the broker's publishing task has stopped; a message was not sent"
            );
        }

        Ok(sequence)
    }

    fn subscribe(&self, pattern: &str) -> Subscription {
        self.listen(pattern, None)
    }

    /// Ask whoever serves this topic, wherever they are.
    ///
    /// The broker knows whether anybody is listening, which is what keeps
    /// "nobody serves this" apart from "nobody answered in time". Those are
    /// different problems to whoever is holding a pager: one is a deployment
    /// missing a component, the other is a component that is too slow or gone.
    fn request<'a>(&'a self, topic: &'a str, envelope: Envelope, timeout: Duration) -> Answer<'a> {
        self.ask(topic, envelope, timeout, None, crate::routing::ANY)
    }

    /// The same, addressed to the owner segment `owner` (M5 4.2).
    fn request_to<'a>(
        &'a self,
        topic: &'a str,
        owner: &'a str,
        envelope: Envelope,
        timeout: Duration,
    ) -> Answer<'a> {
        self.ask(topic, envelope, timeout, None, owner)
    }

    /// The same, addressed to writer group `group` (step 3d, approved
    /// 2026-11-12): [`crate::owners::WRITER_GROUP_HEADER`] beside the
    /// timeout, so every other group's member leaves it unanswered.
    fn request_to_group<'a>(
        &'a self,
        topic: &'a str,
        envelope: Envelope,
        timeout: Duration,
        group: u32,
    ) -> Answer<'a> {
        self.ask(topic, envelope, timeout, Some(group), crate::routing::ANY)
    }

    /// Offer a local handler's answer to writer group `group` alone.
    fn serve_group(&self, topic: &str, queue: &str, group: u32, handler: Handler) {
        self.offer(topic, queue, handler, None, Some(group), None);
    }

    /// Offer `topic` to requests addressed `owner`, in a queue group of
    /// that owner's own, until [`Backend::leave_owner`].
    fn serve_owner(&self, topic: &str, group: &str, owner: &str, handler: Handler) {
        let left = self.owned.serving(owner);
        let queue = format!("{group}.{owner}");
        self.offer_to(topic, &queue, handler, None, None, None, (owner, left));
    }

    fn leave_owner(&self, owner: &str) {
        self.owned.leave(owner);
    }

    fn answered(&self, at_most: Duration) -> crate::backend::Unanswered<'_> {
        Box::pin(self.answers_given(at_most))
    }

    fn send_as(&self, sender: &str) {
        self.owned.send_as(sender);
    }

    fn keep_time_by(&self, clock: Arc<dyn meridian_clock::Clock>) {
        let _ = self.clock.set(clock);
    }
    /// Offer a local handler's answer to callers in other processes.
    fn serve(&self, topic: &str, group: &str, handler: Handler) {
        self.offer(topic, group, handler, None, None, None);
    }

    /// The same, each request another writer group owns passed to it first.
    fn serve_routed(
        &self,
        topic: &str,
        group: &str,
        handler: Handler,
        route: crate::backend::PreRoute,
    ) {
        self.offer(topic, group, handler, None, None, Some(route));
    }

    /// The same, signalling once each answer is on the wire.
    fn serve_delivered(&self, topic: &str, group: &str, handler: Handler, delivered: Arc<Notify>) {
        self.offer(topic, group, handler, Some(delivered), None, None);
    }

    /// One of a queue group at the broker (contract v25): each message to one
    /// member of the group.
    fn subscribe_shared(&self, pattern: &str, group: &str) -> Subscription {
        self.listen(pattern, Some(group.to_string()))
    }

    fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn withdraw(&self, what: crate::backend::Withdrawn) {
        self.withdrawn.send_replace(Some(what));
    }

    /// Every subscription asked for so far made at the broker, and every
    /// server of the broker shown to hold them.
    ///
    /// **Made.** Each is sent on this connection in order. One whose task
    /// never ran is never sent: with any, this is refused for good (stage
    /// T's review, finding 5). One a server refused is refused on that
    /// connection: with any refused on the connection asked on, this is
    /// refused, and the member does not say it serves. The client sends
    /// every subscription again on each connection it makes, so on one to
    /// a server that holds the grants none is refused and this returns,
    /// with no restart (`nats/refused.rs`, which also states what is not
    /// covered: a grant widened on a connection that stays).
    ///
    /// **Held by the server it is connected to.** A message of this
    /// client's own, published after them to a subject subscribed after
    /// them and heard back, went through that server after it took every
    /// one.
    ///
    /// **Held by every other server** (finding 5: a caller connected to
    /// another server of a three-server broker was told nothing serves
    /// while its server had not yet heard of the subscriptions). NATS
    /// gives a subscriber no acknowledgement that interest has reached the
    /// other servers of a cluster, so it is shown by a round trip through
    /// each: on a connection of its own to each server the broker
    /// advertises (`connect_urls` in its INFO), the same subject is asked,
    /// and this client's subscription answers. A server routes a request
    /// only once it holds the interest, and answers "no responders" at
    /// once where it does not; and a server sends its clients' interest to
    /// each other server on one route, in the order it took it, so the
    /// last subscription heard there says every one before it is. A server
    /// that cannot be reached routes nobody's call either, and is passed
    /// over; one that is reached and does not hold the subscription yet
    /// refuses this, and the member asks again.
    fn subscribed(&self) -> crate::backend::Settled<'_> {
        Box::pin(self.settled(None))
    }

    /// As [`Backend::subscribed`], refusals judged of `topic`'s alone.
    fn subscribed_to<'a>(&'a self, topic: &'a str) -> crate::backend::Settled<'a> {
        Box::pin(async move { self.settled(Some(&Self::subject(topic))).await })
    }

    fn refused(&self, topic: &str) -> crate::backend::Refusals {
        crate::backend::Refusals {
            lost: self.client.connection_state() != async_nats::connection::State::Connected,
            ..self.refusals_of(topic)
        }
    }

    fn reconnect(&self) -> crate::backend::Settled<'_> {
        Box::pin(NatsBackend::reconnect(self))
    }
}

impl NatsBackend {
    /// What [`Backend::subscribed`] and [`Backend::subscribed_to`] answer:
    /// every subscription judged, or `subject`'s alone; one not known yet
    /// apart from one refused (`nats/subscribing.rs`).
    async fn settled(&self, subject: Option<&str>) -> Result<(), BusError> {
        let unsettled = |detail: String| BusError::Unsettled { detail };
        tokio::time::timeout(SUBSCRIBED_WITHIN, self.subscriptions.made(subject))
            .await
            .map_err(|_| unsettled("its subscriptions were not made in time".into()))?
            .map_err(|_| unsettled("the connection is gone".into()))?;
        let connection = self.refused.connection();
        let inbox = self.client.new_inbox();
        let mut back = self
            .client
            .subscribe(inbox.clone())
            .await
            .map_err(|failed| unsettled(failed.to_string()))?;
        self.said_past(&inbox, &mut back).await?;
        // One dropped by the client library's full queue is no verdict: the
        // broker is asked of that subject alone, the queue read by now.
        if let Some(subject) = subject.filter(|subject| self.refused.may_have_dropped(subject)) {
            let refused = Arc::clone(&self.refused);
            Self::ask_alone(self.client.clone(), refused, subject.to_string()).await;
            self.said_past(&inbox, &mut back).await?;
            if self.refused.unsure(subject) {
                return Err(unsettled("the broker's refusals were not all read".into()));
            }
        }
        let unmade = self.subscriptions.never_made(subject);
        if unmade > 0 {
            return Err(BusError::HandlerFailed {
                topic: "the broker".into(),
                detail: format!(
                    "{unmade} of its subscriptions were never sent to the broker, and are \
                     never sent later: this member does not serve"
                ),
            });
        }
        // Judged on one connection: what was heard back above went
        // through the server the refusals counted are of.
        match self.refused.judged(connection, subject) {
            Ok(()) => {}
            Err(refused::Judged::Again(detail)) => return Err(unsettled(detail)),
            Err(refused::Judged::Refused(detail)) => {
                return Err(BusError::HandlerFailed {
                    topic: "the broker".into(),
                    detail,
                })
            }
        }
        self.held_by_every_server(&inbox, &mut back).await
    }
}

impl NatsBackend {
    /// What [`Backend::answered`] answers. First every subscription told to
    /// leave has ended, so what this client had received is counted; then
    /// the broker has answered past the leaving, a message of this client's
    /// own heard back, so it delivers no more to them; then what was
    /// delivered until now is answered.
    async fn answers_given(&self, at_most: Duration) -> usize {
        let until = meridian_clock::moment() + at_most;
        let left = async {
            self.owned.all_left().await;
            let inbox = self.client.new_inbox();
            let mut back = self.client.subscribe(inbox.clone()).await.ok()?;
            self.client.publish(inbox, Vec::new().into()).await.ok()?;
            self.client.flush().await.ok()?;
            futures_util::StreamExt::next(&mut back).await.map(|_| ())
        };
        if !matches!(meridian_clock::by(until, left).await, Ok(Some(()))) {
            tracing::warn!("the broker did not say it had this member's leaving of its topics");
        }
        let mark = self.unanswered.so_far();
        let _ = meridian_clock::by(until, self.unanswered.all_before(mark)).await;
        self.unanswered.before(mark)
    }

    /// Until the broker has answered past every subscription sent to it,
    /// by a message to `inbox` heard on `back`, and what it refused before
    /// that is counted.
    async fn said_past(
        &self,
        inbox: &str,
        back: &mut async_nats::Subscriber,
    ) -> Result<(), BusError> {
        let unsettled = |detail: String| BusError::Unsettled { detail };
        self.client
            .publish(inbox.to_string(), Vec::new().into())
            .await
            .map_err(|failed| unsettled(failed.to_string()))?;
        self.client
            .flush()
            .await
            .map_err(|failed| unsettled(failed.to_string()))?;
        match tokio::time::timeout(SUBSCRIBED_WITHIN, futures_util::StreamExt::next(back)).await {
            Ok(Some(_)) => {}
            Ok(None) => return Err(unsettled("the connection is gone".into())),
            Err(_) => {
                return Err(unsettled(
                    "the broker did not answer once the subscriptions were sent".into(),
                ))
            }
        }
        // A subscription the server refused is said after the fact, on
        // the client's events, which a task of its own reads: given a
        // moment to be counted. The server said it before it sent the
        // message heard above.
        tokio::time::sleep(refused::REFUSALS_COUNTED_WITHIN).await;
        Ok(())
    }

    /// `probe`, which this client is subscribed to as `back`, asked through
    /// every server the broker advertises, each on a connection of its own,
    /// and answered here ([`Backend::subscribed`]).
    async fn held_by_every_server(
        &self,
        probe: &str,
        back: &mut async_nats::Subscriber,
    ) -> Result<(), BusError> {
        let info = self.client.server_info();
        let (_, first) = credential_in(&self.url);
        let scheme = first
            .first()
            .and_then(|address| address.split_once("://"))
            .map_or("nats", |(scheme, _)| scheme)
            .to_string();
        for advertised in &info.connect_urls {
            let address = match advertised.split_once("://") {
                Some(_) => advertised.clone(),
                None => format!("{scheme}://{advertised}"),
            };
            let (options, _) = credential_in(&self.url);
            let other = match options
                .ignore_discovered_servers()
                .connection_timeout(OTHER_SERVER_WITHIN)
                .connect(&address)
                .await
            {
                Ok(other) => other,
                Err(failed) => {
                    tracing::debug!(%failed, "a server of the broker was not reached: passed over");
                    continue;
                }
            };
            let server = other.server_info().server_name;
            if other.server_info().server_id == info.server_id {
                continue;
            }
            SERVERS_ASKED.fetch_add(1, Ordering::Relaxed);
            let asked = other.send_request(
                probe.to_string(),
                async_nats::Request::new()
                    .payload(Vec::new().into())
                    .timeout(Some(SUBSCRIBED_WITHIN)),
            );
            tokio::pin!(asked);
            let answered = loop {
                tokio::select! {
                    answered = &mut asked => break answered,
                    Some(message) = futures_util::StreamExt::next(back) => {
                        if let Some(reply) = message.reply {
                            let _ = self.client.publish(reply, Vec::new().into()).await;
                        }
                    }
                }
            };
            if let Err(failed) = answered {
                return Err(BusError::Unsettled {
                    detail: format!(
                        "its server {server} does not hold this member's subscriptions yet ({failed})"
                    ),
                });
            }
        }
        Ok(())
    }
}

/// The other servers asked so far, by every backend of this process.
static SERVERS_ASKED: AtomicU64 = AtomicU64::new(0);

/// How many times another server of the broker's cluster was asked whether
/// it holds a member's subscriptions ([`Backend::subscribed`]): what a test
/// reads to see the round trip went through each.
pub fn servers_asked() -> u64 {
    SERVERS_ASKED.load(Ordering::Relaxed)
}

/// How long another server of the broker is given to take a connection and
/// answer, before it is passed over as one that routes nobody's call.
const OTHER_SERVER_WITHIN: Duration = Duration::from_secs(2);

/// End a subscription at the broker, what it had already sent still read:
/// a drain (M5 5.5). An `unsubscribe` drops the subscription here at once, and
/// what the broker sends before it hears so is lost, its asker unanswered. The
/// client keeps a drained one until its next turn, so nothing here asks a
/// turn of it: no flush.
// INTERIM(v33): the client ends a drained subscription at its next turn and not when the broker has answered, so what the broker sends between the two is lost, at an owner value or at any alike, its asker told nothing until its deadline and answered when it asks again, and a connection made again in that turn leaves a subscription nobody reads until the process ends; until the client keeps it to the broker's answer (nats.rs issues 1675 and 1710, open; async-nats 0.53.0 has both)
async fn leave(subscription: &mut async_nats::Subscriber, what: &str) {
    if let Err(failed) = subscription.drain().await {
        tracing::warn!(topic = what, %failed, "could not leave a subscription at the broker");
        return;
    }
    tracing::info!(
        topic = what,
        "left to this member's group: no longer offered here"
    );
}

impl NatsBackend {
    /// A subscription at the broker: plain, every subscriber hearing every
    /// message, or one of a queue group (contract v25).
    fn listen(&self, pattern: &str, group: Option<String>) -> Subscription {
        let (tx, rx) = mpsc::channel(SUBSCRIBER_QUEUE);
        let subject = Self::subject(pattern);
        let client = self.client.clone();
        let owned = pattern.to_string();
        let dropped = DropCount::default();
        self.listening.hold(&dropped);
        let counted = dropped.clone();
        let total = Arc::clone(&self.dropped);
        let subscribing = self.subscriptions.begun(&subject);
        self.refused.subscribed_again(&subject);
        let shared = group.is_some();
        let mut withdrawing = self.withdrawn.subscribe();

        self.handle.spawn(async move {
            let subscribed = match group {
                None => client.subscribe(subject.clone()).await,
                Some(group) => client.queue_subscribe(subject.clone(), group).await,
            };
            let mut messages = match subscribed {
                Ok(messages) => {
                    subscribing.made();
                    messages
                }
                Err(failed) => {
                    tracing::error!(pattern = owned, %failed, "could not subscribe at the broker");
                    return;
                }
            };

            let lose = || {
                counted.add();
                total.fetch_add(1, Ordering::Relaxed);
            };

            let mut sequence = 0u64;
            // A shared subscription ends where this member leaves its
            // shared work to its group's others ([`Backend::withdraw`]).
            let mut watching = shared;
            loop {
                let message = tokio::select! {
                    biased;
                    told = withdrawing.changed(), if watching => {
                        let leaves = withdrawing
                            .borrow_and_update()
                            .as_ref()
                            .is_some_and(|what| what.shared_work);
                        if told.is_err() {
                            watching = false;
                        } else if leaves {
                            watching = false;
                            leave(&mut messages, &owned).await;
                        }
                        continue;
                    }
                    // The subscription was dropped: left at the broker now,
                    // whether or not its subject ever hears again. Waiting
                    // for the next message to find it closed kept a
                    // subscription to a subject that hears nothing, its
                    // task and its queues, for as long as the process ran
                    // (found on dev, 2026-12-11).
                    _ = tx.closed() => break,
                    message = futures_util::StreamExt::next(&mut messages) => message,
                };
                let Some(message) = message else {
                    break;
                };
                let envelope = match Envelope::decode(message.payload) {
                    Ok(envelope) => envelope,
                    Err(failed) => {
                        // Something on our subjects that is not ours. Dropped
                        // and counted rather than passed up: a consumer cannot
                        // do anything with bytes that are not an envelope.
                        lose();
                        tracing::warn!(pattern = owned, %failed, "undecodable message");
                        continue;
                    }
                };

                sequence += 1;
                // Never waits for room. Waiting here backed the broker's
                // stream up behind one slow consumer and lost nothing that
                // anyone could count; dropping loses this message for this
                // subscriber alone, and says so.
                // S11: counted in its DropCount and dropped(); re-sent by the event's re-sender
                // (lib.rs, "Who re-sends what a full queue drops"), but write_path_exceptions.
                match tx.try_send(Delivery { envelope, sequence }) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        lose();
                        tracing::warn!(pattern = owned, "subscriber queue full; message dropped");
                    }
                    // The subscription was dropped. Ending the task is what
                    // unsubscribes at the broker, since the client goes with it.
                    Err(mpsc::error::TrySendError::Closed(_)) => break,
                }
            }
        });

        Subscription::new(rx, pattern, dropped)
    }
}

impl NatsBackend {
    /// Ask whoever serves `topic`, addressed to a writer group where
    /// `group` names one.
    fn ask<'a>(
        &'a self,
        topic: &'a str,
        envelope: Envelope,
        timeout: Duration,
        group: Option<u32>,
        owner: &'a str,
    ) -> Answer<'a> {
        let client = self.client.clone();
        let subject = topic.to_string();
        let sender = self.owned.sender();

        Box::pin(async move {
            if !topic::is_publishable(&subject) {
                return Err(BusError::NotPublishable(subject));
            }
            // Its topic, its sender and its owner, six tokens (M5 4.1).
            let sent_on = crate::routing::request_subject(&subject, &sender, owner)
                .map_err(|_| BusError::NotPublishable(subject.clone()))?;

            // A question past what the broker carries is refused here,
            // naming its size, rather than by the client's own words.
            let question = envelope.encode_to_vec();
            let most = client.server_info().max_payload;
            if most > 0 && question.len() > most {
                return Err(BusError::TooLarge {
                    topic: subject,
                    size: question.len(),
                    most,
                });
            }

            // The caller's timeout, on the request itself. The client has one
            // of its own, ten seconds unless told otherwise, and it fired
            // first and was reported as this one: every call on this bus was
            // ten seconds at most whatever it asked for, which a first-run
            // Apply on a fresh cluster outlasts.
            let asked = tokio::time::timeout(
                timeout,
                client.send_request(
                    sent_on,
                    async_nats::Request::new()
                        .payload(question.into())
                        .headers({
                            let mut headers = async_nats::HeaderMap::new();
                            headers
                                .insert(TIMEOUT_HEADER, timeout.as_millis().to_string().as_str());
                            if let Some(group) = group {
                                headers.insert(
                                    crate::owners::WRITER_GROUP_HEADER,
                                    group.to_string().as_str(),
                                );
                            }
                            headers
                        })
                        .timeout(Some(timeout)),
                ),
            )
            .await;

            let message = match asked {
                Err(_) => {
                    return Err(BusError::Timeout {
                        topic: subject,
                        timeout_ms: timeout.as_millis() as u64,
                    })
                }
                Ok(Err(failed)) => {
                    return Err(match failed.kind() {
                        async_nats::RequestErrorKind::NoResponders => BusError::NoHandler(subject),
                        async_nats::RequestErrorKind::TimedOut => BusError::Timeout {
                            topic: subject,
                            timeout_ms: timeout.as_millis() as u64,
                        },
                        _ => BusError::HandlerFailed {
                            topic: subject,
                            detail: failed.to_string(),
                        },
                    })
                }
                Ok(Ok(message)) => message,
            };

            // A handler that refused says so in a header rather than in the
            // payload: the payload is the answer's shape, and an error is not
            // an answer of that shape.
            if let Some(headers) = &message.headers {
                if let Some(detail) = headers.get(REFUSAL_HEADER) {
                    return Err(BusError::HandlerFailed {
                        topic: subject,
                        detail: detail.to_string(),
                    });
                }
            }

            Envelope::decode(message.payload).map_err(|failed| BusError::HandlerFailed {
                topic: subject,
                detail: format!("the answer was not an envelope: {failed}"),
            })
        })
    }

    fn offer(
        &self,
        topic: &str,
        group: &str,
        handler: Handler,
        delivered: Option<Arc<Notify>>,
        writer_group: Option<u32>,
        route: Option<crate::backend::PreRoute>,
    ) {
        let any = (crate::routing::ANY, self.owned.serving(crate::routing::ANY));
        self.offer_to(topic, group, handler, delivered, writer_group, route, any);
    }

    /// [`NatsBackend::offer`], to requests addressed `owner`, left when
    /// `left` says so.
    #[allow(clippy::too_many_arguments)]
    fn offer_to(
        &self,
        topic: &str,
        group: &str,
        handler: Handler,
        delivered: Option<Arc<Notify>>,
        writer_group: Option<u32>,
        route: Option<crate::backend::PreRoute>,
        (owner, mut left): (&str, tokio::sync::watch::Receiver<bool>),
    ) {
        let client = self.client.clone();
        let subject = topic.to_string();
        let served_on = crate::routing::served_subject(topic, owner);
        let owner = owner.to_string();
        let sender = self.owned.sender_now();
        let bound = self.owned.bound();
        let clock = Arc::clone(&self.clock);
        let group = group.to_string();
        let subscribing = self.subscriptions.begun(&subject);
        self.refused.subscribed_again(&served_on);
        self.refused.serves(&subject);
        let mut withdrawing = self.withdrawn.subscribe();
        let unanswered = Arc::clone(&self.unanswered);

        self.handle.spawn(async move {
            // One of the component's queue group (contract v25): each request
            // reaches one copy of the component, which answers it.
            let subscribed = client.queue_subscribe(served_on, group).await;
            let mut requests = match subscribed {
                Ok(requests) => {
                    subscribing.made();
                    requests
                }
                Err(failed) => {
                    tracing::error!(topic = subject, %failed, "could not offer a handler");
                    return;
                }
            };

            // No longer offered once this member leaves the topic to its
            // group's others ([`Backend::withdraw`]): what had already
            // arrived is still answered.
            let mut watching = true;
            let mut owning = true;
            loop {
                let message = tokio::select! {
                    biased;
                    // Left first, before what was delivered is answered (5.5).
                    told = left.changed(), if owning => {
                        owning = false;
                        if told.is_ok() && *left.borrow() {
                            leave(&mut requests, &subject).await;
                        }
                        continue;
                    }
                    told = withdrawing.changed(), if watching => {
                        let leaves = withdrawing
                            .borrow_and_update()
                            .as_ref()
                            .is_some_and(|what| (what.topics)(&subject));
                        if told.is_err() {
                            watching = false;
                        } else if leaves {
                            watching = false;
                            leave(&mut requests, &subject).await;
                        }
                        continue;
                    }
                    message = futures_util::StreamExt::next(&mut requests) => message,
                };
                let Some(message) = message else {
                    break;
                };
                // A publish on a topic somebody also serves: there is nobody
                // to answer, so there is nothing to do with it here.
                let Some(reply_to) = message.reply.clone() else {
                    continue;
                };
                let unanswered = unanswered.delivered();

                // The sender check (M5 3.4, steps 1, 3 and 4), before anything
                // else is done with the request: a dropped one is counted there.
                let Some(asked_by) = crate::sender::admit(
                    message.subject.as_str(),
                    &subject,
                    &owner,
                    reply_to.as_str(),
                    bound,
                    clock.get(),
                ) else {
                    continue;
                };

                // A hand-off addressed to another writer group (step 3d):
                // its own member answers it, so this one leaves it be.
                if let Some(mine) = writer_group {
                    let addressed = message
                        .headers
                        .as_ref()
                        .and_then(|headers| headers.get(crate::owners::WRITER_GROUP_HEADER))
                        .and_then(|said| said.to_string().parse::<u32>().ok());
                    if addressed != Some(mine) {
                        continue;
                    }
                }

                // When its caller stops waiting, from what it said as it
                // asked, counted from now (contract v30, ruled 2026-11-10).
                let deadline = message
                    .headers
                    .as_ref()
                    .and_then(|headers| headers.get(TIMEOUT_HEADER))
                    .and_then(|said| said.to_string().parse::<u64>().ok())
                    .map(|ms| std::time::Instant::now() + Duration::from_millis(ms));

                let passed = message.payload.clone();
                let asked = match Envelope::decode(message.payload) {
                    Ok(envelope) => envelope,
                    Err(failed) => {
                        tracing::warn!(topic = subject, %failed, "undecodable request");
                        continue;
                    }
                };

                let handler = Arc::clone(&handler);
                let client = client.clone();
                let topic = subject.clone();
                let delivered = delivered.clone();
                let route = route.clone();
                let sender = sender.clone();
                // How long it took is counted from here, its turn included.
                let asked_at = std::time::Instant::now();

                // Each request on its own task, so one slow handler does not
                // hold up the next, and on a blocking pool, because a handler
                // that blocks would otherwise stall unrelated work. Admitted
                // first (the resilience spec's section 10a): its turn among
                // its class's callers at this process's gate -- at most
                // HANDLERS_AT_ONCE answering at once -- and its working memory
                // reserved; or refused for load with a retry-after.
                tokio::spawn(async move {
                    // Unanswered until this task ends, its answer flushed.
                    let _unanswered = unanswered;
                    // Another writer group's write, as the request says (step
                    // 3d; section 6.7): passed to its owner as it came, its
                    // caller's reply address kept and what is left of its
                    // wait, so the owner answers the caller; nothing held or
                    // waited on here. Decided off the runtime: the owner's
                    // record may be read.
                    if let Some(route) = route {
                        let started = std::time::Instant::now();
                        let looked = asked.clone();
                        let deciding = route.clone();
                        let owner = tokio::task::spawn_blocking(move || deciding.owner(&looked))
                            .await
                            .ok()
                            .flatten();
                        // A wait spent while it was decided: dropped here,
                        // below, as any request whose caller stopped waiting
                        // -- never passed on to be run late. A fence that
                        // landed meanwhile: refused here, below, by its
                        // handler, never passed on (review-c5n5 F2).
                        let spent = deadline
                            .is_some_and(|deadline| std::time::Instant::now() >= deadline);
                        if let Some((internal, group)) =
                            owner.filter(|_| !spent && !route.refuses())
                        {
                            let mut headers = async_nats::HeaderMap::new();
                            headers.insert(
                                crate::owners::WRITER_GROUP_HEADER,
                                group.to_string().as_str(),
                            );
                            if let Some(deadline) = deadline {
                                let left = deadline
                                    .saturating_duration_since(std::time::Instant::now())
                                    .as_millis()
                                    .max(1);
                                // What is left of it, the owner's to keep.
                                headers.insert(TIMEOUT_HEADER, left.to_string().as_str());
                            }
                            let named = sender.read().expect("sender poisoned").clone();
                            let internal = crate::routing::request_subject(
                                &internal,
                                &named,
                                crate::routing::ANY,
                            )
                            .unwrap_or(internal);
                            match client
                                .publish_with_reply_and_headers(
                                    internal,
                                    reply_to.clone(),
                                    headers,
                                    passed,
                                )
                                .await
                            {
                                Ok(()) => {
                                    crate::owners::note_passed(started.elapsed());
                                    // Queued is not sent, as of an answer
                                    // below.
                                    if let Err(failed) = client.flush().await {
                                        tracing::warn!(topic, %failed, "a write passed on was not flushed to the broker");
                                    }
                                    return;
                                }
                                Err(failed) => {
                                    // Answered here instead: its handler
                                    // hands it on as before.
                                    tracing::warn!(topic, %failed, "a write could not be passed to its owner");
                                }
                            }
                        }
                    }
                    let (answered, shed) = crate::router::admitted(
                        &topic, asked, handler, deadline, asked_by,
                    )
                    .await;

                    let (payload_type, payload, refusal) = match answered {
                        Ok(Ok((payload_type, payload))) => (payload_type, payload, None),
                        Ok(Err(detail)) => (String::new(), Vec::new(), Some(detail)),
                        Err(joined) => (
                            String::new(),
                            Vec::new(),
                            Some(format!("handler panicked: {joined}")),
                        ),
                    };

                    let reply = Envelope {
                        meta: None,
                        payload_type,
                        payload,
                    };
                    let encoded = reply.encode_to_vec();
                    let Envelope {
                        payload_type: reply_type,
                        payload: reply_payload,
                        ..
                    } = reply;

                    // An answer past what the broker carries is refused here,
                    // naming the topic and the size: sent, the broker drops
                    // it and the caller waits out its whole timeout for an
                    // answer that never comes (found on dev, 2026-10-26, the
                    // plugin catalogue at 1,050,251 bytes).
                    let (encoded, refusal) = match refusal {
                        None => match past_the_broker(
                            &topic,
                            encoded.len(),
                            client.server_info().max_payload,
                        ) {
                            Some(detail) => {
                                tracing::error!(topic, "{detail}");
                                let empty = Envelope {
                                    meta: None,
                                    payload_type: String::new(),
                                    payload: Vec::new(),
                                };
                                (empty.encode_to_vec(), Some(detail))
                            }
                            None => (encoded, None),
                        },
                        refused => (encoded, refused),
                    };
                    // Recorded from the answer as it is sent (the
                    // observability spec's section 1), where telemetry is on.
                    crate::backend::record_answer(
                        &topic,
                        asked_at,
                        shed,
                        refusal.as_deref(),
                        &reply_type,
                        &reply_payload,
                    );

                    let sent = match refusal {
                        None => client.publish(reply_to, encoded.into()).await,
                        Some(detail) => {
                            let mut headers = async_nats::HeaderMap::new();
                            headers.insert(REFUSAL_HEADER, header_words(&detail).as_str());
                            client
                                .publish_with_headers(reply_to, headers, encoded.into())
                                .await
                        }
                    };

                    if let Err(failed) = sent {
                        // The caller will time out, which is the honest
                        // outcome: we have no way to tell them from here.
                        tracing::warn!(topic, %failed, "an answer did not reach the broker");
                        return;
                    }

                    // Queued is not sent. `publish` returns once the answer is
                    // in this client's write buffer, and a process that exits
                    // promptly afterwards takes the buffer with it. A
                    // long-lived component never notices, because the client
                    // drains in the background; a one-shot Job that replies
                    // and stops does, and its caller then waits out the whole
                    // timeout for an answer that was never written. Seen under
                    // load on 2026-09-23, reported to the operator as a first
                    // run that failed after it had entirely succeeded.
                    if let Err(failed) = client.flush().await {
                        tracing::warn!(topic, %failed, "an answer was not flushed to the broker");
                        return;
                    }

                    if let Some(delivered) = delivered {
                        delivered.notify_one();
                    }
                });
            }
        });
    }
}

/// Why an answer of `size` bytes is not sent, where the broker carries at
/// most `most` (its `max_payload`, 1 MiB unless its configuration says
/// otherwise): the topic, the size and the limit, for the caller and the
/// log. None where it fits, and where the broker states no limit.
///
/// NATS keeps messages small by design, and the limit is not raised to make
/// an answer fit: an answer that grows with a deployment's data pages, or
/// answers only what its caller needs.
pub(crate) fn past_the_broker(topic: &str, size: usize, most: usize) -> Option<String> {
    (most > 0 && size > most).then(|| {
        format!(
            "the answer to `{topic}` is {size} bytes, past the broker's limit of {most} bytes, \
             and was not sent"
        )
    })
}

#[cfg(test)]
#[path = "nats/tests.rs"]
mod tests;
