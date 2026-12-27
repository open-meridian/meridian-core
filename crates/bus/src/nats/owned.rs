//! What a member of a store serves by owner value, and the name it sends
//! as (M5 4.1, 4.2): its request subscriptions to `g<n>` and `r<n>`, each in
//! a queue group of its own, and the sender segment its requests carry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use tokio::sync::watch;

/// The sender a client presents where its URL names no user: a development
/// broker with no authorization, where no grant reads it.
const NO_USER: &str = "anonymous";

pub(super) struct Owned {
    /// Its sender segment: the credential's user name, or for the four
    /// components sharing the runtime's credential, the component's
    /// ([`crate::Bus::send_as`]; Q2, condition 1).
    sender: Arc<RwLock<String>>,
    /// Whether its connection names a credential, read once from its URL:
    /// never from the name it is told to send as (M5 3.4, step 3).
    bound: bool,
    /// Each owner value served, and what tells each of its subscriptions to
    /// leave it.
    leaving: Mutex<HashMap<String, Vec<watch::Sender<bool>>>>,
    /// What told those left already: each gone from here once its
    /// subscription has ended, with all it had received read.
    left: Mutex<Vec<watch::Sender<bool>>>,
}

/// Answer a request whose envelope does not agree with its sender (M5 3.4,
/// step 2) with its refusal, `detail`: no handler run, nothing recorded.
/// `unanswered` is held until the answer is flushed.
pub(super) async fn refuse<T: Send>(
    client: async_nats::Client,
    reply_to: async_nats::Subject,
    detail: String,
    unanswered: T,
) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert(super::REFUSAL_HEADER, super::header_words(&detail).as_str());
    let empty = prost::Message::encode_to_vec(&crate::Envelope::default());
    let sent = client
        .publish_with_headers(reply_to, headers, empty.into())
        .await;
    if sent.is_err() || client.flush().await.is_err() {
        tracing::warn!("a sender's refusal did not reach the broker");
    }
    drop(unanswered);
}

impl Owned {
    pub(super) fn new(url: &str) -> Self {
        let user = user_in(url);
        Self {
            bound: user.is_some(),
            sender: Arc::new(RwLock::new(user.unwrap_or_else(|| NO_USER.to_string()))),
            leaving: Mutex::default(),
            left: Mutex::default(),
        }
    }

    pub(super) fn sender(&self) -> String {
        self.sender.read().expect("sender poisoned").clone()
    }

    /// The same, read when it is used: a member told its name after it
    /// offered a topic sends as that name from then on.
    pub(super) fn sender_now(&self) -> Arc<RwLock<String>> {
        Arc::clone(&self.sender)
    }

    pub(super) fn send_as(&self, sender: &str) {
        *self.sender.write().expect("sender poisoned") = sender.to_string();
    }

    /// Whether a client of this connection presents a credential: on a
    /// development broker with no authorization nothing binds a sender, and
    /// a client makes its inboxes under a random token, whatever sender
    /// segment it presents (M5 3.4, step 3).
    pub(super) fn bound(&self) -> bool {
        self.bound
    }

    /// What tells one new subscription to `owner` to leave it.
    pub(super) fn serving(&self, owner: &str) -> watch::Receiver<bool> {
        let (tell, told) = watch::channel(false);
        self.leaving
            .lock()
            .expect("owners poisoned")
            .entry(owner.to_string())
            .or_default()
            .push(tell);
        told
    }

    /// Tell every subscription to `owner` to leave it: what a writer does
    /// first when it lets its seat go (5.5, the drain).
    pub(super) fn leave(&self, owner: &str) {
        let told = self
            .leaving
            .lock()
            .expect("owners poisoned")
            .remove(owner)
            .unwrap_or_default();
        let mut left = self.left.lock().expect("left poisoned");
        left.retain(|told| !told.is_closed());
        for tell in told {
            tell.send_replace(true);
            left.push(tell);
        }
    }

    /// Until every subscription told to leave so far has ended: all that
    /// this client had received on it is read, and counted
    /// (`nats/unanswered.rs`).
    pub(super) async fn all_left(&self) {
        let left = self.left.lock().expect("left poisoned").clone();
        for told in left {
            told.closed().await;
        }
    }
}

/// The user a client of a broker URL presents, `nats://user:password@host`.
pub fn user_in(url: &str) -> Option<String> {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let (credential, _) = rest.rsplit_once('@')?;
    let user = credential
        .split_once(':')
        .map_or(credential, |(user, _)| user);
    (!user.is_empty()).then(|| user.to_string())
}

/// Whether a broker URL can be read two ways: more than one at sign, and a
/// comma before the last. `nats://a:pw@h1,nats://a:pw@h2` is a credential on
/// each server to who wrote it; a client reads one credential, up to the last
/// at sign, and a password `pw@h1,nats://a:pw`. The two can't be told apart.
pub fn reads_two_ways(url: &str) -> bool {
    url.rsplit_once('@')
        .is_some_and(|(before, _)| before.contains('@') && before.contains(','))
}

#[cfg(test)]
mod owned_tests {
    use super::*;

    #[test]
    fn a_url_reads_two_ways_by_an_at_sign_and_a_comma_before_its_last_at_sign() {
        for (url, user, two_ways) in [
            ("nats://lake:pw@h1:4222,h2:4222", Some("lake"), false),
            ("nats://lake:p@s@h1,h2", Some("lake"), false),
            ("nats://lake:p,w@h1,h2", Some("lake"), false),
            ("nats://h1:4222,h2:4222", None, false),
            ("nats://lake:pw@h1,nats://lake:pw@h2", Some("lake"), true),
            ("nats://lake:pw@h1,lake@h2", Some("lake"), true),
            ("nats://lake:p@s,w@h1", Some("lake"), true),
            ("nats://lake:p,w@s@h1", Some("lake"), true),
        ] {
            assert_eq!(user_in(url).as_deref(), user, "{url}");
            assert_eq!(reads_two_ways(url), two_ways, "{url}");
        }
    }

    #[test]
    fn a_client_sends_as_its_credentials_user_until_told_its_component() {
        let owned = Owned::new("nats://runtime:pw@b-0.m:4222,b-1.m:4222");
        assert_eq!(owned.sender(), "runtime");
        owned.send_as("lake");
        assert_eq!(owned.sender(), "lake");
        assert_eq!(Owned::new("nats://127.0.0.1:4222").sender(), NO_USER);
        assert_eq!(Owned::new("nats://tests@nats:4222").sender(), "tests");
    }

    /// M5 3.4, step 3: whether the connection names a credential is read
    /// from its URL, never from the name it is told to send as; a client
    /// of a broker with no authorization makes its inboxes under a random
    /// token, whatever sender segment it presents.
    #[test]
    fn a_client_is_bound_by_its_url_whatever_it_sends_as() {
        let open = Owned::new("nats://127.0.0.1:4222");
        open.send_as("lake");
        assert!(!open.bound(), "no user in the URL, so no inbox of its own");
        let runtime = Owned::new("nats://runtime:pw@b-0.m:4222");
        runtime.send_as("lake");
        assert!(runtime.bound());
        let anonymous = Owned::new("nats://anonymous:pw@b-0.m:4222");
        assert!(
            anonymous.bound(),
            "a credential named anonymous is a credential"
        );
    }

    #[test]
    fn leaving_an_owner_tells_each_of_its_subscriptions_and_no_other() {
        let owned = Owned::new("nats://a:b@c");
        let (g1_a, g1_b, r1) = (
            owned.serving("g1"),
            owned.serving("g1"),
            owned.serving("r1"),
        );
        owned.leave("g1");
        assert!(*g1_a.borrow() && *g1_b.borrow());
        assert!(!*r1.borrow());
        // Served again after a raise: a fresh subscription, not yet left.
        let again = owned.serving("g1");
        assert!(!*again.borrow());
    }
    #[tokio::test]
    async fn a_member_has_left_once_each_subscription_told_to_leave_has_ended() {
        let owned = Owned::new("nats://a:b@c");
        let (g1, r1) = (owned.serving("g1"), owned.serving("r1"));
        owned.all_left().await;
        owned.leave("g1");
        let soon = std::time::Duration::from_millis(50);
        let waited = meridian_clock::within(soon, owned.all_left()).await;
        assert!(waited.is_err(), "g1's subscription has not ended");
        drop(g1);
        owned.all_left().await;
        assert!(!*r1.borrow(), "r1 was not told to leave");
    }
}
