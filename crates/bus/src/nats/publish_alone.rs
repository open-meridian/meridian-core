//! One message published by a login that may hear nothing
//! (spec/the-broker-restarts-within-a-bound, section 12, P-1 amendment 2).
//!
//! The broker's own login publishes its component report and is denied every
//! subscription (contract 32, row 15). [`super::NatsBackend`] can't serve it:
//! its heartbeat hears itself on an inbox of its own, which this login is
//! refused, so it would take its server for silent and move for ever. This
//! makes a connection, publishes, and leaves: no inbox, no subscription, no
//! heartbeat, and nothing held between one message and the next, so a server
//! that is down costs its caller that message and no more.

use meridian_domain::v1::Envelope;
use meridian_pb::v1::MessageMeta;
use prost::Message as _;

use super::address::{credential_in, redacted};
use super::login;
use crate::backend::BusError;
use crate::topic;

/// Publish one message of `topic` at the broker `url` names, as `from`, and
/// leave. `Ok` once the connection was made and the message written to it:
/// at most once, as every publish here is. A server that is down, or that
/// refuses the login, is the error; the caller bounds the wait.
pub async fn publish_alone(
    url: &str,
    from: &str,
    topic: &str,
    payload_type: &str,
    payload: Vec<u8>,
    now_ns: i64,
) -> Result<(), BusError> {
    if !topic::is_publishable(topic) {
        return Err(BusError::NotPublishable(topic.to_string()));
    }
    let message_id = uuid::Uuid::new_v4().to_string();
    let envelope = Envelope {
        meta: Some(MessageMeta {
            correlation_id: message_id.clone(),
            message_id,
            publisher_instance_id: from.to_string(),
            topic: topic.to_string(),
            schema_version: "v1".to_string(),
            published_at_ns: now_ns,
            ..Default::default()
        }),
        payload_type: payload_type.to_string(),
        payload,
    };
    let failed = |detail: String| BusError::HandlerFailed {
        topic: redacted(url),
        detail,
    };
    let (options, address) = credential_in(url);
    // What the library says of a connection made and ended at each message
    // is no news: a callback of its own, or it logs every one.
    let options = options.event_callback(|event| async move {
        if let async_nats::Event::ServerError(refused) = event {
            tracing::warn!(%refused, "the broker refused a message published alone");
        }
    });
    let client = login::first(url, options.connect(&address).await)?;
    client
        .publish(topic.to_string(), envelope.encode_to_vec().into())
        .await
        .map_err(|error| failed(error.to_string()))?;
    client
        .flush()
        .await
        .map_err(|error| failed(error.to_string()))
}
