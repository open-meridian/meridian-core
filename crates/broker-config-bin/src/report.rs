//! The broker's own component report (spec/the-broker-restarts-within-a-bound,
//! sections 4 and 12, P-1 (a); contract 32, row 15): what its supervisor did,
//! said to the conductor as every other member says what it is, in the
//! report's `detail`. Its restarts by the cluster are the report's own count,
//! the conductor's to fill from the pod; the two are never added.
//!
//! Said through this pod's own server, as the login `broker`, which publishes
//! this one topic and hears nothing ([`meridian_bus::publish_alone`]). It
//! holds nothing up: a report that can't be sent -- the server down, starting
//! again or reading its configuration -- is dropped, and the next one says
//! the same and more. While a lone server is down nothing is said, which the
//! health judge says instead.

use std::future::Future;
use std::time::Duration;

use meridian_member::{now_ns, COMPONENT_REPORT_TOPIC};
use prost::Message as _;
use tokio::sync::watch;

/// The component, its login and the instance it publishes as.
pub(crate) const BROKER: &str = "broker";
/// Its login's password, as the server reads it too.
const PASSWORD: &str = "MERIDIAN_NATS_BROKER";

/// The URL this pod's own server takes the report at; none where the login's
/// password is not given, as by a chart before contract 32.
pub(crate) fn own_server(at: &str) -> Option<String> {
    let password = meridian_member::var(PASSWORD)?;
    Some(format!("nats://{BROKER}:{password}@{at}"))
}

/// Say `words`, as they are then, every `every`, for as long as this is
/// polled. The first after one interval: the server is only starting before.
/// A report not sent within the interval is dropped, said once until one is
/// sent.
pub(crate) async fn forever(url: String, every: Duration, words: watch::Receiver<String>) {
    let started_at_ns = now_ns();
    let mut dropping = false;
    loop {
        tokio::time::sleep(every).await;
        let mut report = meridian_member::member::member_report(BROKER, 0, started_at_ns);
        report.detail = words.borrow().clone();
        let sent = meridian_bus::publish_alone(
            &url,
            BROKER,
            COMPONENT_REPORT_TOPIC,
            "meridian.v1.ComponentReport",
            report.encode_to_vec(),
            now_ns(),
        );
        let why = match tokio::time::timeout(every, sent).await {
            Ok(Ok(())) => {
                dropping = false;
                continue;
            }
            Ok(Err(failed)) => failed.to_string(),
            Err(_) => "its server took too long".to_string(),
        };
        if !dropping {
            tracing::warn!(
                %why,
                "the broker's report was not sent, and is dropped; one is tried every {} s, and this is said again only after one is sent",
                every.as_secs()
            );
        }
        dropping = true;
    }
}

/// `work`, with `reporting` beside it: over when `work` is, whatever
/// `reporting` is waiting for then.
pub(crate) async fn beside<T>(
    reporting: impl Future<Output = ()> + Send + 'static,
    work: impl Future<Output = T>,
) -> T {
    let reporting = tokio::spawn(reporting);
    let done = work.await;
    reporting.abort();
    done
}

#[cfg(test)]
#[path = "report_tests.rs"]
mod tests;
