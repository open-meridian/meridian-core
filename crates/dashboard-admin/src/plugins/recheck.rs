//! A response still open through a plugin's host, an event stream among
//! them, checked again while it is open (decisions/015; the access spec's
//! "When a session ends"; the dashboard event stream, section 5.7).
//!
//! The host checks a request once, when it arrives, and then relays the
//! plugin's answer for as long as the answer lasts: a page may stream for
//! as long as it is open. So every forwarded answer is checked again on each
//! read of the records -- at once on each change the configuration store
//! publishes, and every 30 seconds, 015's number, with no timer of its own
//! -- and ended when any of three no longer holds:
//! - the session or delegation it came from is live, read without touching
//!   it, since a check is not the person's use;
//! - the level it was opened at is still held on the instance, from the
//!   records as they are now;
//! - what the records route to the claims now -- the accounts, the roles,
//!   the connectivity plugins -- is what was signed when it opened; a page
//!   that comes back gets a fresh assertion, which is how an account taken
//!   away stops being delivered.
//!
//! A sessions' table briefly away changes nothing: it has ended nobody's
//! session. Records unread past 015's 10 minutes end it, as the dashboard
//! refuses every request then. An end is read again before it is made, so
//! a row another replica has just written is not mistaken for a gone one.
//!
//! Ending drops the plugin's answer, which closes the connection to the
//! sidecar so it lets go of what it was relaying, and ends the person's
//! response as cut short rather than complete: a download stopped part way
//! is not taken for the whole file, and an event stream reconnects, to be
//! answered as its session now is.

use std::sync::Arc;

use axum::body::Body;
use axum::response::Response;
use futures_util::StreamExt as _;
use meridian_access::AccessLevel;
use meridian_pb::v1::CallerClaims;

use axum::extract::Request;
use axum::http::Method;

use super::{again, forward, opening, Came, Delegated, Plugins, Who};
use crate::admin::Admin;
use crate::clock::Clock;
use crate::delegation::Delegations;
use crate::records::RecordsCache;
use crate::session::Sessions;
use crate::terminal::Unavailable;

impl Came {
    /// The person, if the session is still live, and when the dashboard
    /// session it came from started, for a browser's: touched where
    /// `touching`, since that is them using it, and otherwise only read. An
    /// error only when a table could not be asked, which is not the same as
    /// its having ended.
    pub(super) async fn named(
        &self,
        sessions: &Sessions,
        delegations: &Delegations,
        groups_bound: Option<i64>,
        now_ns: i64,
        touching: bool,
    ) -> Result<Option<(Who, Option<i64>)>, Unavailable> {
        Ok(match self {
            Came::Browser(hash) => {
                let session = if touching {
                    sessions.find_hashed(hash, now_ns)?
                } else {
                    sessions.peek_hashed(hash, now_ns)?
                };
                session.map(|s| {
                    let who = Who {
                        subject: s.subject,
                        display_name: s.display_name,
                        directory_groups: s.directory_groups,
                        covers: None,
                        delegation: None,
                    };
                    (who, Some(s.started_at_ns))
                })
            }
            Came::Delegation(id) => delegations
                .delegation(id)
                .await?
                .filter(|d| d.refusal(now_ns, groups_bound).is_none())
                .map(|d| {
                    let who = Who {
                        subject: d.subject,
                        display_name: d.display_name,
                        directory_groups: d.directory_groups,
                        covers: Some(d.covers),
                        delegation: Some(Delegated {
                            id: d.id,
                            client_name: d.client_name,
                        }),
                    };
                    (who, None)
                }),
        })
    }
}

/// The claims as the records route them, apart from when they were made
/// and which assertion carried them: what a response still open is held to.
pub(super) fn routed(mut claims: CallerClaims) -> CallerClaims {
    claims.issued_at_ns = 0;
    claims.expires_at_ns = 0;
    claims.assertion_id.clear();
    claims
}

/// What a forwarded response was opened under, and what it is checked
/// against while it is open: on every read of the records from the moment
/// it was opened, so a read while the plugin's answer is awaited is seen at
/// once.
pub(super) struct Recheck {
    check: Check,
    reads: tokio::sync::watch::Receiver<u64>,
}

struct Check {
    sessions: Arc<Sessions>,
    delegations: Arc<Delegations>,
    records: Arc<RecordsCache>,
    clock: Arc<dyn Clock>,
    groups_bound: Option<i64>,
    came: Came,
    instance: String,
    level: AccessLevel,
    routed: CallerClaims,
    /// When the dashboard session it came from started, for a browser's:
    /// at the cap the sessions' bounds hold (7 days by default), which no
    /// extension moves, end it whatever the sessions'
    /// table answers, since no table is needed to know them. Its current
    /// absolute end, an extension's included, is the table's (a peek).
    started_at_ns: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Live,
    Ended,
    /// A table could not be asked: nothing is known to have changed.
    Unknown,
}

impl Recheck {
    /// For a response opened now, from `came`, at `level`, under the claims
    /// `routed` gives, its dashboard session started at `started_at_ns`
    /// where it came from a browser.
    pub(super) fn of(
        app: &Admin,
        came: Came,
        instance: &str,
        level: AccessLevel,
        routed: CallerClaims,
        started_at_ns: Option<i64>,
    ) -> Recheck {
        Recheck {
            reads: app.records.reads(),
            check: Check {
                sessions: Arc::clone(&app.sessions),
                delegations: Arc::clone(&app.delegations),
                records: Arc::clone(&app.records),
                clock: Arc::clone(&app.clock),
                groups_bound: crate::admin::groups_bound(app),
                came,
                instance: instance.to_string(),
                level,
                routed,
                started_at_ns,
            },
        }
    }

    /// `request` forwarded to the plugin, and its answer. A page's read
    /// (GET or HEAD) found no longer to hold before the answer comes is
    /// dropped, which lets the plugin go, and is answered, as the error, as
    /// a request arriving after the end is. Anything else may be an act
    /// under way, and is let finish: its answer is cut short when it comes.
    pub(super) async fn forward(
        &mut self,
        plugins: &Plugins,
        instance: &str,
        request: Request,
        assertion: String,
    ) -> Result<Response, Response> {
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            return Ok(forward(plugins, instance, request, assertion).await);
        }
        let ended = again(plugins, instance, Some(self.check.level), &request);
        let answering = forward(plugins, instance, request, assertion);
        tokio::pin!(answering);
        loop {
            tokio::select! {
                biased;
                Ok(()) = self.reads.changed() => {
                    if !self.check.holds().await {
                        self.check.ended("its answer was awaited");
                        return Err(ended);
                    }
                }
                answer = &mut answering => return Ok(answer),
            }
        }
    }

    /// `response`, its body checked again on every read of the records
    /// while it is open, and cut short the first time it no longer holds.
    pub(super) fn over(self, response: Response) -> Response {
        let (parts, body) = response.into_parts();
        let Recheck { check, reads } = self;
        let open = Some((body.into_data_stream(), reads, check));
        let body = futures_util::stream::unfold(open, |open| async move {
            let (mut body, mut reads, check) = open?;
            loop {
                tokio::select! {
                    biased;
                    Ok(()) = reads.changed() => {
                        if !check.holds().await {
                            check.ended("it was open");
                            drop(body);
                            let ended = std::io::Error::other("its session or its access ended");
                            return Some((Err(ended), None));
                        }
                    }
                    chunk = body.next() => {
                        return chunk.map(|chunk| {
                            (chunk.map_err(std::io::Error::other), Some((body, reads, check)))
                        });
                    }
                }
            }
        });
        Response::from_parts(parts, Body::from_stream(body))
    }
}

impl Check {
    fn ended(&self, when: &str) {
        tracing::info!(
            instance = %self.instance,
            "a response was ended while {when}: its session or its access no longer holds"
        );
    }

    async fn verdict(&self) -> Verdict {
        let now = self.clock.now_ns();
        if self
            .started_at_ns
            .is_some_and(|started| now - started > self.sessions.bounds().cap_ns)
        {
            return Verdict::Ended;
        }
        let Ok(records) = self.records.current(now) else {
            return Verdict::Ended;
        };
        let who = match self
            .came
            .named(
                &self.sessions,
                &self.delegations,
                self.groups_bound,
                now,
                false,
            )
            .await
        {
            Ok(Some((who, _))) => who,
            Ok(None) => return Verdict::Ended,
            Err(_) => return Verdict::Unknown,
        };
        let access = who.access(&records);
        let now_routed = opening(&access, &self.instance, self.level).map(|opened| {
            let opened = opened.routed(
                &records,
                &self.instance,
                &who.subject,
                &access.user_group_ids,
            );
            routed(opened.claims(&who, &self.instance, now))
        });
        if now_routed.as_ref() == Some(&self.routed) {
            Verdict::Live
        } else {
            Verdict::Ended
        }
    }

    /// Whether it may stay open: ended only when read so twice.
    async fn holds(&self) -> bool {
        self.verdict().await != Verdict::Ended || self.verdict().await != Verdict::Ended
    }
}
