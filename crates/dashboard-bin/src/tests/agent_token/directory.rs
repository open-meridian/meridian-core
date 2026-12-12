//! The person read again at an agent token's issue (requirement 7 of
//! spec/clients-act-on-a-persons-delegation), from a directory that answers
//! as each test says: only the directory's own "no such object" revokes
//! (the third review's F4), and a directory that never answers is away
//! within seconds and revokes nothing (F1).
//!
//! The directory is a server speaking just enough LDAP for the dashboard's
//! own bind and the base search on a person's DN. The compose suite's real
//! one (`make test-directory`) can be made neither to answer that search
//! with success and no entry nor to stall.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use super::*;
use crate::directory::Directory;

const BASE: &str = "dc=example,dc=org";
const ADA_DN: &str = "uid=ada,ou=people,dc=example,dc=org";

/// How the directory answers.
#[derive(Clone, Copy)]
enum Answers {
    /// The dashboard's bind, then the base search: done with this result
    /// code and no entry.
    Searched(u8),
    /// Nothing at all, once the connection is accepted.
    Nothing,
}

/// A directory at an address of its own, answering as `answers` says.
fn directory(answers: Answers) -> Directory {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let address = listener.local_addr().expect("its address");
    std::thread::spawn(move || {
        let mut held = Vec::new();
        for stream in listener.incoming().flatten() {
            match answers {
                Answers::Nothing => held.push(stream),
                Answers::Searched(code) => {
                    std::thread::spawn(move || answer(stream, code));
                }
            }
        }
    });
    Directory {
        servers: vec![format!("ldap://{address}")],
        start_tls: false,
        base_dn: BASE.into(),
        bind_dn: format!("cn=dashboard,{BASE}"),
        bind_password: "the-dashboards-own".into(),
        user_filter: "(uid={})".into(),
        group_attribute: "memberOf".into(),
    }
}

/// One connection, until it closes or unbinds: a bind answered success, a
/// search answered done with `code`.
fn answer(mut stream: TcpStream, code: u8) {
    while let Some((id, operation)) = request(&mut stream) {
        // BindRequest → BindResponse; SearchRequest → SearchResultDone.
        let (answered, rc) = match operation {
            0x60 => (0x61, 0),
            0x63 => (0x65, code),
            _ => return,
        };
        let mut message = vec![0x02, id.len() as u8];
        message.extend(&id);
        // resultCode, then an empty matchedDN and diagnosticMessage.
        message.extend([answered, 0x07, 0x0a, 0x01, rc, 0x04, 0x00, 0x04, 0x00]);
        let mut framed = vec![0x30, message.len() as u8];
        framed.extend(message);
        if stream.write_all(&framed).is_err() {
            return;
        }
    }
}

/// The next request's message ID and operation tag; None once the
/// connection closes.
fn request(stream: &mut TcpStream) -> Option<(Vec<u8>, u8)> {
    let mut head = [0u8; 2];
    stream.read_exact(&mut head).ok()?;
    let length = if head[1] < 0x80 {
        usize::from(head[1])
    } else {
        let mut wide = vec![0u8; usize::from(head[1] & 0x7f)];
        stream.read_exact(&mut wide).ok()?;
        wide.iter().fold(0, |n, byte| n << 8 | usize::from(*byte))
    };
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).ok()?;
    // The messageID's INTEGER, then the operation's tag.
    let id_length = usize::from(*body.get(1)?);
    Some((
        body.get(2..2 + id_length)?.to_vec(),
        *body.get(2 + id_length)?,
    ))
}

/// Ada, as this directory names her.
fn ada() -> String {
    format!("ldap:{BASE}|{ADA_DN}")
}

/// The harness signing people in through a directory answering as
/// `answers` says, and Ada's delegation to desk-1's agent.
async fn connected_through(answers: Answers) -> (Harness, String) {
    let h = harness_of(Delegations::default(), Some(directory(answers))).await;
    let id = connected(&h, &ada()).await;
    (h, id)
}

/// Desk-1 asks for a token inside Ada's page request.
async fn asked_as_ada(h: &Harness) -> Result<IssueAgentTokenReply, Status> {
    ask(h, Some(&page(&h.key, &ada(), INSTANCE, 0, |_| {})), None).await
}

/// Refused as the directory away, and Ada's delegation as it was: nothing
/// revoked, nothing written.
async fn away_and_untouched(h: &Harness, id: &str, before: &Delegation, status: &Status) {
    assert_eq!(
        refusal(status).reason,
        RefusalReason::DatabaseUnavailable as i32,
        "{status:?}"
    );
    let after = h.app.delegations.delegation(id).await.unwrap().unwrap();
    assert_eq!(&after, before, "nothing revoked, nothing written");
}

/// F4: the directory's own "no such object" (32) for the person's DN is the
/// answer that revokes, and Ada is told to connect again.
#[tokio::test(flavor = "multi_thread")]
async fn the_directorys_no_such_object_revokes_the_delegation_at_the_issue() {
    let (h, id) = connected_through(Answers::Searched(32)).await;
    let status = asked_as_ada(&h)
        .await
        .expect_err("refused: the directory no longer finds Ada");
    assert_eq!(
        refusal(&status).reason,
        RefusalReason::DelegationRequired as i32,
        "{status:?}"
    );
    let read = h.app.delegations.delegation(&id).await.unwrap().unwrap();
    assert!(read.revoked.is_some(), "revoked");
}

/// F4: a base search answered with success and no entry is not the
/// directory saying the person is gone -- a bind no longer allowed to read
/// people is answered so by some servers -- so it is the directory away:
/// nothing revoked, nothing written.
#[tokio::test(flavor = "multi_thread")]
async fn a_search_answered_with_no_entry_revokes_nothing_and_writes_nothing() {
    let (h, id) = connected_through(Answers::Searched(0)).await;
    let before = h.app.delegations.delegation(&id).await.unwrap().unwrap();
    let status = asked_as_ada(&h).await.expect_err("refused for now");
    away_and_untouched(&h, &id, &before, &status).await;
}

/// F1: a directory that accepts the connection and never answers is the
/// directory away within seconds, inside the bus's deadline, and revokes
/// nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_directory_that_never_answers_is_away_within_seconds_and_revokes_nothing() {
    let (h, id) = connected_through(Answers::Nothing).await;
    let before = h.app.delegations.delegation(&id).await.unwrap().unwrap();
    let status = tokio::time::timeout(Duration::from_secs(10), asked_as_ada(&h))
        .await
        .expect("answered within 10 s")
        .expect_err("refused for now");
    away_and_untouched(&h, &id, &before, &status).await;
}
