//! `drop_own_rights` against a stand-in for the API server's RoleBinding:
//! read, and deleted under the preconditions Kubernetes takes. It answers
//! as a cluster does: 403 to a Job that no grant binds, whatever it asks,
//! 404 for a name that isn't there, 409 for a uid that isn't the object's.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};

use super::*;

const NAME: &str = "d-first-run-rights";
const FORMER: &str = "d-first-run-grant";

/// The binding that is there, by its uid and what its annotations hold; what
/// a hook puts in its place once it has been read, in turn; whether one by
/// its former name is there; and each request.
#[derive(Default)]
struct Held {
    there: Option<(&'static str, Value)>,
    after_a_read: Vec<(&'static str, Value)>,
    former: bool,
    asked: Vec<String>,
}

/// A binding as a release of `revision` makes it.
fn made_by(revision: &str) -> Value {
    json!({ "helm.sh/hook": "pre-upgrade", RELEASE_REVISION: revision })
}

fn answer(held: &Mutex<Held>, stream: TcpStream) {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let (method, path) = {
        let mut said = line.split(' ');
        (said.next().unwrap().to_string(), said.next().unwrap())
    };
    let former = path.ends_with(&format!("/namespaces/firm/rolebindings/{FORMER}"));
    assert!(former || path.ends_with(&format!("/namespaces/firm/rolebindings/{NAME}")));
    let mut length = 0;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).unwrap();
        if header.trim().is_empty() {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap();
        }
    }
    let mut body = vec![0; length];
    reader.read_exact(&mut body).unwrap();
    let wanted: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);

    let mut held = held.lock().unwrap();
    // Either name binds the Job's account to its one Role.
    if held.there.is_none() && !held.former {
        let name = if former { " former" } else { "" };
        held.asked.push(format!("{method}{name} 403"));
        return reply(reader.get_mut(), 403, &json!({ "reason": "Forbidden" }));
    }
    if former {
        let status = if std::mem::take(&mut held.former) {
            200
        } else {
            404
        };
        held.asked.push(format!("{method} former {status}"));
        return reply(reader.get_mut(), status, &json!({}));
    }
    let there = held.there.clone();
    let (status, said) = match (method.as_str(), there) {
        (_, None) => (404, json!({})),
        ("GET", Some((uid, annotations))) => {
            if !held.after_a_read.is_empty() {
                held.there = Some(held.after_a_read.remove(0));
            }
            let metadata = json!({ "uid": uid, "annotations": annotations });
            (200, json!({ "metadata": metadata }))
        }
        ("DELETE", Some((uid, _))) => {
            let only = wanted["preconditions"]["uid"].as_str();
            if only.is_some_and(|only| only != uid) {
                (409, json!({ "reason": "Conflict" }))
            } else {
                held.there = None;
                (200, json!({}))
            }
        }
        (other, _) => panic!("{other} is not a call a Job makes of its grant"),
    };
    held.asked.push(format!("{method} {status}"));
    reply(reader.get_mut(), status, &said);
}

fn reply(stream: &mut TcpStream, status: u16, said: &Value) {
    let said = said.to_string();
    write!(
        stream,
        "HTTP/1.1 {status} x\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{said}",
        said.len()
    )
    .unwrap();
}

/// Revision 3's Job gives up its rights where `held` is what there is:
/// what it answered, the binding left, and what it asked.
async fn given_up(held: Held) -> (Result<(), ClusterError>, Option<&'static str>, Vec<String>) {
    let held = Arc::new(Mutex::new(held));
    let done = served(&held)
        .drop_own_rights(&Grant {
            binding: NAME.into(),
            revision: "3".into(),
            former: FORMER.into(),
        })
        .await;
    let mut held = held.lock().unwrap();
    let left = held.there.take().map(|(uid, _)| uid);
    (done, left, std::mem::take(&mut held.asked))
}

/// The stand-in served, and the client a Job has of it.
fn served(held: &Arc<Mutex<Held>>) -> ApiServer {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let serving = held.clone();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            answer(&serving, stream.unwrap());
        }
    });
    ApiServer {
        http: reqwest::Client::new(),
        base,
        namespace: "firm".into(),
        token: "t".into(),
        clock: Arc::new(meridian_clock::SystemClock),
    }
}

#[tokio::test]
async fn a_job_deletes_the_grant_of_its_own_revision() {
    let (done, left, asked) = given_up(Held {
        there: Some(("a", made_by("3"))),
        ..Held::default()
    })
    .await;
    assert_eq!((done, left), (Ok(()), None));
    assert_eq!(asked, ["DELETE former 404", "GET 200", "DELETE 200"]);
}

#[tokio::test]
async fn a_job_leaves_the_grant_of_another_revision() {
    for other in ["5", "2", "30"] {
        let (done, left, asked) = given_up(Held {
            there: Some(("b", made_by(other))),
            ..Held::default()
        })
        .await;
        assert_eq!((done, left), (Ok(()), Some("b")), "revision {other}");
        assert_eq!(asked, ["DELETE former 404", "GET 200"], "revision {other}");
    }
}

/// An older chart's hook made it after this Job's release did, or it would
/// have been replaced by this one's: it is that release's Job's.
#[tokio::test]
async fn a_job_leaves_a_grant_that_names_no_revision() {
    for unsaid in [json!({ "helm.sh/hook": "pre-upgrade" }), Value::Null] {
        let (done, left, _) = given_up(Held {
            there: Some(("b", unsaid)),
            ..Held::default()
        })
        .await;
        assert_eq!((done, left), (Ok(()), Some("b")));
    }
}

#[tokio::test]
async fn a_grant_put_in_between_the_read_and_the_delete_is_not_deleted() {
    let (done, left, asked) = given_up(Held {
        there: Some(("a", made_by("3"))),
        after_a_read: vec![("b", made_by("5"))],
        ..Held::default()
    })
    .await;
    assert_eq!((done, left), (Ok(()), Some("b")), "{asked:?}");
    assert_eq!(
        asked,
        ["DELETE former 404", "GET 200", "DELETE 409", "GET 200"]
    );
}

/// A second rollback to one revision makes its grant again, at that
/// revision: read again, it is this Job's to delete.
#[tokio::test]
async fn its_own_revisions_grant_made_again_in_between_is_deleted() {
    let (done, left, asked) = given_up(Held {
        there: Some(("a", made_by("3"))),
        after_a_read: vec![("b", made_by("3"))],
        ..Held::default()
    })
    .await;
    assert_eq!((done, left), (Ok(()), None), "{asked:?}");
}

/// With no grant a cluster answers 403, not 404: the Job can't tell a grant
/// that is gone from a Role that no longer names it, so it doesn't say its
/// rights are given up.
#[tokio::test]
async fn a_job_no_grant_binds_is_refused_and_does_not_say_its_rights_are_given_up() {
    let (done, left, asked) = given_up(Held::default()).await;
    let refused = done.unwrap_err().0;
    assert!(refused.contains(" -> 403: "), "{refused}");
    assert_eq!((left, asked), (None, vec!["DELETE former 403".to_string()]));
}

/// The former name first: with its own grant gone the Job may ask nothing
/// more, and the API answers 403 where nothing is there.
#[tokio::test]
async fn the_grant_by_its_former_name_is_cleared_first_whoever_holds_the_new_one() {
    for (revision, left) in [("3", None), ("5", Some("b"))] {
        let (done, still, asked) = given_up(Held {
            there: Some(("b", made_by(revision))),
            former: true,
            ..Held::default()
        })
        .await;
        assert_eq!((done, still), (Ok(()), left));
        assert_eq!(asked[0], "DELETE former 200");
    }
}

/// Chart 0.1.988's Job, left by a rollback to it, finishes once an upgrade
/// binds its account again, and deletes the grant by the one name it knows,
/// with no precondition: the grant this release's Job needs stays.
#[tokio::test]
async fn a_published_jobs_delete_leaves_the_grant() {
    let held = Arc::new(Mutex::new(Held {
        there: Some(("b", made_by("5"))),
        ..Held::default()
    }));
    let cluster = served(&held);
    let path = format!("/apis/rbac.authorization.k8s.io/v1/namespaces/firm/rolebindings/{FORMER}");
    let asked = cluster
        .http
        .delete(format!("{}{path}", cluster.base))
        .send();
    assert_eq!(asked.await.unwrap().status().as_u16(), 404);
    assert_eq!(held.lock().unwrap().there.as_ref().unwrap().0, "b");
}
