//! A writer whose change log the broker refuses among more refusals than
//! the client library's queue of 128 events holds (the interim of
//! `crates/bus/src/nats/refused.rs`, ended; M2 4.1.2): it still gives its
//! Lease up. The lake's writer of one group asks for about 141 request
//! subscriptions by the generated table, the book's for about 119.
//!
//! The server is a scripted one, for its order: a real one says each
//! refusal as it reads the subscription, and which the library drops is
//! the scheduler's. This says them all at once, the change log's last.

use std::collections::HashSet;

use meridian_bus::NatsBackend;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

use super::super::refused::{while_writing, REFUSED_BY_THE_BROKER};
use super::*;

/// How many topics it serves beside its change log: past the queue.
const BESIDE: usize = 140;

/// The refusals of `subjects`, in one write, the change log's last.
fn said(mut subjects: Vec<String>) -> Vec<u8> {
    subjects.sort_by_key(|subject| subject.contains("read-changes"));
    let said =
        |subject| format!("-ERR 'Permissions Violation for Subscription to \"{subject}\"'\r\n");
    subjects.into_iter().map(said).collect::<String>().into()
}

/// One client's connection: every subscription refused but its own
/// inbox's, those read together said together once it sends no more for
/// 50 ms, or before a message is taken.
async fn refuses_all(stream: tokio::net::TcpStream) -> std::io::Result<()> {
    let (reads, mut writes) = stream.into_split();
    let mut reads = BufReader::new(reads);
    writes
        .write_all(
            b"INFO {\"server_id\":\"s\",\"server_name\":\"s\",\"version\":\"2.10.0\",\
              \"go\":\"g\",\"host\":\"127.0.0.1\",\"port\":4222,\"headers\":true,\
              \"max_payload\":1048576,\"proto\":1,\"client_id\":1}\r\n",
        )
        .await?;
    let (mut refused, mut inboxes) = (Vec::<String>::new(), Vec::<(String, String)>::new());
    loop {
        let more = tokio::time::timeout(Duration::from_millis(50), reads.fill_buf()).await;
        if more.is_err() && !refused.is_empty() {
            writes
                .write_all(&said(std::mem::take(&mut refused)))
                .await?;
        }
        let mut line = String::new();
        if reads.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            ["SUB", subject, .., sid] if subject.starts_with("_INBOX") => {
                inboxes.push((subject.to_string(), sid.to_string()));
            }
            ["SUB", subject, ..] => refused.push(subject.to_string()),
            ["PING"] => {
                writes.write_all(b"PONG\r\n").await?;
            }
            [publish @ ("PUB" | "HPUB"), subject, .., bytes] => {
                writes
                    .write_all(&said(std::mem::take(&mut refused)))
                    .await?;
                let mut body = vec![0; bytes.parse::<usize>().unwrap() + 2];
                reads.read_exact(&mut body).await?;
                if let Some((_, sid)) = inboxes.iter().find(|(inbox, _)| inbox == subject) {
                    if *publish == "PUB" {
                        let head = format!("MSG {subject} {sid} {bytes}\r\n");
                        writes.write_all(head.as_bytes()).await?;
                        writes.write_all(&body).await?;
                    }
                }
            }
            _ => {}
        }
    }
}

/// Every one refused at once, its change log's refusal the one the queue
/// has no room for, on each connection it makes: it steps down.
#[tokio::test]
async fn a_writer_refused_past_the_clients_queue_still_gives_its_lease_up() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("nats://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(refuses_all(stream));
        }
    });
    let backend = Arc::new(NatsBackend::connect(&url).await.unwrap());
    let bus = Arc::new(Bus::single(
        "moved",
        Arc::clone(&backend) as Arc<dyn meridian_bus::Backend>,
        Arc::new(meridian_clock::SystemClock),
    ));
    let answer = |_| Ok(("meridian.v1.ReadChangesReply".to_string(), Vec::new()));
    let mut topics: HashSet<String> = (0..BESIDE)
        .map(|n| format!("platform.moved.query.read-{n}"))
        .collect();
    topics.insert(meridian_changes::read_changes_topic("moved"));
    for topic in &topics {
        bus.serve(topic, answer);
    }

    let api = Unreliable::default();
    let mut elector = Elector::new(
        api.clone(),
        crate::lease::Settings {
            name: "release-test".into(),
            holder: "moved-a".into(),
            renew: Duration::from_millis(300),
            duration: Duration::from_millis(900),
        },
    );
    assert_eq!(
        elector.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let (told, mut down) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(while_writing(
        Asked::asking(&bus, "moved"),
        Arc::new(tokio::sync::Mutex::new(elector)),
        ("lake", ServingOn::default()),
        move |_, cause: &str| {
            let _ = told.send(cause.to_string());
        },
    ));
    let cause = tokio::time::timeout(Duration::from_secs(20), down.recv()).await;
    assert_eq!(
        cause.expect("it kept its Lease, refused").as_deref(),
        Some(REFUSED_BY_THE_BROKER)
    );
    assert!(
        backend.connection().0 > 1,
        "judged on a connection made again"
    );
}
