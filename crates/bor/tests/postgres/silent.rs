//! One of the book's databases silent, as an isolated primary is: its
//! sessions accepted and never answered, never refused (M2 6.2, E3; PR 257,
//! run 51484592394). What the record names in the others is served.

use super::*;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

/// A listener that carries each session on to a database until it
/// [`Silence::falls`]: from then on every session, open or new, is held
/// and never answered or closed.
struct Silence {
    port: u16,
    fallen: Arc<AtomicBool>,
}

impl Silence {
    /// Before the database `url` reaches.
    fn before(url: &str) -> Silence {
        let config: postgres::Config = url.parse().expect("a postgres url");
        let host = match &config.get_hosts()[0] {
            postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            other => panic!("the test database is not on TCP: {other:?}"),
        };
        let upstream = format!("{host}:{}", config.get_ports()[0]);
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
        let port = listener.local_addr().unwrap().port();
        let fallen = Arc::new(AtomicBool::new(false));
        let silent = Arc::clone(&fallen);
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let silent = Arc::clone(&silent);
                let upstream = upstream.clone();
                std::thread::spawn(move || {
                    if !silent.load(Ordering::SeqCst) {
                        if let Ok(server) = TcpStream::connect(&upstream) {
                            let back = (server.try_clone().unwrap(), client.try_clone().unwrap());
                            let silent_back = Arc::clone(&silent);
                            std::thread::spawn(move || carry(back.0, back.1, &silent_back));
                            carry(client, server, &silent);
                            return;
                        }
                    }
                    // Held open, never answered.
                    loop {
                        std::thread::park();
                        let _ = &client;
                    }
                });
            }
        });
        Silence { port, fallen }
    }

    /// `url`, reached through this listener.
    fn through(&self, url: &str) -> String {
        let config: postgres::Config = url.parse().expect("a postgres url");
        let at = format!(":{}/", config.get_ports()[0]);
        assert_eq!(url.matches(&at).count(), 1, "{url}");
        url.replace(&at, &format!(":{}/", self.port))
    }

    fn falls(&self) {
        self.fallen.store(true, Ordering::SeqCst);
    }
}

/// Bytes carried from one end to the other until `silent`: then neither
/// read nor closed.
fn carry(mut from: TcpStream, mut to: TcpStream, silent: &AtomicBool) {
    from.set_read_timeout(Some(Duration::from_millis(20)))
        .unwrap();
    let mut bytes = [0u8; 16 * 1024];
    loop {
        if silent.load(Ordering::SeqCst) {
            loop {
                std::thread::park();
                let _ = (&from, &to);
            }
        }
        match from.read(&mut bytes) {
            Ok(0) => break,
            Ok(read) => {
                if silent.load(Ordering::SeqCst) {
                    continue;
                }
                if to.write_all(&bytes[..read]).is_err() {
                    break;
                }
            }
            Err(timed)
                if matches!(
                    timed.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(_) => break,
        }
    }
    let _ = to.shutdown(std::net::Shutdown::Write);
}

/// The bound PR 1a's cluster proof holds a surviving database's item to.
const SERVED_WITHIN: Duration = Duration::from_secs(10);

/// PR 257, failure 2: group 1 holds one partition in database 0, where the
/// record places it, and one at home in database 1. Database 1 falls
/// silent. An act on the database-0 partition is answered within the bound,
/// through its owner's member and through the other group's (M2 6.2: only
/// items the record names there are affected; items in other databases are
/// served). Before, every act read every database's heads for the control
/// partition's, database 0's, and waited for the silent one.
///
/// A read naming the account is not held to it here: it asks the heads of
/// its partition's owner's home and of every other database first
/// (`Spread::follow_owner`, an interim), and waits for the silent one.
#[test]
fn an_item_in_the_first_database_is_served_while_its_owners_home_is_silent() {
    // A runtime of the test's own, left without waiting: its members hold
    // sessions that never answer, which a runtime's drop would wait for.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let served = runtime.block_on(served_beside_a_silent_database());
    runtime.shutdown_background();
    if let Err(late) = served {
        panic!("{late}");
    }
}

async fn served_beside_a_silent_database() -> Result<(), String> {
    let (away, home) = (partition_of(1, 0), partition_of(1, 1));
    assert_ne!(away, home);
    let silence = Arc::new(Silence::before(&url()));
    // Never dropped: each store's pool would wait for its silent sessions.
    let h = std::mem::ManuallyDrop::new(blocking({
        let placed = [(away.clone(), 0)];
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &placed, &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    assert_eq!((h.one.1.of(&away), h.one.1.of(&home)), (0, 1));
    let served = accounts_in("ACC-SILENT-A", &away, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    let lost = accounts_in("ACC-SILENT-H", &home, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    for account in [&served, &lost] {
        write_within(&h.one.0, account, "before", SERVED_WITHIN)
            .await
            .unwrap();
    }
    silence.falls();
    // What is lost is asked for first, as the run's other acts were.
    let asked = {
        let (bus, lost) = (Arc::clone(&h.one.0), lost.clone());
        tokio::spawn(async move { write_within(&bus, &lost, "lost", SERVED_WITHIN).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut late = Vec::new();
    for (who, member) in [("its owner's", &h.one), ("the other group's", &h.zero)] {
        let began = Instant::now();
        let written = tokio::time::timeout(
            SERVED_WITHIN * 2,
            write_within(&member.0, &served, "database 1 silent", SERVED_WITHIN),
        )
        .await;
        let took = began.elapsed();
        if !matches!(written, Ok(Ok(()))) || took >= SERVED_WITHIN {
            late.push(format!(
                "an act through {who} member took {took:?}: {written:?}"
            ));
        }
    }
    asked.abort();
    if late.is_empty() {
        Ok(())
    } else {
        Err(late.join("; "))
    }
}
