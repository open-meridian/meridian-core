//! A database gone silent, as an isolated primary is: its sessions accepted
//! and never answered, never refused (M2 6.2, E3).

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// A listener that carries each session on to a database until it
/// [`Silence::falls`]: from then on every session, open or new, is held
/// and never answered or closed.
pub struct Silence {
    port: u16,
    fallen: Arc<AtomicBool>,
    /// Set by [`Silence::breaks`]: every session closed, and none taken.
    broken: Arc<AtomicBool>,
}

impl Silence {
    /// Before the database `url` reaches.
    pub fn before(url: &str) -> Silence {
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
        let broken = Arc::new(AtomicBool::new(false));
        let closed = Arc::clone(&broken);
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                if closed.load(Ordering::SeqCst) {
                    continue;
                }
                let silent = Arc::clone(&silent);
                let closed = Arc::clone(&closed);
                let upstream = upstream.clone();
                std::thread::spawn(move || {
                    if !silent.load(Ordering::SeqCst) {
                        if let Ok(server) = TcpStream::connect(&upstream) {
                            let back = (server.try_clone().unwrap(), client.try_clone().unwrap());
                            let (silent_back, closed_back) =
                                (Arc::clone(&silent), Arc::clone(&closed));
                            std::thread::spawn(move || {
                                carry(back.0, back.1, &silent_back, &closed_back)
                            });
                            carry(client, server, &silent, &closed);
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
        Silence {
            port,
            fallen,
            broken,
        }
    }

    /// `url`, reached through this listener ([`Self::reached_at`]).
    pub fn through(&self, url: &str) -> String {
        Self::reached_at(self.port, url)
    }

    /// `url` as a listener here on `port` reaches it: at its address,
    /// 127.0.0.1, whatever host the database is on (CI's is
    /// `core-postgres`).
    pub fn reached_at(port: u16, url: &str) -> String {
        let config: postgres::Config = url.parse().expect("a postgres url");
        let host = match &config.get_hosts()[0] {
            postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            other => panic!("the test database is not on TCP: {other:?}"),
        };
        let at = format!("@{host}:{}/", config.get_ports()[0]);
        assert_eq!(url.matches(&at).count(), 1, "{url}");
        url.replace(&at, &format!("@127.0.0.1:{}/", port))
    }

    /// Silent from here on: its sessions, open and new, held.
    pub fn falls(&self) {
        self.fallen.store(true, Ordering::SeqCst);
    }

    /// Carrying its next sessions again; those it held stay held.
    pub fn ends(&self) {
        self.fallen.store(false, Ordering::SeqCst);
    }

    /// The database gone, as one whose sessions the network ended is (the
    /// cluster's `tcp_user_timeout`): each session closed, none taken, so
    /// a read of it fails where a silent one waits.
    pub fn breaks(&self) {
        self.broken.store(true, Ordering::SeqCst);
    }
}

/// Bytes carried from one end to the other until `silent`: then neither
/// read nor closed. Until `broken`: then closed.
fn carry(mut from: TcpStream, mut to: TcpStream, silent: &AtomicBool, broken: &AtomicBool) {
    from.set_read_timeout(Some(Duration::from_millis(20)))
        .unwrap();
    let mut bytes = [0u8; 16 * 1024];
    loop {
        if broken.load(Ordering::SeqCst) {
            let _ = from.shutdown(std::net::Shutdown::Both);
            let _ = to.shutdown(std::net::Shutdown::Both);
            return;
        }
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
