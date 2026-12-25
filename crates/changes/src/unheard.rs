//! A commit that landed and whose answer is not heard: what a cut connection
//! or a failover leaves a writer with, and what a session ended before its
//! commit can't show, since that commit rolled back. A store under test
//! reaches its database through a [`Way`], which carries its sessions as
//! they are until it is told to lose an answer. Tests only: behind the
//! `scratch` feature, as [`crate::scratch`].

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// Postgres's port where a URL names none.
const PORT: u16 = 5432;

/// The kind of the message a statement's answer ends with, without which its
/// driver holds no answer; what it says is whether a transaction is open.
const READY: u8 = b'Z';
const NONE_OPEN: u8 = b'I';

/// The way to a test's database.
pub struct Way {
    url: String,
    lose: Arc<Mutex<Option<Lose>>>,
}

/// The answer to lose: the first commit's after which `landed`, asked of the
/// database at `at` itself, answers true.
struct Lose {
    at: String,
    landed: String,
}

impl Way {
    /// A way to the database at `url`, for as long as the test's process
    /// lives. It holds no [`crate::scratch::Scratch`].
    pub fn to(url: &str) -> Way {
        let (before, rest) = url.split_once('@').expect("a database URL names its user");
        let (server, after) = rest
            .split_once('/')
            .expect("a database URL names its database");
        let server = match server.contains(':') {
            true => server.to_string(),
            false => format!("{server}:{PORT}"),
        };
        let listener = TcpListener::bind("127.0.0.1:0").expect("a port of its own");
        let here = listener.local_addr().expect("its address");
        let lose = Arc::<Mutex<Option<Lose>>>::default();
        let losing = Arc::clone(&lose);
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let server = TcpStream::connect(&server).expect("the test database");
                carry(client, server, Arc::clone(&losing));
            }
        });
        Way {
            url: format!("{before}@{here}/{after}"),
            lose,
        }
    }

    /// The URL of the database by this way.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// From here on, the first commit after which `landed` -- a statement
    /// answering one boolean, asked of the database at `at` past this way --
    /// is true is answered to nobody: it stands, and its session is cut.
    pub fn lose_once(&self, at: &str, landed: &str) {
        *self.held() = Some(Lose {
            at: at.to_string(),
            landed: landed.to_string(),
        });
    }

    /// Whether the answer [`Way::lose_once`] names was lost.
    pub fn lost(&self) -> bool {
        self.held().is_none()
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Option<Lose>> {
        self.lose.lock().unwrap_or_else(|held| held.into_inner())
    }
}

/// One session carried between `client` and `server`, until either ends it
/// or its answer is the one to lose.
fn carry(client: TcpStream, server: TcpStream, lose: Arc<Mutex<Option<Lose>>>) {
    let both = |stream: &TcpStream| {
        let _ = stream.set_nodelay(true);
        stream.try_clone().expect("a second handle")
    };
    let (mut asks, mut to) = (both(&client), both(&server));
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut asks, &mut to);
        let _ = to.shutdown(Shutdown::Both);
    });
    let (mut answers, mut back) = (server, client);
    std::thread::spawn(move || {
        let mut open = false;
        while let Ok(message) = next(&mut answers) {
            if message[0] == READY {
                let was = std::mem::replace(&mut open, message[5] != NONE_OPEN);
                if was && !open && loses(&lose) {
                    break;
                }
            }
            if back.write_all(&message).is_err() {
                break;
            }
        }
        for stream in [&back, &answers] {
            let _ = stream.shutdown(Shutdown::Both);
        }
    });
}

/// The server's next message whole: its kind, its length, what it says.
fn next(from: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut message = vec![0; 5];
    from.read_exact(&mut message)?;
    let length = u32::from_be_bytes([message[1], message[2], message[3], message[4]]);
    message.resize(length as usize + 1, 0);
    from.read_exact(&mut message[5..])?;
    Ok(message)
}

/// Whether the transaction just ended is the one whose answer is lost, once.
fn loses(lose: &Mutex<Option<Lose>>) -> bool {
    let mut held = lose.lock().unwrap_or_else(|held| held.into_inner());
    let found = held.as_ref().is_some_and(|lose| {
        postgres::Client::connect(&lose.at, postgres::NoTls)
            .and_then(|mut client| client.query_one(&lose.landed, &[]))
            .expect("what landed, read past the way")
            .get(0)
    });
    if found {
        *held = None;
    }
    found
}
