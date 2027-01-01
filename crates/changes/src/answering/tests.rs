//! What is heard, and `sslmode` as the driver settles it by itself, against
//! listeners that answer as a server does and need no database.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread::JoinHandle;

use super::*;
use crate::tls;

/// A socket that fails each read so.
struct Fails(io::ErrorKind);

impl AsyncRead for Fails {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Poll::Ready(Err(self.0.into()))
    }
}

/// A session's read the member's kernel gave up on, or a network it can't
/// reach, leaves its database marked; the server's reset or close ends it.
#[test]
fn a_read_the_kernel_gave_up_on_is_not_heard() {
    use io::ErrorKind::*;
    for (ends, still) in [
        (TimedOut, true),
        (HostUnreachable, true),
        (ConnectionReset, false),
        (UnexpectedEof, false),
    ] {
        let answers = Answers::of("database 7");
        answers.said().unanswered = Some(Deadline::after(Duration::ZERO));
        let mut session = Listening {
            socket: Fails(ends),
            answers: Some(Arc::clone(&answers)),
            ends: None,
            ended: false,
        };
        let mut byte = [0];
        let mut into = ReadBuf::new(&mut byte);
        let mut polls = Context::from_waker(Waker::noop());
        let read = Pin::new(&mut session).poll_read(&mut polls, &mut into);
        assert!(matches!(read, Poll::Ready(Err(_))));
        assert_eq!(answers.refusal().is_some(), still, "{ends:?}");
        assert_eq!(refused(&io::Error::from(ends)), !still, "{ends:?}");
    }
}

/// A key and a certificate for `localhost`, its own authority, made for this
/// test in a folder of its own that goes with it.
fn made() -> (rustls::ServerConfig, DatabaseTls) {
    static MADE: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let nth = MADE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let folder = format!("meridian-answering-{}-{nth}", std::process::id());
    let folder = std::env::temp_dir().join(folder);
    std::fs::create_dir(&folder).unwrap();
    let at = |name: &str| folder.join(name).to_str().unwrap().to_string();
    let (asks, key, cert) = (at("asks"), at("key"), at("cert"));
    let says = "[req]\nprompt=no\ndistinguished_name=n\nx509_extensions=x\n[n]\nCN=localhost\n\
        [x]\nsubjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n";
    std::fs::write(&asks, says).unwrap();
    let made = std::process::Command::new("openssl")
        .args([
            "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
        ])
        .args(["-config", &asks, "-keyout", &key, "-out", &cert])
        .output()
        .expect("openssl, which every image with ca-certificates has");
    assert!(made.status.success(), "{made:?}");
    let server = rustls::ServerConfig::builder_with_provider(tls::provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            tls::certificates(&cert).unwrap(),
            tls::private_key(&key).unwrap(),
        )
        .unwrap();
    let trusts = tls::config_with(rustls::RootCertStore::empty(), Some(&cert)).unwrap();
    for file in [asks, key, cert] {
        std::fs::remove_file(file).unwrap();
    }
    std::fs::remove_dir(folder).unwrap();
    (server, DatabaseTls::new(trusts))
}

/// A server of one session, offering TLS where it is given a certificate:
/// whether the session began over it, or none where it never began.
fn server(offers: Option<rustls::ServerConfig>) -> (u16, JoinHandle<Option<bool>>) {
    /// The startup message read and the session let in, by what it says.
    fn begins(mut session: impl Read + Write) -> Option<()> {
        let mut length = [0; 4];
        session.read_exact(&mut length).ok()?;
        let mut startup = vec![0; u32::from_be_bytes(length) as usize - 4];
        session.read_exact(&mut startup).ok()?;
        assert!(startup.starts_with(&[0, 3, 0, 0]), "not in the clear");
        // AuthenticationOk, ReadyForQuery.
        session.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").ok()?;
        let _ = session.read(&mut [0; 16]);
        Some(())
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let served = thread::spawn(move || {
        let (mut client, _): (TcpStream, _) = listener.accept().unwrap();
        let mut asked = [0; 8];
        client.read_exact(&mut asked).unwrap();
        assert_eq!(asked, [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]);
        client
            .write_all(if offers.is_some() { b"S" } else { b"N" })
            .unwrap();
        let Some(offers) = offers else {
            return begins(client).map(|()| false);
        };
        let session = rustls::ServerConnection::new(Arc::new(offers)).unwrap();
        begins(rustls::StreamOwned::new(session, client)).map(|()| true)
    });
    (port, served)
}

/// A look whose caller's time is over is answered all the same: ended with
/// it, it would leave a database that answers marked.
#[test]
fn a_check_is_given_its_bound_whatever_is_left_to_its_caller() {
    let (port, served) = server(None);
    let config = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u");
    let answers = Answers::of("database 7");
    let opens = Opens::new(
        config.parse().unwrap(),
        made().1,
        Some(Arc::clone(&answers)),
    );
    until(Deadline::after(Duration::ZERO), || opens.look(None));
    assert!(answers.said().unanswered.is_none());
    assert_eq!(served.join().unwrap(), None);
}

/// A waiter that finds its database quiet while a check of it is already
/// out looks for what is left of that check's bound and no longer: the
/// database is known by then as not answering, whatever a look would hear
/// after, and a look given a bound of its own had the ask wait two. Quiet is
/// counted from when the database was last heard, so it ends before the
/// bound of any check sent after: here by 300 ms.
#[test]
fn a_look_beside_a_check_already_out_ends_with_that_checks_bound() {
    // Every session taken, none answered or closed.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        let held: Vec<TcpStream> = listener.incoming().flatten().collect();
        drop(held);
    });
    let config = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u");
    let pool = crate::pool(2).connection_timeout(Duration::from_secs(10));
    let answers = Answers::of("database 7");
    let sessions = Sessions::without_waiting(pool, config.parse().unwrap(), made().1, answers);
    let sessions = sessions.unwrap();
    #[expect(
        clippy::disallowed_methods,
        reason = "no session is held: the test's own wait, before its first ask"
    )]
    thread::sleep(Duration::from_millis(300));

    let asked = std::time::Instant::now();
    let refused = sessions.get().err().expect("no session of a silent one");
    let took = asked.elapsed();
    assert!(matches!(refused, NoSession::NotAnswering(_)), "{refused}");
    assert!(took >= ANSWERS_WITHIN, "its check's bound, whole: {took:?}");
    assert!(
        took < ANSWERS_WITHIN + 2 * LOOKS_EVERY,
        "and no second: {took:?}"
    );
}

/// How a session with `mode` began on a server that `offers` TLS or not, by
/// this module's stream and by the driver alone: the same.
fn began(mode: &str, offers: bool) -> Option<bool> {
    let [ours, driver] = [true, false].map(|ours| {
        let (certified, trusts) = made();
        let (port, served) = server(offers.then_some(certified));
        let url = format!("host=localhost hostaddr=127.0.0.1 port={port} user=u sslmode={mode}");
        let config: postgres::Config = url.parse().unwrap();
        let opened = match ours {
            true => Opens::new(config, trusts, None).open(),
            false => config.connect(trusts),
        };
        let opened = opened.map(drop).map_err(|failed| failed.to_string());
        let began = served.join().unwrap();
        assert_eq!(opened.is_ok(), began.is_some(), "{opened:?}");
        began
    });
    assert_eq!(ours, driver, "not as the driver settles it");
    ours
}

#[test]
fn prefer_goes_over_tls_where_it_is_offered() {
    assert_eq!(began("prefer", true), Some(true));
}

#[test]
fn prefer_goes_on_in_the_clear_where_it_is_not() {
    assert_eq!(began("prefer", false), Some(false));
}

#[test]
fn require_goes_over_tls_where_it_is_offered() {
    assert_eq!(began("require", true), Some(true));
}

#[test]
fn require_is_refused_where_it_is_not() {
    assert_eq!(began("require", false), None);
}
