//! A broker enough for a real binary to be asked over: core NATS's text
//! protocol, each message passed to every subscription it matches.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

/// A connection's number, a subscription's subject and its number there.
type Held = Arc<Mutex<Vec<(usize, String, String, Arc<Mutex<TcpStream>>)>>>;

/// Its address, for `MERIDIAN_BROKER_URL`: it runs until the tests end.
pub fn started() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let held = Held::default();
    std::thread::spawn(move || {
        for (number, client) in listener.incoming().flatten().enumerate() {
            let held = Arc::clone(&held);
            std::thread::spawn(move || {
                let _ = carried(number, client, &held);
                held.lock().unwrap().retain(|(of, ..)| *of != number);
            });
        }
    });
    format!("nats://127.0.0.1:{port}")
}

fn carried(number: usize, client: TcpStream, held: &Held) -> std::io::Result<()> {
    let to = Arc::new(Mutex::new(client.try_clone()?));
    let info = r#"{"server_id":"T","server_name":"T","version":"2.10.0","proto":1,"headers":true,"max_payload":8388608,"client_id":1,"host":"127.0.0.1","port":4222,"go":"","nonce":""}"#;
    write!(to.lock().unwrap(), "INFO {info}\r\n")?;
    let mut from = BufReader::new(client);
    loop {
        let mut line = String::new();
        if from.read_line(&mut line)? == 0 {
            return Ok(());
        }
        let words: Vec<&str> = line.split_whitespace().collect();
        match words.as_slice() {
            ["PING"] => to.lock().unwrap().write_all(b"PONG\r\n")?,
            ["SUB", subject, .., sid] => held.lock().unwrap().push((
                number,
                subject.to_string(),
                sid.to_string(),
                Arc::clone(&to),
            )),
            // One told to end after so many is ended with its connection.
            ["UNSUB", sid] => {
                (held.lock().unwrap()).retain(|(of, _, its, _)| !(*of == number && its == sid))
            }
            [verb @ ("PUB" | "HPUB"), subject, rest @ ..] => {
                let mut body = vec![0; rest.last().unwrap().parse::<usize>().unwrap() + 2];
                from.read_exact(&mut body)?;
                let said = if *verb == "PUB" { "MSG" } else { "HMSG" };
                let every = held.lock().unwrap().clone();
                for (_, _, sid, to) in every.iter().filter(|(_, of, ..)| matches(of, subject)) {
                    let head = format!("{said} {subject} {sid} {}\r\n", rest.join(" "));
                    let _ = to
                        .lock()
                        .unwrap()
                        .write_all(&[head.as_bytes(), &body].concat());
                }
            }
            _ => {}
        }
    }
}

fn matches(pattern: &str, subject: &str) -> bool {
    let mut words = subject.split('.');
    for part in pattern.split('.') {
        match (part, words.next()) {
            (">", Some(_)) => return true,
            (part, Some(word)) if part == "*" || part == word => {}
            _ => return false,
        }
    }
    words.next().is_none()
}
