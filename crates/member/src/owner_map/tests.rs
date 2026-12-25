use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use meridian_bus::routing::{Token, Unread as NotReadBecause};

use super::*;

/// A book's reader of a record at `open`, and its map, holding one entry.
fn reader_at(
    open: impl Fn() -> Result<postgres::Client, String> + Send + Sync + 'static,
) -> (OwnerMapReader, Arc<OwnerMap>) {
    let open = move || open().map_err(Unread::Failed);
    let map = Arc::new(OwnerMap::new());
    map.correct("lake", "control", false, "g0", Token::new(1, 3), 1);
    (on_the_record("bor", Arc::new(open), Arc::clone(&map)), map)
}

/// The connections a silent database took. Ended when dropped, as its
/// machine's loss ends them, so a test that fails leaves no thread waiting.
#[derive(Default)]
struct Took(Arc<Mutex<Vec<TcpStream>>>);

impl Drop for Took {
    fn drop(&mut self) {
        for peer in self.0.lock().unwrap().iter() {
            let _ = peer.shutdown(Shutdown::Both);
        }
    }
}

/// A control database that takes a connection and what is sent on it, and
/// answers nothing, as one whose process is stopped: no limit of the
/// client's own ends that. The read is given up all the same, off the
/// runtime's one thread, the map held stays, and however many reads follow
/// make no second session beside the first.
#[tokio::test]
async fn a_silent_record_is_given_up_in_5_s_and_holds_one_session() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let at = listener.local_addr().unwrap();
    let took = Took::default();
    let held = Arc::clone(&took.0);
    std::thread::spawn(move || {
        for peer in listener.incoming() {
            held.lock().unwrap().push(peer.unwrap());
        }
    });
    let opened = Arc::new(AtomicU32::new(0));
    let sessions = Arc::clone(&opened);
    let (reader, map) = reader_at(move || {
        sessions.fetch_add(1, Ordering::SeqCst);
        let url = format!("postgres://m:m@{at}/record?sslmode=disable");
        let config = meridian_changes::database_config(&url).map_err(|e| e.to_string())?;
        let client = config.connect(postgres::NoTls).map_err(|e| e.to_string())?;
        Ok(client)
    });

    let beats = Arc::new(AtomicU32::new(0));
    let beating = Arc::clone(&beats);
    let heart = tokio::spawn(async move {
        loop {
            meridian_clock::wait(Duration::from_millis(100)).await;
            beating.fetch_add(1, Ordering::SeqCst);
        }
    });
    let began = meridian_clock::moment();
    let unread = reader.read().await.unwrap_err();
    let waited = meridian_clock::moment() - began;
    assert!(matches!(unread, NotReadBecause::NotRead(_)));
    let said = unread.to_string();
    assert!(said.contains(seat::CONTROL_SILENT), "{said}");
    assert!(
        waited <= DATABASE_GIVE_UP + Duration::from_millis(500),
        "{waited:?}"
    );
    let soon = meridian_clock::Deadline::after(Duration::from_millis(300));
    assert!(!reader.read_first(&soon).await);
    heart.abort();
    assert!(beats.load(Ordering::SeqCst) > 30, "the runtime went on");
    assert_eq!(opened.load(Ordering::SeqCst), 1, "one session");
    assert_eq!(map.read_position(), None);
    assert_eq!(map.owner("lake", "control", false).unwrap().segment, "g0");
}

/// A component's map is asked of the conductor over the bus from its start,
/// for as long as it runs: held within a second, and asked for again.
#[tokio::test(start_paused = true)]
async fn a_components_map_is_followed_over_the_bus() {
    use meridian_domain::v1::{ReadOwnerMapReply, StoreShape};
    use prost::Message as _;
    let bus = Arc::new(meridian_bus::Bus::single(
        "analytics-1",
        Arc::new(meridian_bus::MemoryBackend::new()),
        Arc::new(meridian_clock::ManualClock::at(1)),
    ));
    let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
    let asks = Arc::clone(&asked);
    bus.serve(meridian_bus::routing::READ_OWNER_MAP, move |_| {
        asks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let reply = ReadOwnerMapReply {
            map_position: 5,
            generation: 1,
            shapes: vec![StoreShape {
                store: "lake".into(),
                shape_number: 1,
            }],
            ..Default::default()
        };
        Ok((
            "meridian.v1.ReadOwnerMapReply".into(),
            reply.encode_to_vec(),
        ))
    });
    let map = follow("analytics", &bus);
    meridian_clock::wait(Duration::from_millis(1_100)).await;
    assert!(map.read_position().is_some(), "read at its start");
    let first = asked.load(std::sync::atomic::Ordering::SeqCst);
    meridian_clock::wait(Duration::from_secs(11)).await;
    assert!(
        asked.load(std::sync::atomic::Ordering::SeqCst) > first,
        "and on the timer"
    );
}
