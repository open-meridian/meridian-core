//! A store's members whose broker comes back without their login (M2 4.1.2;
//! DL 2026-12-26, 1226y.1): the one-server broker, which knows it, then the
//! test cluster, which doesn't, at one address.

use meridian_bus::LoginAnswer;

use super::super::super::asked::NOT_READY_LOGIN_REFUSED;
use super::super::super::refused::REFUSED_AT_THE_LOGIN;
use super::*;

/// One address, and the server it leads to: moved, every connection
/// through it is cut, and the next is to the new one.
async fn relay(first: String) -> (String, tokio::sync::watch::Sender<String>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap().to_string();
    let (to, going) = tokio::sync::watch::channel(first);
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let mut going = going.clone();
            tokio::spawn(async move {
                let server = going.borrow_and_update().clone();
                if let Ok(mut server) = tokio::net::TcpStream::connect(server).await {
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
                        _ = going.changed() => {}
                    }
                }
            });
        }
    });
    (at, to)
}

/// A member's bus on a connection of its own to `url`.
async fn at(url: &str) -> Result<(Arc<NatsBackend>, Arc<Bus>), meridian_bus::BusError> {
    let backend = Arc::new(NatsBackend::connect(url).await?);
    let bus = Bus::single(
        "cut",
        Arc::clone(&backend) as Arc<dyn meridian_bus::Backend>,
        Arc::new(meridian_clock::SystemClock),
    );
    Ok((backend, Arc::new(bus)))
}

/// The writer gives its Lease up, once, with its own cause; its standby
/// says its login refused and takes nothing, and the writer's process
/// cannot come back to take it either. Their login known again, one member
/// takes the Lease.
#[test]
#[ignore = "needs the test broker and its three-server cluster: make test-broker runs it"]
fn a_writer_whose_login_the_broker_refuses_gives_its_lease_up_and_no_standby_takes_it() {
    logged(is_refused_at_the_login);
}

async fn is_refused_at_the_login(log: Warned) {
    let url = std::env::var("MERIDIAN_TEST_BROKER_URL")
        .expect("MERIDIAN_TEST_BROKER_URL is not set: run this with `make test-broker`");
    let cluster = std::env::var("MERIDIAN_TEST_BROKER_CLUSTER_URLS")
        .expect("MERIDIAN_TEST_BROKER_CLUSTER_URLS is not set: run this with `make test-broker`");
    let (login, knows) = url.rsplit_once('@').expect("the test URL names its user");
    let knows = knows.trim_end_matches('/').to_string();
    let refuses = cluster.split(',').next().unwrap();
    let refuses = refuses.trim_start_matches("nats://").to_string();
    let (through, moved_to) = relay(knows.clone()).await;
    let url = format!("{login}@{through}");
    let topic = meridian_changes::read_changes_topic("cut");
    let free = Some(String::new());

    let (_writers, bus) = at(&url).await.expect("the broker knows the login");
    bus.serve(&topic, |_| {
        Ok(("meridian.v1.ReadChangesReply".to_string(), Vec::new()))
    });
    let api = Unreliable::default();
    let mut elector = a_member(&api, "cut-a_1", LEASE);
    assert_eq!(
        elector.look(Instant::now(), now_ns()).await,
        Ok(Standing::Held)
    );
    let downs = Arc::new(std::sync::Mutex::new(Vec::new()));
    let said = Arc::clone(&downs);
    super::super::super::kept::leased(
        Arc::new(tokio::sync::Mutex::new(elector)),
        false,
        Some((Arc::clone(&bus), "cut")),
        ("bor", ServingOn::default()),
        || 5,
        Arc::new(|| Ok(5)),
        move |_, why| said.lock().unwrap().push(why.to_string()),
    );
    let on = at(&url).await.expect("the broker knows the login");
    let standby = a_standby_of("cut", on, a_member(&api, "cut-b_1", LEASE));
    assert!(
        happens(10 * SECOND, || standby.seen.not_taking().is_none()).await,
        "beside its writer the standby could not take the Lease: {:?}",
        standby.seen.not_taking()
    );
    assert_eq!(holder(&api), Some("cut-a_1".into()));

    moved_to.send_replace(refuses);
    let moved = tokio::time::Instant::now();
    assert!(
        happens(10 * SECOND, || bus.refused(&topic).lost).await,
        "its connection is not lost"
    );
    let lost = moved.elapsed();
    assert!(
        happens(30 * SECOND, || holder(&api) == free).await,
        "the writer keeps its Lease: {:?}",
        bus.refused(&topic)
    );
    let released = moved.elapsed();
    assert!(
        released - lost >= LEASE,
        "released {released:?} after the move"
    );
    assert_eq!(bus.login_refused(&topic).await, LoginAnswer::Refused);
    assert!(at(&url).await.is_err(), "its process has no connection");
    // Ten of the standby's looks at the free Lease.
    let until = tokio::time::Instant::now() + 10 * SECOND;
    while tokio::time::Instant::now() < until {
        assert_eq!(holder(&api), free, "taken where the login is refused");
        assert_eq!(standby.seen.not_taking(), Some(NotTaking::NoConnection));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(*downs.lock().unwrap(), [REFUSED_AT_THE_LOGIN]);
    assert_eq!(log.count(NOT_READY_LOGIN_REFUSED), 1, "said once");

    moved_to.send_replace(knows);
    let back = tokio::time::Instant::now();
    assert!(
        happens(60 * SECOND, || holder(&api) == Some("cut-b_1".into())).await,
        "nobody took the Lease on the broker that knows the login: {:?}",
        standby.seen.not_taking()
    );
    println!(
        "the connection said lost {lost:?} after the move, the Lease released {:?} after that; \
         taken {:?} after the login was known again",
        released - lost,
        back.elapsed()
    );
    standby.stopped().await;
}
