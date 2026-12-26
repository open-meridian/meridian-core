//! One of the book's databases silent, as an isolated primary is: its
//! sessions accepted and never answered, never refused (M2 6.2, E3; PR 257,
//! run 51484592394). What the record names in the others is served.

use super::*;
use meridian_bor::booking_service::BOOK_ORDER;
use meridian_bor::order_service::{
    ACCEPT_EXECUTION, CREATE_PLACEMENT, DONT_KNOW_EXECUTION, PROPOSE_ORDER, RELEASE_ORDER,
    REPORT_EXECUTION,
};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

#[path = "silent/expiry.rs"]
mod expiry;
#[path = "silent/owners.rs"]
mod owners;
#[path = "silent/places.rs"]
mod places;
#[path = "silent/reads.rs"]
mod reads;
#[path = "silent/record.rs"]
mod record;

/// A listener that carries each session on to a database until it
/// [`Silence::falls`]: from then on every session, open or new, is held
/// and never answered or closed.
struct Silence {
    port: u16,
    fallen: Arc<AtomicBool>,
    /// Set by [`Silence::breaks`]: every session closed, and none taken.
    broken: Arc<AtomicBool>,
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

    /// `url`, reached through this listener: at its address, 127.0.0.1,
    /// whatever host the database is on (CI's is `core-postgres`).
    fn through(&self, url: &str) -> String {
        let config: postgres::Config = url.parse().expect("a postgres url");
        let host = match &config.get_hosts()[0] {
            postgres::config::Host::Tcp(host) => host.clone(),
            #[cfg(unix)]
            other => panic!("the test database is not on TCP: {other:?}"),
        };
        let at = format!("@{host}:{}/", config.get_ports()[0]);
        assert_eq!(url.matches(&at).count(), 1, "{url}");
        url.replace(&at, &format!("@127.0.0.1:{}/", self.port))
    }

    fn falls(&self) {
        self.fallen.store(true, Ordering::SeqCst);
    }

    /// The database gone, as one whose sessions the network ended is (the
    /// cluster's `tcp_user_timeout`): each session closed, none taken, so
    /// a read of it fails where a silent one waits.
    fn breaks(&self) {
        self.broken.store(true, Ordering::SeqCst);
    }
}

/// A database named by a host that is not this one, as CI's is
/// (`core-postgres:5432`; run 51527790962), is reached through the
/// listener where it listens: 127.0.0.1 at its port, the rest of the URL
/// as it was. It needs no database.
#[test]
fn a_database_on_another_host_is_reached_through_the_listener_at_its_own_address() {
    let silence = Silence {
        port: 49152,
        fallen: Arc::default(),
        broken: Arc::default(),
    };
    assert_eq!(
        silence.through("postgres://u:p@core-postgres:5432/x?options=-c%20search_path%3Ds"),
        "postgres://u:p@127.0.0.1:49152/x?options=-c%20search_path%3Ds"
    );
}

/// What a fixture made, dropped as its test's body ends: its stores are
/// never dropped, their sessions never answering, so the last clone of
/// each database's and the record's `Scratch` never is, and the run left
/// them behind (PO 65; `check-store-leftovers`).
struct Swept(Vec<Scratch>);

impl Swept {
    fn after(h: &TwoDatabases) -> Swept {
        Swept(h.urls.iter().chain([&h.record]).cloned().collect())
    }
}

impl Drop for Swept {
    fn drop(&mut self) {
        for made in &self.0 {
            made.drop_now();
        }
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
    let _swept = Swept::after(&h);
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

/// A listed call of multiplier 100, as the members' instrument store
/// answers it; every other record stays an equity.
pub(super) const CALL: &str = "INS-SILENT-CALL";

pub(super) fn resolving_the_call(bus: &Bus) {
    bus.serve(RESOLVE_INSTRUMENT, |envelope| {
        let asked = ResolveInstrumentRequest::decode(&envelope.payload[..]).unwrap();
        let call = asked.instrument_id == CALL;
        Ok((
            "meridian.v1.ResolveInstrumentReply".into(),
            ResolveInstrumentReply {
                found: true,
                instrument: Some(InstrumentRecord {
                    instrument_id: asked.instrument_id.clone(),
                    asset_class: if call {
                        AssetClass::Derivative as i32
                    } else if asked.instrument_id.starts_with("INS-CASH-") {
                        AssetClass::Cash as i32
                    } else {
                        AssetClass::Equity as i32
                    },
                    instrument_type: if call {
                        InstrumentType::ListedOption as i32
                    } else {
                        0
                    },
                    listed_option: call.then(|| ListedOption {
                        contract_multiplier: d("100"),
                        ..Default::default()
                    }),
                    currency: "USD".into(),
                    version: 1,
                    ..Default::default()
                }),
            }
            .encode_to_vec(),
        ))
    });
}

/// An order-path message through `bus`, its caller waiting `within`.
pub(super) async fn order_within<M: Message, R: Message + Default>(
    bus: &Bus,
    topic: &str,
    message: &M,
    person: Option<&str>,
    within: Duration,
) -> Result<R, String> {
    let payload_type = format!(
        "meridian.v1.{}",
        std::any::type_name::<M>().rsplit("::").next().unwrap()
    );
    let stamp = Stamp {
        acting_for_subject: person.unwrap_or_default().to_string(),
        connectivity_allowed: true,
        ..Default::default()
    };
    asker::ask(
        bus,
        topic,
        &payload_type,
        message.encode_to_vec(),
        Some(within),
        &stamp,
    )
    .await
    .map(|(_, reply)| R::decode(&reply[..]).unwrap())
    .map_err(|failed| failed.to_string())
}

/// One call proposed and released in `account` through `bus`.
pub(super) async fn call_released(
    bus: &Bus,
    account: &str,
    within: Duration,
) -> Result<Order, String> {
    let order = call_proposed(bus, account, within).await?;
    call_let_go(bus, &order, within).await
}

/// One call proposed in `account` through `bus`.
async fn call_proposed(bus: &Bus, account: &str, within: Duration) -> Result<Order, String> {
    let proposed: OrderReply = order_within(
        bus,
        PROPOSE_ORDER,
        &ProposeOrderRequest {
            account_id: account.to_string(),
            instrument_id: CALL.into(),
            sleeve: "core".into(),
            side: Side::Buy as i32,
            quantity: d("1"),
            order_type: OrderType::Limit as i32,
            limit_price: usd("2.50"),
            time_in_force: TimeInForce::Day as i32,
            position_effect: PositionEffect::Open as i32,
            idempotency_key: unique("propose"),
            ..Default::default()
        },
        Some(PERSON),
        within,
    )
    .await?;
    Ok(proposed.order.unwrap())
}

/// `order` released through `bus`.
async fn call_let_go(bus: &Bus, order: &Order, within: Duration) -> Result<Order, String> {
    let released: OrderReply = order_within(
        bus,
        RELEASE_ORDER,
        &ReleaseOrderRequest {
            order_id: order.order_id.clone(),
            idempotency_key: String::new(),
        },
        Some(PERSON),
        within,
    )
    .await?;
    Ok(released.order.unwrap())
}

pub(super) async fn call_placed(
    bus: &Bus,
    order: &Order,
    within: Duration,
) -> Result<Placement, String> {
    let placed: PlacementReply = order_within(
        bus,
        CREATE_PLACEMENT,
        &CreatePlacementRequest {
            order_id: order.order_id.clone(),
            connectivity_instance_id: bus.instance_id().to_string(),
            quantity: d("1"),
            ..Default::default()
        },
        Some(PERSON),
        within,
    )
    .await?;
    Ok(placed.placement.unwrap())
}

/// The review of PR 257, findings 1 and 3: the same arrangement, with an
/// order for a call of multiplier 100 in the partition away from its
/// owner's home, and database 1 gone ([`Silence::breaks`]: a read of it
/// fails, as in the cluster, where a silent one waits). A venue's fill
/// naming its placement and no instrument is never booked at a multiplier
/// of one because the book read before the lock was not answered: it is
/// refused to be sent again, UNAVAILABLE. (Booked at 100 would hold the
/// property too.)
#[test]
fn a_fill_in_the_first_database_is_never_priced_unread_while_its_owners_home_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let held = runtime.block_on(priced_beside_a_silent_database());
    runtime.shutdown_background();
    if let Err(fault) = held {
        panic!("{fault}");
    }
}

async fn priced_beside_a_silent_database() -> Result<(), String> {
    let (away, home) = (partition_of(1, 0), partition_of(1, 1));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    assert_eq!((h.one.1.of(&away), h.one.1.of(&home)), (0, 1));
    resolving_the_call(&h.one.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let served = accounts_in("ACC-SILENT-F", &away, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &served, "before", SERVED_WITHIN).await?;
    let order = call_released(&h.one.0, &served, SERVED_WITHIN).await?;
    let placement = call_placed(&h.one.0, &order, SERVED_WITHIN).await?;
    silence.breaks();
    let mut faults = Vec::new();
    // The fill: refused to be sent again, or booked at its multiplier. Asked
    // of the member itself, as [`call_filled`]'s.
    let filled: Result<FactReply, String> = asker::of_the_member(order_within(
        &h.one.0,
        REPORT_EXECUTION,
        &ReportExecutionRequest {
            placement_id: placement.placement_id.clone(),
            account_id: served.clone(),
            venue_execution_id: unique("fill"),
            kind: ExecutionKind::VenueReported as i32,
            quantity: d("1"),
            price: usd("2.50"),
            trade_date: "2026-10-13".into(),
            settlement_date: "2026-10-14".into(),
            ..Default::default()
        },
        None,
        Duration::from_secs(120),
    ))
    .await;
    match filled {
        Err(refused) if refused.contains("unavailable") => {}
        Err(other) => faults.push(format!("the fill was not refused UNAVAILABLE: {other}")),
        Ok(reply) => {
            let gross = blocking(|| h.zero.1.database(0).journal(&served))
                .map(|entries| format!("{:?}", entries.last().map(|entry| &entry.body.lines)))
                .unwrap_or_else(|failed| failed.to_string());
            // 250.00 on the wire, never 2.50.
            if !gross.contains("low: 25000,") {
                faults.push(format!(
                    "the fill was booked with its record unread: execution {:?}, lines {gross}",
                    reply.execution.map(|e| e.execution_id)
                ));
            }
        }
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// PR 257, the gated acts: a proposal reads the escape hatch's setting, a
/// placement the agent-orders setting and the kill gate, each from the
/// control partition's book before its lock. The control partition is
/// database 0's (M2 2.2), so that read asks database 0 and no other: with
/// database 1 silent, a proposal, its release and its placement are
/// answered within the bound in the partition away from its owner's home
/// and in one at home in database 0. Before, the read looked for
/// `~control`'s row in every database wherever database 0 held none, and
/// every such act in the book waited for the silent one.
#[test]
fn a_gated_act_in_the_first_database_is_answered_while_another_is_silent() {
    gated(Silence::falls);
}

/// The same with database 1 gone ([`Silence::breaks`]), where the read
/// that waited was refused instead, and every such act with it.
#[test]
fn a_gated_act_in_the_first_database_is_answered_while_another_is_gone() {
    gated(Silence::breaks);
}

fn gated(lost: fn(&Silence)) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let answered = runtime.block_on(gated_beside_a_lost_database(lost));
    runtime.shutdown_background();
    if let Err(late) = answered {
        panic!("{late}");
    }
}

async fn gated_beside_a_lost_database(lost: fn(&Silence)) -> Result<(), String> {
    let (away, at_home) = (partition_of(1, 0), partition_of(0, 0));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    assert_eq!((h.one.1.of(&away), h.zero.1.of(&at_home)), (0, 0));
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let mut acted = Vec::new();
    for (which, member, partition) in [
        ("away from its owner's home", &h.one, &away),
        ("at home in database 0", &h.zero, &at_home),
    ] {
        resolving_the_call(&member.0);
        let account = accounts_in("ACC-SILENT-G", partition, 1, &member.0, member.1.as_ref())
            .await
            .remove(0);
        write_within(&member.0, &account, "before", SERVED_WITHIN).await?;
        acted.push((which, member, account));
    }
    lost(&silence);
    let mut late = Vec::new();
    for (which, member, account) in &acted {
        let mut order = None;
        for act in ["proposal", "release", "placement"] {
            let began = Instant::now();
            let answered = match (act, &order) {
                ("proposal", _) => call_proposed(&member.0, account, SERVED_WITHIN)
                    .await
                    .map(|proposed| order = Some(proposed)),
                ("release", Some(proposed)) => call_let_go(&member.0, proposed, SERVED_WITHIN)
                    .await
                    .map(|released| order = Some(released)),
                (_, Some(released)) => call_placed(&member.0, released, SERVED_WITHIN)
                    .await
                    .map(|_| ()),
                (_, None) => Err("its order was never proposed".into()),
            };
            let took = began.elapsed();
            if answered.is_err() || took >= SERVED_WITHIN {
                late.push(format!(
                    "a {act} in the partition {which} took {took:?}: {answered:?}"
                ));
            }
        }
    }
    if late.is_empty() {
        Ok(())
    } else {
        Err(late.join("; "))
    }
}

/// PR 257, the `read_after` wait (DL 2026-12-23 22:20, point 2): a read
/// carrying the `read_after` of an item written at home in database 0 is
/// held to that item's head, which is database 0's to answer: with
/// database 1 silent it is held within the bound, through the member of the
/// other group, which did not commit the write and so looks the head up
/// where the record places the item.
#[test]
fn a_read_after_an_item_in_the_first_database_is_held_while_another_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let held = runtime.block_on(read_after_beside_a_silent_database());
    runtime.shutdown_background();
    if let Err(late) = held {
        panic!("{late}");
    }
}

async fn read_after_beside_a_silent_database() -> Result<(), String> {
    let (away, at_home) = (partition_of(1, 0), partition_of(0, 0));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    assert_eq!((h.one.1.of(&away), h.zero.1.of(&at_home)), (0, 0));
    let account = accounts_in("ACC-SILENT-R", &at_home, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_within(&h.zero.0, &account, "before", SERVED_WITHIN).await?;
    let head =
        blocking(|| h.zero.1.database(0).heads()).map_err(|failed| failed.to_string())?[&at_home];
    let asked = meridian_bor::store::watermark_of(&[(at_home.clone(), head)].into());
    silence.falls();
    let began = Instant::now();
    let bus = Arc::clone(&h.one.0);
    let held = tokio::time::timeout(
        SERVED_WITHIN * 2,
        tokio::task::spawn_blocking(move || {
            meridian_bus::read_after::begin_read();
            bus.reads_after()
                .answer(LIST_POSITIONS, &asked, || Ok::<(), String>(()))
                .map(|_| ())
        }),
    )
    .await;
    let took = began.elapsed();
    if !matches!(held, Ok(Ok(Ok(())))) || took >= SERVED_WITHIN {
        return Err(format!(
            "a read after {at_home}'s head {head}, database 0's, took {took:?}: {held:?}"
        ));
    }
    Ok(())
}

/// PR 257, the reads (DL 2026-12-23 22:20, point 1; 22:23, point 2): the
/// arrangement of the first test, and what reads the account's book, its
/// partition placed by the record in database 0, while database 1 is
/// silent: a read naming the account, and each act that reads the book
/// before its lock -- a fill of a placement, which names its account as the
/// `ems` stamps it, and by what they act on alone an accept and a DK, by
/// their execution, and a booking, by its order. Each is answered within the bound, by its owner's member and
/// through the other group's. (An account's `journal`, the move's own read,
/// still asks every database, until PR 1c; the other reads one by one:
/// `reads`.)
#[test]
fn a_read_naming_an_account_in_the_first_database_is_answered_while_its_owners_home_is_silent() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let read = runtime.block_on(read_beside_a_silent_database());
    runtime.shutdown_background();
    if let Err(late) = read {
        panic!("{late}");
    }
}

async fn read_beside_a_silent_database() -> Result<(), String> {
    let (away, home) = (partition_of(1, 0), partition_of(1, 1));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    assert_eq!((h.one.1.of(&away), h.one.1.of(&home)), (0, 1));
    resolving_the_call(&h.one.0);
    resolving_the_call(&h.zero.0);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let served = accounts_in("ACC-SILENT-Q", &away, 1, &h.one.0, h.one.1.as_ref())
        .await
        .remove(0);
    write_within(&h.one.0, &served, "before", SERVED_WITHIN).await?;
    let members = [("its owner's", &h.one), ("the other group's", &h.zero)];
    let mut before = Vec::new();
    for _ in &members {
        let order = call_released(&h.one.0, &served, SERVED_WITHIN).await?;
        let placement = call_placed(&h.one.0, &order, SERVED_WITHIN).await?;
        let accepted = call_filled(&h.one.0, unmatched_in(&served)).await?;
        let unknown = call_filled(&h.one.0, unmatched_in(&served)).await?;
        before.push((order.order_id, placement.placement_id, accepted, unknown));
    }
    silence.falls();
    let mut late = Vec::new();
    for ((who, member), (order, placement, accepted, unknown)) in members.into_iter().zip(before) {
        let bus = &member.0;
        let mut timed = |act: &str, began: Instant, answered: Result<(), String>| {
            let took = began.elapsed();
            if answered.is_err() || took >= SERVED_WITHIN {
                late.push(format!(
                    "{act} through {who} member took {took:?}: {answered:?}"
                ));
            }
        };
        let began = Instant::now();
        let (spread, account) = (Arc::clone(&member.1), served.clone());
        let read = tokio::time::timeout(
            SERVED_WITHIN * 2,
            tokio::task::spawn_blocking(move || spread.book(&account).map(|b| b.entries.len())),
        )
        .await;
        let read = match read {
            Ok(Ok(Ok(entries))) if entries > 0 => Ok(()),
            other => Err(format!("{other:?}")),
        };
        timed("a read", began, read);
        let began = Instant::now();
        let filled = call_filled(
            bus,
            ReportExecutionRequest {
                placement_id: placement,
                account_id: served.clone(),
                ..venue_fill()
            },
        )
        .await;
        let fill = filled.clone().unwrap_or_default();
        timed("a fill", began, filled.map(|_| ()));
        let began = Instant::now();
        let answered: Result<AcceptExecutionReply, String> = order_within(
            bus,
            ACCEPT_EXECUTION,
            &AcceptExecutionRequest {
                execution_ids: vec![accepted],
                matched_order: Some(accept_execution_request::MatchedOrder::NewOrder(
                    NewOrderFromExecutions::default(),
                )),
                ..Default::default()
            },
            Some(PERSON),
            SERVED_WITHIN * 2,
        )
        .await;
        timed("an accept", began, answered.map(|_| ()));
        let began = Instant::now();
        let answered: Result<DontKnowExecutionReply, String> = order_within(
            bus,
            DONT_KNOW_EXECUTION,
            &DontKnowExecutionRequest {
                execution_ids: vec![unknown],
                reason: DkReason::NoMatchingOrder as i32,
                ..Default::default()
            },
            Some(PERSON),
            SERVED_WITHIN * 2,
        )
        .await;
        timed("a DK", began, answered.map(|_| ()));
        let began = Instant::now();
        let answered: Result<BookingReply, String> = order_within(
            bus,
            BOOK_ORDER,
            &BookOrderRequest {
                order_id: order,
                execution_ids: vec![fill],
                allocations: vec![Allocation {
                    account_id: served.clone(),
                    quantity: d("1"),
                    average_price: usd("2.50"),
                    gross_amount: usd("250"),
                    net_amount: usd("250"),
                    ..Default::default()
                }],
                ..Default::default()
            },
            Some(PERSON),
            SERVED_WITHIN * 2,
        )
        .await;
        timed("a booking", began, answered.map(|_| ()));
    }
    if late.is_empty() {
        Ok(())
    } else {
        Err(late.join("; "))
    }
}

/// A venue's fill of one call.
pub(super) fn venue_fill() -> ReportExecutionRequest {
    ReportExecutionRequest {
        venue_execution_id: unique("fill"),
        kind: ExecutionKind::VenueReported as i32,
        quantity: d("1"),
        price: usd("2.50"),
        trade_date: "2026-10-13".into(),
        settlement_date: "2026-10-14".into(),
        ..Default::default()
    }
}

/// One in `account` no order of the book's was sent for.
pub(super) fn unmatched_in(account: &str) -> ReportExecutionRequest {
    ReportExecutionRequest {
        account_id: account.into(),
        instrument_id: CALL.into(),
        side: Side::Buy as i32,
        venue_account_code: "SNAP-1".into(),
        venue_order_id: unique("venue-order"),
        ..venue_fill()
    }
}

/// `fill` reported through `bus`: its execution's ID.
pub(super) async fn call_filled(bus: &Bus, fill: ReportExecutionRequest) -> Result<String, String> {
    // Of the member itself: delivered on `any`, a fill whose order's group's
    // database is silent is answered as kept with no order it names.
    let asked = order_within(bus, REPORT_EXECUTION, &fill, None, SERVED_WITHIN * 2);
    let reply: FactReply = asker::of_the_member(asked).await?;
    Ok(reply.execution.unwrap().execution_id)
}

/// PR 257, an act that lands on a member of the silent database's group
/// (DL 2026-12-24 02:39; run 51527790962): an account in a partition of
/// group 0's, at home in database 0, and database 1 -- group 1's home --
/// silent. A placement, which names an order and no account, and a
/// proposal, each sent to **group 1's member**, are answered within the
/// bound: the record names another group's partition, so the act is handed
/// to its owner and no database asked (M2 4.5, "which wins: the record's
/// row"; 6.2: items in other databases are served). Before, the member
/// read its own database's row of the account first, the silent one's, and
/// the act was neither answered nor handed on. Each act is journalled once.
#[test]
fn an_act_through_the_silent_databases_group_is_handed_to_its_owner() {
    handed_on(Landed::Fresh);
}

/// The same for an account moved out of database 1 before it fell silent:
/// the record's row names the partition it moved to, and what database 1
/// kept of it is not asked.
#[test]
fn an_act_on_an_account_moved_out_of_the_silent_database_is_handed_to_its_owner() {
    handed_on(Landed::MovedOut);
}

/// And for an account the record places in the silent database itself, its
/// group's own: never answered as done, never handed to the other group,
/// and no row of it made in database 0 (M2 6.2: only items the record names
/// there are affected).
#[test]
fn an_act_on_an_account_in_the_silent_database_is_not_handed_on() {
    handed_on(Landed::InTheSilent);
}

/// Where the account of [`handed_on`] is when database 1 falls silent.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Landed {
    /// Placed in group 0's partition, database 0's, and never moved.
    Fresh,
    /// Placed in group 1's partition at home in database 1, then moved to
    /// group 0's in database 0.
    MovedOut,
    /// Placed in group 1's partition at home in database 1, and there.
    InTheSilent,
}

fn handed_on(landed: Landed) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let answered = runtime.block_on(handed_on_beside_a_silent_database(landed));
    runtime.shutdown_background();
    if let Err(late) = answered {
        panic!("{late}");
    }
}

async fn handed_on_beside_a_silent_database(landed: Landed) -> Result<(), String> {
    let (away, home1, home0) = (partition_of(1, 0), partition_of(1, 1), partition_of(0, 0));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    assert_eq!((h.one.1.of(&home1), h.zero.1.of(&home0)), (1, 0));
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    resolving_the_call(&h.one.0);
    resolving_the_call(&h.zero.0);
    // Its owner's member while database 1 answers, and where it starts.
    let (owner, first) = match landed {
        Landed::Fresh => (&h.zero, &home0),
        Landed::MovedOut | Landed::InTheSilent => (&h.one, &home1),
    };
    let account = accounts_in("ACC-SILENT-L", first, 1, &owner.0, owner.1.as_ref())
        .await
        .remove(0);
    write_within(&owner.0, &account, "before", SERVED_WITHIN).await?;
    let mut orders = Vec::new();
    for _ in 0..2 {
        orders.push(call_released(&owner.0, &account, SERVED_WITHIN).await?);
    }
    if landed == Landed::MovedOut {
        let request = MoveAccountRequest {
            account_id: account.clone(),
            target_partition: home0.clone(),
            reason: "out of database 1 before it falls silent".into(),
            idempotency_key: String::new(),
        };
        // Its close by its source's member, its open by its target's, and
        // what the source kept of it let go.
        for bus in [&h.one.0, &h.zero.0, &h.one.0] {
            let _ = send(
                bus,
                meridian_bor::moves::MOVE_ACCOUNT,
                &request,
                Some(PERSON),
            )
            .await;
        }
        let rows = blocking(|| {
            (
                h.zero.1.database(0).account_row(&account),
                h.zero.1.database(1).account_row(&account),
            )
        });
        if !matches!(&rows, (Ok(Some(at)), Ok(None)) if *at == home0) {
            return Err(format!("the account was not moved to {home0}: {rows:?}"));
        }
        // An act of its new owner's on it, as any moved account has.
        write_within(&h.zero.0, &account, "moved", SERVED_WITHIN).await?;
    }
    let journalled = |account: String| {
        blocking(|| h.zero.1.database(0).journal(&account))
            .map(|entries| entries.len())
            .map_err(|failed| failed.to_string())
    };
    let before = journalled(account.clone())?;
    silence.falls();
    let mut faults = Vec::new();
    let mut done = 0;
    for act in ["placement", "proposal"] {
        let began = Instant::now();
        let answered = match act {
            "placement" => call_placed(&h.one.0, &orders.remove(0), SERVED_WITHIN)
                .await
                .map(|_| ()),
            _ => call_proposed(&h.one.0, &account, SERVED_WITHIN)
                .await
                .map(|_| ()),
        };
        let took = began.elapsed();
        match (landed, &answered) {
            (Landed::InTheSilent, Ok(())) => faults.push(format!(
                "a {act} in the silent database was answered as done in {took:?}"
            )),
            (Landed::InTheSilent, Err(_)) => {}
            (_, Ok(())) if took < SERVED_WITHIN => done += 1,
            _ => faults.push(format!(
                "a {act} through the silent database's group took {took:?}: {answered:?}"
            )),
        }
    }
    // Each act answered as done is in its database's journal once; an
    // account of the silent database has nothing in database 0.
    let after = journalled(account.clone())?;
    let held = blocking(|| h.zero.1.database(0).account_row(&account));
    match landed {
        Landed::InTheSilent => {
            if after != 0 || !matches!(held, Ok(None)) {
                faults.push(format!(
                    "database 0 holds {after} entries and the row {held:?} of an account of \
                     database 1's"
                ));
            }
        }
        _ => {
            if after != before + done {
                faults.push(format!(
                    "{done} acts answered as done, and {} entries journalled",
                    after - before
                ));
            }
        }
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// The same ruling, for an account the record holds no row of: the seed
/// reads the journals, so one placed before it and never written has a row
/// in its database and none in the record. Group 1's member, its own
/// database silent, never takes such an account for one to place first:
/// asked whether it needs placing, it refuses, to be asked again, within
/// the bound another database's read has -- for an account with a row in
/// database 1 and for one with none. Group 0's member, its database
/// answering, places the second. Before, the member waited for its own
/// database as long as its pool does. Database 1 is gone here
/// ([`Silence::breaks`]), as a silent one is in the cluster once
/// `tcp_user_timeout` ends its sessions: on a host without that timeout a
/// bounded read of a silent session still waits.
#[test]
fn an_account_the_record_holds_no_row_of_is_not_placed_first_while_its_members_database_is_gone() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let refused = runtime.block_on(unrecorded_beside_a_gone_database());
    runtime.shutdown_background();
    if let Err(fault) = refused {
        panic!("{fault}");
    }
}

async fn unrecorded_beside_a_gone_database() -> Result<(), String> {
    let (away, home1) = (partition_of(1, 0), partition_of(1, 1));
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    let (hidden, new) = (unique("ACC-SILENT-HID"), unique("ACC-SILENT-NEW"));
    blocking(|| {
        postgres::Client::connect(&h.urls[1], postgres::NoTls)
            .unwrap()
            .execute(
                "INSERT INTO book_account (account_id, partition) VALUES ($1, $2)",
                &[&hidden, &home1],
            )
            .unwrap()
    });
    silence.breaks();
    let mut faults = Vec::new();
    for account in [&hidden, &new] {
        let began = Instant::now();
        let (spread, asked) = (Arc::clone(&h.one.1), account.clone());
        let needed = tokio::time::timeout(
            SERVED_WITHIN * 2,
            tokio::task::spawn_blocking(move || Store::placement_needed(spread.as_ref(), &asked)),
        )
        .await;
        let took = began.elapsed();
        match &needed {
            Ok(Ok(Err(meridian_bor::store::StoreError::Unavailable(words))))
                if words.contains("ask again") && took < SERVED_WITHIN => {}
            _ => faults.push(format!(
                "group 1's member, asked whether {account} needs placing, took {took:?}: \
                 {needed:?}"
            )),
        }
    }
    let needed = blocking(|| Store::placement_needed(h.zero.1.as_ref(), &new));
    if !matches!(needed, Ok(true)) {
        faults.push(format!(
            "group 0's member did not find {new} to place first: {needed:?}"
        ));
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// A fixture's body run on a runtime of its own, as each test here is.
fn run(body: impl std::future::Future<Output = Result<(), String>>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(8)
        .enable_all()
        .build()
        .unwrap();
    let ended = runtime.block_on(body);
    runtime.shutdown_background();
    if let Err(fault) = ended {
        panic!("{fault}");
    }
}

/// The control database gone and the book's one database answering: both
/// writer groups' items in it, as the chart's defaults place them
/// (`bor.databases: 1`, `conductor.database` a database of its own). An
/// account of group 0's, written through **group 1's member**, which found
/// it before, is handed to its owner and answered within the bound (M2
/// 6.1: "commits and reads go on under the tokens members hold"; DL
/// 2026-12-24, CTO batch B, and "PR 257's hand-on after its review":
/// where the book has one database the hand-on reads the member's own row
/// first, as it always did, and the record not at all). The row names a
/// partition written in this database: the view's owner is handed the
/// act. Before, the record was asked first and its silence refused the
/// act with that row unread. Each act is journalled once. Two groups
/// sharing one of several databases: `placing::hand_on`'s
/// `an_act_for_an_account_of_a_group_sharing_this_members_database_is_handed_on_while_the_record_is_silent`.
///
/// A member that never found the account is not held to this: its miss
/// reads the record, and is refused naming the control database (DL
/// 2026-12-20, rows part 5 item 4; `placing`'s
/// `a_miss_with_the_record_silent_is_refused_naming_the_control_database`).
/// The control database is gone here ([`Silence::breaks`]), not silent:
/// the fixture's sessions on the record have no bound of their own.
#[test]
fn an_act_for_another_groups_account_is_handed_on_by_the_members_own_row_while_the_record_is_gone()
{
    run(handed_on_beside_a_gone_record());
}

async fn handed_on_beside_a_gone_record() -> Result<(), String> {
    let home0 = partition_of(0, 0);
    let control = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let control = Arc::clone(&control);
        move || {
            databases_reached(1, None, &[], &|d, url| match d {
                1 => control.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    assert_eq!(
        (h.zero.1.of(&home0), h.one.1.of(&partition_of(1, 0))),
        (0, 0)
    );
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    resolving_the_call(&h.one.0);
    resolving_the_call(&h.zero.0);
    let account = accounts_in("ACC-SILENT-R", &home0, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_within(&h.zero.0, &account, "before", SERVED_WITHIN).await?;
    // Found by group 1's member while the record answers: its view of it.
    write_within(&h.one.0, &account, "found", SERVED_WITHIN).await?;
    let journalled = || {
        blocking(|| h.zero.1.database(0).journal(&account))
            .map(|entries| entries.len())
            .map_err(|failed| failed.to_string())
    };
    let (before, handed) = (journalled()?, h.broker.handed.load(Ordering::SeqCst));
    control.breaks();
    let mut faults = Vec::new();
    let mut done = 0;
    for act in ["write", "proposal"] {
        let began = Instant::now();
        let answered = match act {
            "write" => write_within(&h.one.0, &account, "record gone", SERVED_WITHIN).await,
            _ => call_proposed(&h.one.0, &account, SERVED_WITHIN)
                .await
                .map(|_| ()),
        };
        let took = began.elapsed();
        match answered {
            Ok(()) if took < SERVED_WITHIN => done += 1,
            _ => faults.push(format!(
                "a {act} of group 0's account through group 1's member, the record gone, took \
                 {took:?}: {answered:?}"
            )),
        }
    }
    let (after, handed_on) = (
        journalled()?,
        h.broker.handed.load(Ordering::SeqCst) - handed,
    );
    if after != before + done {
        faults.push(format!(
            "{done} acts answered as done, and {} entries journalled",
            after - before
        ));
    }
    if handed_on < done as u64 {
        faults.push(format!(
            "{done} acts answered, {handed_on} handed to group 0"
        ));
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// The other half of that ruling (M2 section 5 rule 8: "no answer is never
/// read as 'no row'"; DL 2026-12-24, CTO batch B): the record gone, and
/// the member's own row of the account settling nothing. Two databases,
/// group 0's account in database 0, written through group 1's member,
/// which found it before. Its own database, database 1, holds no row of
/// the account: the act is refused `UNAVAILABLE`, to be asked again, naming
/// the control database, within the bound -- never handed on by the view
/// alone, never taken for an account placed nowhere. Then database 1 is
/// gone too, its row unread: refused the same way. Nothing of either act
/// is journalled.
#[test]
fn an_act_neither_the_record_nor_the_members_own_row_settles_is_refused_naming_the_control_database(
) {
    run(unsettled_beside_a_gone_record());
}

async fn unsettled_beside_a_gone_record() -> Result<(), String> {
    let home0 = partition_of(0, 0);
    let control = Arc::new(Silence::before(&url()));
    let own = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let (control, own) = (Arc::clone(&control), Arc::clone(&own));
        move || {
            databases_reached(2, None, &[], &|d, url| match d {
                1 => own.through(url),
                2 => control.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    assert_eq!(
        (h.zero.1.of(&home0), h.one.1.of(&partition_of(1, 0))),
        (0, 1)
    );
    let account = accounts_in("ACC-SILENT-U", &home0, 1, &h.zero.0, h.zero.1.as_ref())
        .await
        .remove(0);
    write_within(&h.zero.0, &account, "before", SERVED_WITHIN).await?;
    write_within(&h.one.0, &account, "found", SERVED_WITHIN).await?;
    let journalled = || {
        blocking(|| h.zero.1.database(0).journal(&account))
            .map(|entries| entries.len())
            .map_err(|failed| failed.to_string())
    };
    let before = journalled()?;
    let mut faults = Vec::new();
    for (row, lost) in [("absent", &control), ("unread", &own)] {
        lost.breaks();
        let began = Instant::now();
        let answered = write_within(&h.one.0, &account, row, SERVED_WITHIN).await;
        let took = began.elapsed();
        match &answered {
            Err(refused)
                if took < SERVED_WITHIN
                    && refused.contains("the book is unavailable")
                    && refused.contains(meridian_changes::seat::CONTROL_SILENT)
                    && refused.contains("ask again") => {}
            _ => faults.push(format!(
                "the record gone and the member's own row {row}, the act took {took:?}: \
                 {answered:?}"
            )),
        }
    }
    let after = journalled()?;
    if after != before {
        faults.push(format!(
            "{} entries journalled of acts refused",
            after - before
        ));
    }
    if faults.is_empty() {
        Ok(())
    } else {
        Err(faults.join("; "))
    }
}

/// The review of PR 257's hand-on, finding 2 (M2 6.2; DL 2026-12-24, "PR
/// 257's hand-on after its review"): a key that is no account's never
/// moves, so an act on one that lands on another group's member is handed
/// to its partition's owner with no database asked. A pause, journalled in
/// the control partition, group 0's, in database 0, sent to **group 1's
/// member** while database 1 is silent, is answered within the bound.
/// Before, the member read its own database's row of `~control` first, the
/// silent one's, and the pause was neither answered nor handed on.
#[test]
fn a_pause_through_the_silent_databases_group_is_handed_to_the_control_partitions_owner() {
    run(paused_beside_a_silent_database());
}

async fn paused_beside_a_silent_database() -> Result<(), String> {
    use meridian_bor::order_service::*;
    let away = partition_of(1, 0);
    let silence = Arc::new(Silence::before(&url()));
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
    let _swept = Swept::after(&h);
    let pause = || SetTradingInstructionRequest {
        target: Some(TradingInstructionTarget {
            instance_id: unique("plugin"),
            ..Default::default()
        }),
        value: TradingInstructionValue::Pause as i32,
        reason: "pause the plugin".into(),
        setter_level: SetterLevel::PluginAdmin as i32,
        idempotency_key: String::new(),
    };
    // Written once by its owner while every database answers: a group's
    // first write of a partition the record names no database for reads
    // the other databases' heads of it, once (`headed_elsewhere`).
    let _: TradingInstructionReply = order_within(
        &h.zero.0,
        SET_TRADING_INSTRUCTION,
        &pause(),
        Some(PERSON),
        SERVED_WITHIN,
    )
    .await?;
    let handed = h.broker.handed.load(Ordering::SeqCst);
    silence.falls();
    let began = Instant::now();
    let answered: Result<TradingInstructionReply, String> = order_within(
        &h.one.0,
        SET_TRADING_INSTRUCTION,
        &pause(),
        Some(PERSON),
        SERVED_WITHIN,
    )
    .await;
    let took = began.elapsed();
    let handed = h.broker.handed.load(Ordering::SeqCst) - handed;
    match answered.map(|reply| reply.journal.map(|journal| journal.partition)) {
        Ok(Some(partition)) if partition == "control" && took < SERVED_WITHIN && handed == 1 => {
            Ok(())
        }
        other => Err(format!(
            "a pause through the silent database's group took {took:?}, handed on {handed} \
             times: {other:?}"
        )),
    }
}

/// The review's finding 4 (M2 section 5 rule 8; 6.2): an account the
/// record placed first in database 1, asked of a member that never found
/// it while database 1 is gone, is refused, to be asked again, within the
/// bound another database's read has -- its row there unread, never taken
/// for none. Before, the unread row was taken for no row after the pool's
/// wait, and the answer was "place it first".
#[test]
fn an_account_first_placed_in_a_gone_database_is_not_placed_first_again_while_its_row_is_unread() {
    run(placed_in_a_gone_database());
}

async fn placed_in_a_gone_database() -> Result<(), String> {
    let home1 = partition_of(1, 0);
    let silence = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let silence = Arc::clone(&silence);
        move || {
            databases_reached(2, None, &[], &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    assert_eq!(h.one.1.of(&home1), 1);
    let account = (0..)
        .map(|n| unique(&format!("ACC-SILENT-P-{n}")))
        .find(|a| meridian_bor::store::placement_of(a, 8) == home1)
        .unwrap();
    blocking(|| Store::place_first(h.one.1.as_ref(), &account, &account))
        .map_err(|failed| failed.to_string())?;
    silence.breaks();
    let began = Instant::now();
    let (spread, asked) = (Arc::clone(&h.zero.1), account.clone());
    let needed = tokio::time::timeout(
        SERVED_WITHIN * 2,
        tokio::task::spawn_blocking(move || Store::placement_needed(spread.as_ref(), &asked)),
    )
    .await;
    let took = began.elapsed();
    match &needed {
        Ok(Ok(Err(meridian_bor::store::StoreError::Unavailable(words))))
            if words.contains("ask again") && took < SERVED_WITHIN =>
        {
            Ok(())
        }
        _ => Err(format!(
            "group 0's member, asked whether {account} needs placing, took {took:?}: {needed:?}"
        )),
    }
}
