//! The book's own expiry over several databases (M2 6.2): a silent one
//! holds up its own accounts' orders, and no other's; an order whose account
//! moves between two within a look is expired once.

use super::super::placing::moved_by_request;
use super::*;
use meridian_bor::order_service::expire_due;
use meridian_changes::moves::points;
use std::sync::OnceLock;

/// Two orders of group 0's accounts, one in each database, both past their
/// day, and database 1 silent: one pass expires the order in database 0
/// within the bound. The look names database 1 as not read, and its order
/// is due there still.
#[test]
fn an_order_past_its_day_expires_while_another_database_is_silent() {
    run(expired_beside_a_silent_database());
}

async fn expired_beside_a_silent_database() -> Result<(), String> {
    let (here, there) = (partition_of(0, 0), partition_of(0, 1));
    let silence = Arc::new(Silence::before(&url()));
    let h = std::mem::ManuallyDrop::new(blocking({
        let silence = Arc::clone(&silence);
        let placed = [(there.clone(), 1)];
        move || {
            databases_reached(2, None, &placed, &|d, url| match d {
                1 => silence.through(url),
                _ => url.to_string(),
            })
        }
    }));
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let (bus, book) = &h.zero;
    resolving_the_call(bus);
    let mut orders = Vec::new();
    for partition in [&here, &there] {
        let account = accounts_in("ACC-EXPIRY", partition, 1, bus, book.as_ref())
            .await
            .remove(0);
        write_within(bus, &account, "before", SERVED_WITHIN).await?;
        let order = call_released(bus, &account, SERVED_WITHIN).await?;
        orders.push((account, order.order_id));
    }
    // Two days on.
    let later =
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 2 * 86_400 * 1_000_000_000;
    let clock = Arc::new(meridian_clock::ManualClock::at(later));
    let backend = Arc::new(meridian_bus::MemoryBackend::new());
    let ahead = Arc::new(Bus::single("bor-1", backend, clock));
    let there_still = h.urls[1].clone();
    silence.falls();

    let store: Arc<dyn Store> = book.clone();
    let began = Instant::now();
    let pass = tokio::time::timeout(
        SERVED_WITHIN * 2,
        tokio::task::spawn_blocking(move || expire_due(&ahead, &store)),
    )
    .await;
    let took = began.elapsed();
    if !matches!(&pass, Ok(Ok(Ok(1)))) || took >= SERVED_WITHIN {
        return Err(format!("one pass took {took:?} and answered {pass:?}"));
    }
    let due = blocking(|| book.expiring(later)).map_err(|failed| failed.to_string())?;
    if due.orders.contains(&orders[0]) || !due.left.iter().any(|left| left.contains("database 1")) {
        return Err(format!("after the pass: {due:?}"));
    }
    let due = blocking(|| {
        PostgresStore::connect(&there_still, 1)
            .unwrap()
            .expiring(later)
            .unwrap()
    });
    if due.orders != vec![orders[1].clone()] {
        return Err(format!("due in database 1: {due:?}"));
    }
    Ok(())
}

/// Moved to the database that had answered from the one that had not read
/// yet: neither gave its order, and the next pass expires it.
#[test]
fn an_order_whose_account_moves_past_the_look_expires_at_the_next_pass() {
    run(expired_once_moved_within_a_look((1, 0), [0, 1]));
}

/// Moved the other way: both gave its order, and the look's own pass
/// expires it, once.
#[test]
fn an_order_whose_account_moves_ahead_of_the_look_expires_once() {
    run(expired_once_moved_within_a_look((0, 1), [1, 0]));
}

/// An order past its day, its account moved from database `from` to `to`,
/// whole, within one look for orders due: once database 0 has answered it
/// and before database 1 reads. How many orders that pass and the next each
/// expire are `passes`, and the order was expired in one entry.
///
/// A move that outlasts the look's bound leaves database 1 unread, and the
/// passes expire the same.
async fn expired_once_moved_within_a_look(
    (from, to): (u32, u32),
    passes: [usize; 2],
) -> Result<(), String> {
    let of_database = [partition_of(0, 0), partition_of(0, 1)];
    let placed = [(of_database[1].clone(), 1)];
    let h = Arc::new(blocking(|| {
        databases_reached(2, None, &placed, &|_, url| url.to_string())
    }));
    let _swept = Swept::after(&h);
    meridian_domain::money::learn("USD", "INS-CASH-USD");
    let (bus, book) = &h.zero;
    resolving_the_call(bus);
    let (source, target) = (&of_database[from as usize], &of_database[to as usize]);
    let account = accounts_in("ACC-EXPIRY-MOVED", source, 1, bus, book.as_ref())
        .await
        .remove(0);
    write_within(bus, &account, "before", SERVED_WITHIN).await?;
    let order = call_released(bus, &account, SERVED_WITHIN).await?;

    // Database 1's read waits for database 0's answer, then for the move.
    let (answered, moved) = (Arc::new(AtomicBool::new(false)), Arc::new(OnceLock::new()));
    let first = answered.clone();
    let then: points::Point = Arc::new(move |_| {
        first.store(true, Ordering::SeqCst);
        Ok(())
    });
    points::arm("book.expiring.answered", "0", then);
    let runtime = tokio::runtime::Handle::current();
    let (inner, ended) = (Arc::downgrade(&h), moved.clone());
    let (named, toward) = (account.clone(), target.clone());
    let then: points::Point = Arc::new(move |_| {
        let until = Instant::now() + SERVED_WITHIN;
        while !answered.load(Ordering::SeqCst) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
        let h = inner.upgrade().expect("the book");
        ended.get_or_init(|| {
            if !answered.load(Ordering::SeqCst) {
                return Err("database 0 did not answer".to_string());
            }
            runtime.block_on(moved_by_request(&h, 0, &named, &toward))
        });
        Ok(())
    });
    points::arm("book.expiring.asked", "1", then);

    // Two days on.
    let later =
        meridian_clock::Clock::now_ns(&meridian_clock::SystemClock) + 2 * 86_400 * 1_000_000_000;
    let clock = Arc::new(meridian_clock::ManualClock::at(later));
    let ahead = Bus::single("bor-1", Arc::new(meridian_bus::MemoryBackend::new()), clock);
    let store: Arc<dyn Store> = book.clone();
    let mut expired = Vec::new();
    for _ in passes {
        expired.push(blocking(|| expire_due(&ahead, &store))?);
        // The move ends before the next pass, however long the look waited.
        let until = Instant::now() + Duration::from_secs(20);
        while moved.get().is_none() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    points::disarm("book.expiring.asked", "1");
    points::disarm("book.expiring.answered", "0");
    if moved.get() != Some(&Ok(())) {
        return Err(format!("the move within the look: {:?}", moved.get()));
    }
    let entries = blocking(|| {
        book.order_history(&meridian_bor::store::HistoryRead {
            scope: meridian_bor::store::Scope::Everything,
            account_id: account.clone(),
            order_id: order.order_id.clone(),
            limit: 100,
            cursor: String::new(),
        })
    });
    let entries = entries.map_err(|failed| failed.to_string())?.records;
    let mut kinds: Vec<&str> = entries.iter().map(|entry| entry.kind.as_str()).collect();
    // Their order is not what this holds: each partition counts its own.
    kinds.sort_unstable();
    if expired != passes || kinds != ["order-expiring", "order-proposed", "order-released"] {
        return Err(format!(
            "the passes expired {expired:?}, its entries {kinds:?}"
        ));
    }
    let due = blocking(|| book.expiring(later)).map_err(|failed| failed.to_string())?;
    if !due.orders.is_empty() || !due.left.is_empty() {
        return Err(format!("after both passes: {due:?}"));
    }
    drop(ahead);
    Ok(())
}
