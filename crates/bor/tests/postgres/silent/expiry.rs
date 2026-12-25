//! The book's own expiry with one of its databases silent (M2 6.2): it
//! holds up its own accounts' orders, and no other's.

use super::*;
use meridian_bor::order_service::expire_due;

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
