//! What the gate says in the member's log of a lock table too small, and how
//! one is raised.

use super::A_MONTH_READ;

/// How a server's setting is raised, for whoever is told that it is too low.
pub(crate) const RAISED_BY: &str = "database.brought.maxLocksPerTransaction where the chart \
     brings the database, or the ha profile, which gives it 512";
/// The least the chart gives its own database (`databaseMaxLocks`).
const THE_CHARTS_LEAST: u64 = 256;
/// The months of 60 years of history in a range that was split, with its
/// parent's: a budget short of one read of it is said at the start.
const DEEP_MONTHS: u64 = 60 * 12 * 2;

/// How a server whose budget is `budget` is said as it is first read: not at
/// all where one read of a deep history fits; else a warning, but only stated
/// where its setting is one the chart gives, which asks nothing of anyone.
pub(super) fn said_at(setting: u64, budget: u64) -> Option<tracing::Level> {
    if budget >= DEEP_MONTHS * A_MONTH_READ {
        return None;
    }
    if setting >= THE_CHARTS_LEAST {
        return Some(tracing::Level::INFO);
    }
    Some(tracing::Level::WARN)
}

/// The server's figures as they are first read, where they are said.
pub(super) fn first_read(setting: u64, connections: u64, budget: u64) {
    match said_at(setting, budget) {
        Some(tracing::Level::INFO) => tracing::info!(
            max_locks_per_transaction = setting,
            max_connections = connections,
            budget,
            a_deep_read = DEEP_MONTHS * A_MONTH_READ,
            "the database's lock table holds {budget} locks for wide reads and writes \
             beside its other sessions; one read of 60 years of history in a range that \
             was split takes more. A higher max_locks_per_transaction holds more \
             ({RAISED_BY})"
        ),
        Some(_) => tracing::warn!(
            max_locks_per_transaction = setting,
            max_connections = connections,
            budget,
            a_deep_read = DEEP_MONTHS * A_MONTH_READ,
            "the database's lock table has no room for one read of 60 years of history \
             in a range that was split, beside its other sessions: such a read may be \
             refused as overloaded, and other sessions' statements with it. Raise \
             max_locks_per_transaction to 512 \
             ({RAISED_BY})"
        ),
        None => {}
    }
}

/// `locks`, more than `budget`, go alone.
pub(super) fn too_wide(locks: u64, budget: u64) {
    tracing::warn!(
        locks,
        budget,
        "a statement may take more locks than the database's lock table has room for \
         beside its other sessions: it is sent alone, and it or another session's may \
         be refused as overloaded. Raise max_locks_per_transaction \
         ({RAISED_BY})"
    );
}

/// A write that may take `locks`, more than `budget`, was refused.
pub(super) fn refused(locks: u64, budget: u64) {
    tracing::warn!(
        locks,
        budget,
        "a write needs more locks than the database's lock table has room for beside \
         its other sessions, and is refused as overloaded each time it is sent until \
         there is room for it. Raise max_locks_per_transaction \
         ({RAISED_BY})"
    );
}
