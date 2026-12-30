//! A store's pool of connections, and what it says of one it could not make.

use crate::serving;

/// How many connections a store's pool opens ahead of an ask and keeps
/// beside those held: none (2026-12-28; two from PO 67, 2026-11-17, until
/// then). Each one is a database backend held for nothing while the store
/// is quiet, and the desktop footprint (ruling 1058) counts them; and the
/// pool, keeping two idle, opened two more at every checkout that left
/// fewer, whatever it was already opening, so a start or a failover filled
/// it to its size. A pool begins one for an ask that finds none idle, up to
/// its size, and one more each time that ask is made again unserved, every
/// 100 ms ([`crate::answering::Sessions`], [`crate::answering::from_pool`]): one ask of a
/// database slow to open, or down, may leave several, eight within a second.
/// Each it opens reads the database's timeline first
/// ([`crate::timeline::Watching`]); what it opened it keeps until it idles out.
// INTERIM(v32): deploy/contract/connections.json and deploy/chart/files/database-logins.json, generated from the registry, declare min_idle 2 where this is 0, and nothing reads that figure; until the registry's rows change with its next bundle
pub const IDLE_CONNECTIONS: u32 = 0;

/// A store's pool of at most `size` connections, opening
/// [`IDLE_CONNECTIONS`] ahead of an ask: one for each ask made while none
/// is idle, up to its size, kept until it has idled out. Before PO 67 a
/// pool kept its whole size open from its start. Built by [`built`], which
/// proves a session; a pool that keeps none idle is otherwise built whether
/// its database answers or not.
pub fn pool<M: r2d2::ManageConnection>(size: u32) -> r2d2::Builder<M> {
    let size = size.max(1);
    r2d2::Pool::builder()
        .max_size(size)
        .min_idle(Some(IDLE_CONNECTIONS))
}

/// `pool` built over `manager`, one session proved: the one a build of a
/// pool that kept some idle waited for is asked for here, within the pool's
/// own time for one, its customizer run on it, and given back for the first
/// ask. None made in that time, no pool: refused as the build refused, by
/// the last attempt's own words, the pool's error handler told of each.
pub fn built<M: r2d2::ManageConnection>(
    pool: r2d2::Builder<M>,
    manager: M,
) -> Result<r2d2::Pool<M>, r2d2::Error> {
    let pool = pool.build_unchecked(manager);
    // Its check as it is taken blocks on a runtime (`postgres::Client`): on
    // a thread of its own, since whoever connects may be driving one.
    let proved = std::thread::scope(|own| own.spawn(|| pool.get().map(drop)).join());
    proved.unwrap_or_else(|panicked| std::panic::resume_unwind(panicked))?;
    Ok(pool)
}

/// Why a pool's last attempt to connect failed, by the database's own
/// words and SQLSTATE ([`serving::described`]), until one is made: the pool
/// itself keeps an error's first line, which for every refusal is "db
/// error", and gives it to one waiter only. The pool's error handler, its
/// log line kept, and its event handler.
#[derive(Clone, Debug, Default)]
pub struct NotConnected(std::sync::Arc<std::sync::Mutex<Option<String>>>);

impl r2d2::HandleError<postgres::Error> for NotConnected {
    fn handle_error(&self, failed: postgres::Error) {
        let why = serving::described(&failed);
        tracing::error!(target: "r2d2", "{why}");
        *self.0.lock().expect("not poisoned") = Some(why);
    }
}

impl r2d2::HandleEvent for NotConnected {
    fn handle_acquire(&self, _made: r2d2::event::AcquireEvent) {
        *self.0.lock().expect("not poisoned") = None;
    }
}

impl NotConnected {
    /// The words, where no connection was made since; none where the last
    /// attempt made one.
    pub fn why(&self) -> Option<String> {
        self.0.lock().expect("not poisoned").clone()
    }
}
