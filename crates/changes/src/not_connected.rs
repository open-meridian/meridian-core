//! A store's pool of connections, and what it says of one it could not make.

use crate::{serving, IDLE_CONNECTIONS};

/// A store's pool of at most `size` connections, keeping
/// [`IDLE_CONNECTIONS`] open while idle (fewer where it is smaller). Before
/// PO 67 a pool kept its whole size open from its start.
pub fn pool<M: r2d2::ManageConnection>(size: u32) -> r2d2::Builder<M> {
    let size = size.max(1);
    r2d2::Pool::builder()
        .max_size(size)
        .min_idle(Some(IDLE_CONNECTIONS.min(size)))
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
