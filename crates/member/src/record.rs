//! A member's seat in the ownership record (M2 2.1 "Pools", 2.3, 4.1 step
//! 1, 4.6): where the record is, and which seat is this member's. Each call
//! is a session of its own, made afresh and bounded as the generation
//! floor's are ([`crate::floor`]): connected within a store's bounds, each
//! statement within a serving session's. A take is rare: once a takeover,
//! and once a new database timeline.

use std::sync::Arc;

use meridian_changes::seat::Seat;
use meridian_changes::token::Token;

/// How a member opens a session on the record.
pub type Open = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// A member's seat, and the record it takes it through.
#[derive(Clone)]
pub struct Seats {
    seat: Seat,
    open: Arc<Open>,
}

impl std::fmt::Debug for Seats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Seats").field("seat", &self.seat).finish()
    }
}

impl Seats {
    /// `seat`, through the record at `url`, connected by a store's own
    /// database configuration ([`meridian_changes::database_config`]: its
    /// connect timeout, its TLS) as the component's own login.
    pub fn at(url: &str, seat: Seat) -> Result<Self, String> {
        let config = meridian_changes::database_config(url)
            .map_err(|failed| format!("the record's database URL: {failed}"))?;
        let tls = meridian_changes::tls::database_tls()
            .map_err(|failed| format!("the record's database TLS: {failed}"))?;
        Ok(Self::through(seat, move || {
            crate::floor::opened(&config, tls.clone())
        }))
    }

    /// `seat`, through sessions `open` makes: what tests stand in.
    pub fn through<F>(seat: Seat, open: F) -> Self
    where
        F: Fn() -> Result<postgres::Client, String> + Send + Sync + 'static,
    {
        Self {
            seat,
            open: Arc::new(open),
        }
    }

    /// The seat.
    pub fn seat(&self) -> &Seat {
        &self.seat
    }

    /// Take the seat for `holder`, saying `why` (4.1 step 1). Blocking.
    pub fn take(&self, holder: &str, why: &str) -> Result<Token, String> {
        meridian_changes::seat::take(&*self.open, &self.seat, holder, why)
    }

    /// Take it again for `holder`, its holder now (4.6). Blocking.
    pub fn take_again(&self, holder: &str, why: &str) -> Result<Token, String> {
        meridian_changes::seat::take_again(&*self.open, &self.seat, holder, why)
    }
}
