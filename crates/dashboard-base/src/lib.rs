//! The dashboard's base: its clock, the HTML its pages are drawn in, the
//! plugin UI kit and the brand it serves, the access records, what custody
//! connectors and plugins last said, and the terminal's checks. Every part of
//! the dashboard reads it; it reads none of them, and holds no table.

pub mod brand;
pub mod clock;
pub mod custody;
pub mod health;
pub mod html;
pub mod kit;
pub mod records;
pub mod terminal;

pub use clock::Clock;
pub use records::{refresh, refresh_forever, RecordsCache, Stale};
