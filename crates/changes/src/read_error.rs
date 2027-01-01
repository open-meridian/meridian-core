//! Why a read of a change log was not answered, and what its asker is told.

use crate::{moves, serving, BEHIND};

/// Why a read of changes was not answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadError {
    /// The store keeps no such partition.
    UnknownPartition(String),
    /// The asker is below the partition's lowest kept: it reloads the
    /// partition's state at its head and follows from there.
    Behind {
        after_sequence: u64,
        lowest_kept: u64,
    },
    /// The store could not be read.
    Unavailable(String),
    /// The store refused the read for now: its words, and its refusal as the
    /// bus carries it, its retry-after in it ([`ReadError::refused`]).
    NotNow { words: String, refusal: String },
}

impl ReadError {
    /// A read its store refused in `words`, its refusal `on_the_bus` kept
    /// where that says when to ask again.
    pub fn refused(words: String, on_the_bus: String) -> Self {
        match meridian_bus::refusal_retry_after(&on_the_bus) {
            Some(_) => ReadError::NotNow {
                words,
                refusal: on_the_bus,
            },
            None => ReadError::Unavailable(words),
        }
    }

    /// A read its store's pool had no session for, in the pool's words: not
    /// answered ([`serving::unanswered`]).
    pub fn no_session(failed: impl std::fmt::Display) -> Self {
        ReadError::Unavailable(serving::unanswered(&failed.to_string()))
    }

    /// What the asker is told: a read not answered ([`serving::is_unanswered`])
    /// UNAVAILABLE with a retry-after, so a follower reading back takes it for
    /// no word on what it holds (CTO 1228f, F5); one cancelled the router
    /// refuses for load, by its SQLSTATE. Any other, a digest that does not
    /// match among them, in its words alone.
    pub fn on_the_bus(&self) -> String {
        match self {
            ReadError::NotNow { refusal, .. } => refusal.clone(),
            ReadError::Unavailable(words) if serving::is_unanswered(words) => {
                meridian_bus::refusal_status_retrying(
                    meridian_bus::RefusalStatus::Unavailable,
                    moves::HELD_RETRY_SECONDS,
                    self,
                )
            }
            told => told.to_string(),
        }
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadError::UnknownPartition(partition) => {
                write!(f, "no partition {partition} is kept here")
            }
            ReadError::Behind {
                after_sequence,
                lowest_kept,
            } => write!(
                f,
                "{BEHIND}: after_sequence {after_sequence}, lowest kept {lowest_kept}; \
                 reload the partition at its head and follow from there"
            ),
            ReadError::Unavailable(detail) | ReadError::NotNow { words: detail, .. } => {
                write!(f, "the store could not be read: {detail}")
            }
        }
    }
}

impl std::error::Error for ReadError {}
