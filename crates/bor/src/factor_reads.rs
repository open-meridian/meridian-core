//! The book's read of the lake for a pool's or a tranche's factors
//! (W11.11): the rows, or why there are none.

use meridian_bus::{routing, Bus, BusError};
use meridian_domain::v1::{Factor, ListFactorsReply, ListFactorsRequest, SubjectRef};
use prost::Message;

use crate::service::{LIST_FACTORS, VERSION_WAIT};

/// Why the lake's factors of one instrument were not read, in the bus's own
/// words.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub(crate) enum NotRead {
    /// Nobody serves the lake's factors: so for every instrument.
    #[error("{0}")]
    NobodyServes(String),
    /// No answer in time, which one instrument's own read may be the cause of.
    #[error("{0}")]
    TimedOut(String),
    /// A refusal, or a reply not understood, of this one read.
    #[error("{0}")]
    Refused(String),
}

impl From<BusError> for NotRead {
    fn from(failed: BusError) -> Self {
        let words = failed.to_string();
        match failed {
            BusError::NoHandler(_) => Self::NobodyServes(words),
            BusError::HandlerFailed { topic, detail } if routing::is_held_out(&topic, &detail) => {
                Self::NobodyServes(words)
            }
            BusError::Timeout { .. } => Self::TimedOut(words),
            _ => Self::Refused(words),
        }
    }
}

/// Every `Factor` row the lake holds for a pool or a tranche, each version
/// as answered. The book reads as the deployment's own component, every
/// dataset, the default source.
pub(crate) fn factor_rows(bus: &Bus, instrument: &str) -> Result<Vec<Factor>, NotRead> {
    let refused = |why: &dyn std::fmt::Display| NotRead::Refused(why.to_string());
    let handle = tokio::runtime::Handle::try_current().map_err(|none| refused(&none))?;
    let mut rows = Vec::new();
    let mut cursor = String::new();
    loop {
        let request = ListFactorsRequest {
            subjects: vec![SubjectRef {
                entity_id: instrument.to_string(),
                ..Default::default()
            }],
            page_size: 500,
            cursor,
            ..Default::default()
        };
        let (payload_type, payload) = handle.block_on(bus.call(
            LIST_FACTORS,
            "meridian.v1.ListFactorsRequest",
            request.encode_to_vec(),
            None,
            Some(VERSION_WAIT),
        ))?;
        if payload_type != "meridian.v1.ListFactorsReply" {
            return Err(refused(&format!("the lake answered a {payload_type}")));
        }
        let reply = ListFactorsReply::decode(&payload[..]).map_err(|failed| refused(&failed))?;
        rows.extend(reply.factors);
        if reply.next_cursor.is_empty() {
            return Ok(rows);
        }
        cursor = reply.next_cursor;
    }
}

/// What one pass over the book has read of the lake: each instrument asked
/// for once, and whether the pass goes on asking.
#[derive(Default)]
pub(crate) struct Pass {
    rows: std::collections::BTreeMap<String, Option<Vec<Factor>>>,
    /// The asks that timed out since one was answered.
    timed_out: u32,
    ended: bool,
}

impl Pass {
    /// Whether the lake is asked no more in this pass: nobody serves it, or
    /// two asks in a row timed out. One alone may be one instrument's read,
    /// always slow, and keeps no other from being looked at. Two instruments
    /// next to each other whose reads are both always slow end every pass
    /// there, and those after them are not looked at: each pass's warnings
    /// name the two.
    pub(crate) fn ended(&self) -> bool {
        self.ended
    }

    /// `instrument`'s rows, asked for where this pass has not yet; none
    /// where they were not read, said once.
    pub(crate) fn rows(&mut self, bus: &Bus, instrument: &str) -> Option<Vec<Factor>> {
        if let Some(asked) = self.rows.get(instrument) {
            return asked.clone();
        }
        let read = factor_rows(bus, instrument);
        self.timed_out = match read {
            Err(NotRead::TimedOut(_)) => self.timed_out + 1,
            _ => 0,
        };
        self.ended = matches!(read, Err(NotRead::NobodyServes(_))) || self.timed_out == 2;
        let rows = match read {
            Ok(rows) => Some(rows),
            Err(why) => {
                let then = if self.ended {
                    "; this pass ends, and the next starts again"
                } else {
                    ""
                };
                tracing::warn!(instrument, %why, "the lake did not answer for the factors awaited{then}");
                None
            }
        };
        self.rows.insert(instrument.to_string(), rows.clone());
        rows
    }
}
