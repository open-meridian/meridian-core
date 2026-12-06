//! A statement's rules the generated operations do not carry (W2.2).
//!
//! A statement names the external account it was read for, which this
//! sidecar translates through the link as it does a row's, refusing it when
//! nobody has linked it (stamped.tsv); and its figures are a set per margin
//! segment, each with the collateral held under it.
//!
//! Two things about the figures are refused here, naming the field, before
//! the statement leaves: two sets naming one segment; and a collateral
//! balance neither posted nor received. The SDK refuses the same before it
//! sends; this is for a plugin that built its params by hand, and the street
//! store refuses each again. The three a plugin before v7 sent flat are
//! reserved from contract 31 (C7), so nothing sends them beside `figures`.

use std::collections::BTreeSet;

use meridian_domain::v1::{CollateralDirection, RecordHoldingsStatementRequest};
use prost::Message;
use tonic::Status;

use crate::service::Sidecar;

/// The statement's message, whose rules these are.
pub(crate) const STATEMENT: &str = "meridian.v1.RecordHoldingsStatementRequest";

impl Sidecar {
    /// The refusal of a statement's figures that cannot stand, naming the
    /// field; nothing for any other message.
    #[allow(clippy::result_large_err)]
    pub(crate) fn statement_stands(
        &self,
        payload_type: &str,
        payload: &[u8],
    ) -> Result<(), Status> {
        if payload_type != STATEMENT {
            return Ok(());
        }
        let statement = RecordHoldingsStatementRequest::decode(payload)
            .map_err(|failed| Status::internal(format!("the statement did not read: {failed}")))?;
        match figures_refused(&statement) {
            None => Ok(()),
            Some(refusal) => {
                self.note_refusal(&refusal);
                Err(Status::invalid_argument(refusal))
            }
        }
    }
}

/// Why a statement's figures cannot stand, or nothing (W2.2).
pub(crate) fn figures_refused(statement: &RecordHoldingsStatementRequest) -> Option<String> {
    let mut named = BTreeSet::new();
    for (i, figures) in statement.figures.iter().enumerate() {
        if !named.insert(figures.segment.as_str()) {
            return Some(format!(
                "figures[{i}].segment \"{}\" is named twice; a statement has one set per segment",
                figures.segment
            ));
        }
        for (j, collateral) in figures.collateral.iter().enumerate() {
            if collateral.direction == CollateralDirection::Unspecified as i32 {
                return Some(format!(
                    "figures[{i}].collateral[{j}].direction is unspecified; collateral is \
                     posted or received"
                ));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use meridian_domain::v1::{ReportedCollateral, StatementFigures};

    use super::*;

    fn segment(name: &str) -> StatementFigures {
        StatementFigures {
            segment: name.into(),
            ..Default::default()
        }
    }

    #[test]
    fn a_statement_with_its_figures_in_sets_stands() {
        let statement = RecordHoldingsStatementRequest {
            figures: vec![segment(""), segment("commodities")],
            ..Default::default()
        };
        assert_eq!(figures_refused(&statement), None);
    }

    #[test]
    fn a_segment_named_twice_and_collateral_with_no_direction_are_refused() {
        let twice = RecordHoldingsStatementRequest {
            figures: vec![segment("securities"), segment("securities")],
            ..Default::default()
        };
        assert_eq!(
            figures_refused(&twice).unwrap(),
            "figures[1].segment \"securities\" is named twice; a statement has one set per segment"
        );
        let undirected = RecordHoldingsStatementRequest {
            figures: vec![StatementFigures {
                collateral: vec![ReportedCollateral::default()],
                ..segment("")
            }],
            ..Default::default()
        };
        assert_eq!(
            figures_refused(&undirected).unwrap(),
            "figures[0].collateral[0].direction is unspecified; collateral is posted or received"
        );
    }
}
