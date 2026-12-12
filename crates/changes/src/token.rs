//! The ownership token (spec M2 3.1; decision 43): two fields compared in
//! order, the restore `generation` (32 bits), then the `epoch` (64 bits).
//! Never packed into one integer, never wrapping. 0 means absent in either
//! field and is never minted; a mint past the ceiling is refused by name.
//! Values stay in signed range, so storage is Postgres `integer` and
//! `bigint` and the wire's `uint32` and `uint64` carry them unchanged.
//!
//! The record (the conductor's `ownership_*` tables) is the only source of
//! a token; this type is how one is held and compared.

/// The highest generation ever minted: Postgres `integer`'s greatest.
pub const GENERATION_MOST: u32 = i32::MAX as u32;

/// The highest epoch ever minted: Postgres `bigint`'s greatest.
pub const EPOCH_MOST: u64 = i64::MAX as u64;

/// A token. Ordered by generation, then epoch (the derive's field order):
/// a later generation beats any epoch of an earlier one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Token {
    pub generation: u32,
    pub epoch: u64,
}

/// Why a token, or a part of one, was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TokenError {
    /// A stored value below 0: never written by the record.
    Negative { field: &'static str, value: i64 },
    /// A mint would pass the ceiling; it never wraps.
    PastCeiling { field: &'static str, most: u64 },
    /// A mint of 0, which means absent.
    Absent { field: &'static str },
}

impl std::fmt::Display for TokenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenError::Negative { field, value } => {
                write!(f, "a token's {field} is never negative (read {value})")
            }
            TokenError::PastCeiling { field, most } => write!(
                f,
                "a token's {field} cannot be raised past its ceiling {most}; it never wraps"
            ),
            TokenError::Absent { field } => {
                write!(f, "a token's {field} of 0 means absent and is never minted")
            }
        }
    }
}

impl std::error::Error for TokenError {}

impl Token {
    /// A token as stored (`integer`, `bigint`), either part 0 where absent: a
    /// head stamped by a restore holds `(g', 0)` (the restore orchestrator
    /// 5.5).
    pub fn from_stored(generation: i32, epoch: i64) -> Result<Token, TokenError> {
        let generation = u32::try_from(generation).map_err(|_| TokenError::Negative {
            field: "generation",
            value: i64::from(generation),
        })?;
        let epoch = u64::try_from(epoch).map_err(|_| TokenError::Negative {
            field: "epoch",
            value: epoch,
        })?;
        Ok(Token { generation, epoch })
    }

    /// As stored. Every mint keeps both parts in signed range; a part
    /// outside it is refused by name, never stored saturated (M2 3.1).
    pub fn stored(self) -> Result<(i32, i64), TokenError> {
        let generation = i32::try_from(self.generation).map_err(|_| TokenError::PastCeiling {
            field: "generation",
            most: u64::from(GENERATION_MOST),
        })?;
        let epoch = i64::try_from(self.epoch).map_err(|_| TokenError::PastCeiling {
            field: "epoch",
            most: EPOCH_MOST,
        })?;
        Ok((generation, epoch))
    }

    pub fn generation_absent(self) -> bool {
        self.generation == 0
    }

    pub fn epoch_absent(self) -> bool {
        self.epoch == 0
    }
}

/// The generation after `held`, or a refusal at the ceiling.
pub fn next_generation(held: u32) -> Result<u32, TokenError> {
    mint(
        u64::from(held) + 1,
        u64::from(GENERATION_MOST),
        "generation",
    )
    .map(|g| g as u32)
}

/// A minted part checked: never 0, never past `most`.
pub fn mint(value: u64, most: u64, field: &'static str) -> Result<u64, TokenError> {
    if value == 0 {
        Err(TokenError::Absent { field })
    } else if value > most {
        Err(TokenError::PastCeiling { field, most })
    } else {
        Ok(value)
    }
}

/// An epoch the record's sequence answered, checked as minted.
pub fn minted_epoch(value: i64) -> Result<u64, TokenError> {
    let value = u64::try_from(value).map_err(|_| TokenError::Negative {
        field: "epoch",
        value,
    })?;
    mint(value, EPOCH_MOST, "epoch")
}

/// The spec's form, as a refusal names it (M2 3.4): `(g 3, epoch 41)`.
impl std::fmt::Display for Token {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "(g {}, epoch {})", self.generation, self.epoch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(generation: u32, epoch: u64) -> Token {
        Token { generation, epoch }
    }

    #[test]
    fn a_later_generation_beats_any_epoch_of_an_earlier_one() {
        assert!(token(2, 1) > token(1, EPOCH_MOST));
        assert!(token(1, 41) < token(1, 44));
        assert_eq!(token(3, 41), token(3, 41));
        assert!(
            token(1, 0) > token(0, 9),
            "a stamped head beats an unstamped one"
        );
    }

    #[test]
    fn a_generation_past_the_ceiling_is_refused_never_wrapped() {
        assert_eq!(next_generation(1), Ok(2));
        assert_eq!(next_generation(GENERATION_MOST - 1), Ok(GENERATION_MOST));
        assert_eq!(
            next_generation(GENERATION_MOST),
            Err(TokenError::PastCeiling {
                field: "generation",
                most: u64::from(GENERATION_MOST)
            })
        );
        assert_eq!(
            next_generation(u32::MAX),
            Err(TokenError::PastCeiling {
                field: "generation",
                most: u64::from(GENERATION_MOST)
            }),
            "even from outside signed range, never 0"
        );
    }

    #[test]
    fn zero_is_absent_and_never_minted() {
        assert_eq!(minted_epoch(0), Err(TokenError::Absent { field: "epoch" }));
        assert_eq!(
            minted_epoch(-1),
            Err(TokenError::Negative {
                field: "epoch",
                value: -1
            })
        );
        assert_eq!(minted_epoch(41), Ok(41));
        assert_eq!(minted_epoch(i64::MAX), Ok(EPOCH_MOST));
        let stamped = Token::from_stored(4, 0).unwrap();
        assert!(stamped.epoch_absent() && !stamped.generation_absent());
    }

    #[test]
    fn a_stored_token_reads_back_as_it_was_stored() {
        let held = Token::from_stored(i32::MAX, i64::MAX).unwrap();
        assert_eq!(held, token(GENERATION_MOST, EPOCH_MOST));
        assert_eq!(held.stored(), Ok((i32::MAX, i64::MAX)));
        // Out of range is refused by name (M2 3.1), never stored saturated
        // (review-b1-pr1 F10).
        assert_eq!(
            token(GENERATION_MOST + 1, 1).stored(),
            Err(TokenError::PastCeiling {
                field: "generation",
                most: u64::from(GENERATION_MOST)
            })
        );
        assert_eq!(
            token(1, EPOCH_MOST + 1).stored(),
            Err(TokenError::PastCeiling {
                field: "epoch",
                most: EPOCH_MOST
            })
        );
        assert_eq!(
            Token::from_stored(-3, 1),
            Err(TokenError::Negative {
                field: "generation",
                value: -3
            })
        );
    }

    #[test]
    fn a_token_is_named_as_a_refusal_names_it() {
        assert_eq!(token(3, 41).to_string(), "(g 3, epoch 41)");
        assert_eq!(
            TokenError::PastCeiling {
                field: "generation",
                most: 2147483647
            }
            .to_string(),
            "a token's generation cannot be raised past its ceiling 2147483647; it never wraps"
        );
    }
}
