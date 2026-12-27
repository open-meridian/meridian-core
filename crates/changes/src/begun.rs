//! A store's schema begun by a release that keeps the ownership record (M2):
//! what tells a migrate stopped part-way on a new database, which the next
//! finishes, from the schema a release before the record left, which it
//! refuses (`meridian_member::before_the_record`). A version says neither.
//!
//! One row of the store's own history, at [`BEGUN`], below every migration's:
//! committed with the first migration applied to an empty history, so no
//! schema is half made without it.

use postgres::GenericClient;

/// The version of the row that says it: no migration's.
pub const BEGUN: i64 = 0;

/// Whether `version`, about to be applied to a history at `applied`, begins
/// the schema.
pub fn begins(applied: Option<i64>, version: i64) -> bool {
    applied.is_none() && version == BEGUN + 1
}

/// Say it in `history`, in the transaction of the migration that begins it.
pub fn say(tx: &mut impl GenericClient, history: &str, at_ns: i64) -> Result<(), postgres::Error> {
    tx.execute(
        &format!(
            "INSERT INTO {history} (version, name, applied_at_ns)
             VALUES ($1, 'begun_since_the_ownership_record', $2)"
        ),
        &[&BEGUN, &at_ns],
    )
    .map(|_| ())
}
