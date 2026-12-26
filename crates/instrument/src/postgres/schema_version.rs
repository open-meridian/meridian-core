//! The version of the instrument store's schema, one row (migration 0019;
//! M2 2.5): how a start and a `migrate` tell a schema a newer release
//! migrated. Its files keep no history as the other stores' do.

use postgres::GenericClient;

use super::{unavailable, SCHEMA};
use crate::store::{Result, StoreError};

/// The schema's version: how many files make it, the newest one's number.
pub const VERSION: i32 = SCHEMA.len() as i32;

/// Whether the schema is there, at this binary's version.
pub(super) fn verify(client: &mut impl GenericClient) -> Result<()> {
    match refuse_ahead(client)? {
        Some(VERSION) => Ok(()),
        _ => Err(StoreError::Unavailable(
            "the instrument store's database has no schema, or only what an older release \
             made. Run `meridian-instrument migrate` before starting."
                .into(),
        )),
    }
}

/// The version of the schema in this session's database; none where no
/// `migrate` that sets one has finished it. The table is looked for as the
/// role sees it, so one not granted yet is not there yet.
fn version_of(client: &mut impl GenericClient) -> Result<Option<i32>> {
    let kept = client
        .query_opt(
            "SELECT 1 FROM information_schema.tables
              WHERE table_schema = current_schema() AND table_name = 'instrument_schema_version'",
            &[],
        )
        .map_err(unavailable)?;
    if kept.is_none() {
        return Ok(None);
    }
    let row = client
        .query_opt("SELECT version FROM instrument_schema_version", &[])
        .map_err(unavailable)?;
    Ok(row.map(|row| row.get(0)))
}

/// A schema a newer release migrated is refused, which is a rollback: this
/// binary does not know what that release changed, and its `migrate` would
/// put its own capture function over the newer one's (M2 2.5). Else its
/// version, where it has one.
pub(super) fn refuse_ahead(client: &mut impl GenericClient) -> Result<Option<i32>> {
    match version_of(client)? {
        Some(at) if at > VERSION => Err(StoreError::SchemaAhead(format!(
            "the instrument store's database is at schema version {at}, which is newer than this \
             binary understands ({VERSION}). Run the release that migrated it, or restore \
             a database at {VERSION}."
        ))),
        at => Ok(at),
    }
}

/// The table that keeps it, made before any other in a database with no
/// schema: a `migrate` stopped part-way leaves it with no row, by which the
/// next tells what it finishes from the schema a release that kept none left
/// (`meridian_member::before_the_record`).
pub(super) fn begin(client: &mut impl GenericClient) -> Result<()> {
    let begun = client
        .query_opt(
            "SELECT 1 FROM information_schema.tables
              WHERE table_schema = current_schema() AND table_name = 'instrument'",
            &[],
        )
        .map_err(unavailable)?;
    match begun {
        Some(_) => Ok(()),
        None => client
            .batch_execute(include_str!("../../migrations/0019_schema_version.sql"))
            .map_err(unavailable),
    }
}

/// The schema's version set to this binary's, once its files are applied.
pub(super) fn set(client: &mut impl GenericClient) -> Result<()> {
    client
        .execute(
            "INSERT INTO instrument_schema_version (version) VALUES ($1)
             ON CONFLICT (one_row) DO UPDATE SET version = excluded.version
             WHERE instrument_schema_version.version < excluded.version",
            &[&VERSION],
        )
        .map(|_| ())
        .map_err(unavailable)
}
