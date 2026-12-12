//! A call of the one raise function, `ownership_raise_generation` (the
//! restore orchestrator 5.1; M2 2.3, 6.4), and the read-back that settles a
//! call whose outcome is not known.
//!
//! The caller has written g' to the generation floor outside the databases
//! first (5.2, 5.3). The call is one statement, its own transaction, and
//! comes back one of three ways (M2 2.3): won, refused (the function's
//! refusal, SQLSTATE P0001 with [`REFUSED`] before its words), or not known
//! (anything else: the connection lost or the session ended during the
//! COMMIT, which can leave the raise committed). A caller never retries a
//! not-known call blind: it reads back ([`landed`]) and holds nothing until
//! it has.

use postgres::GenericClient;

/// Every refusal of the raise function begins with this.
pub const REFUSED: &str = "generation raise refused:";

/// The cause of a raise by a member that found the control database on a
/// new timeline (M2 6.4).
pub const CONTROL_TIMELINE: &str = "control-timeline";

/// How a call of the raise function came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Raise {
    /// The record's generation is g' now.
    Won(u32),
    /// The function refused it, and wrote nothing: its words.
    Refused(String),
    /// Not known whether it landed: read back before anything else.
    NotKnown(String),
}

/// Call the raise function for `cause` (and a restore's ID) with g' as its
/// floor.
pub fn call(
    client: &mut impl GenericClient,
    cause: &str,
    restore_id: Option<&str>,
    generation: u32,
) -> Raise {
    let floor = i64::from(generation);
    match client.query_one(
        "SELECT ownership_raise_generation($1, $2, $3)",
        &[&cause, &restore_id, &floor],
    ) {
        Ok(row) => match row.try_get::<_, i32>(0) {
            Ok(written) => match u32::try_from(written) {
                Ok(written) => Raise::Won(written),
                Err(_) => Raise::NotKnown(format!("the raise answered generation {written}")),
            },
            Err(failed) => Raise::NotKnown(said(&failed)),
        },
        Err(failed) => match failed.as_db_error() {
            Some(db)
                if db.code() == &postgres::error::SqlState::RAISE_EXCEPTION
                    && db.message().starts_with(REFUSED) =>
            {
                Raise::Refused(db.message().to_string())
            }
            _ => Raise::NotKnown(said(&failed)),
        },
    }
}

/// The record's generation now.
pub fn generation(client: &mut impl GenericClient) -> Result<u32, postgres::Error> {
    let held: i32 = client
        .query_one("SELECT generation FROM ownership_generation", &[])?
        .get(0);
    // The column's CHECK holds it at 1 or more.
    Ok(u32::try_from(held).unwrap_or_default())
}

/// Whether a raise to `generation` landed: the row holds it or more, and a
/// change row says the generation became it.
pub fn landed(client: &mut impl GenericClient, generation: u32) -> Result<bool, postgres::Error> {
    let floor = i64::from(generation);
    client
        .query_one(
            "SELECT (SELECT generation FROM ownership_generation) >= $1::bigint
                AND EXISTS (SELECT 1 FROM ownership_change
                             WHERE what = 'generation' AND became = $1::bigint::text)",
            &[&floor],
        )
        .map(|row| row.get(0))
}

/// A database error with its causes: the client's own word is "db error".
fn said(failed: &postgres::Error) -> String {
    let mut said = failed.to_string();
    let mut source = std::error::Error::source(failed);
    while let Some(cause) = source {
        said = format!("{said}: {cause}");
        source = cause.source();
    }
    said
}
