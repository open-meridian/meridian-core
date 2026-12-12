//! A call of the one raise function, `ownership_raise_generation` (the
//! restore orchestrator 5.1; M2 2.3, 6.4), and the read-back that settles a
//! call whose outcome is not known.
//!
//! The caller has written g' to the generation floor outside the databases
//! first (5.2, 5.3). The call is one statement, its own transaction (a
//! client, never a transaction of the caller's), and one compare-and-set
//! against the generation the caller read (M2 6.4): where the row has moved
//! since, another raise got there first and this one is refused. It comes
//! back one of three ways (M2 2.3): won, refused (the function's refusal,
//! SQLSTATE P0001 with [`REFUSED`] before its words), or not known (anything
//! else: the connection lost or the session ended during the COMMIT, which
//! can leave the raise committed). A caller never retries a not-known call
//! blind: it reads back ([`landed`]) and holds nothing until it has.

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

/// Call the raise function for `cause` (and a restore's ID) from the
/// generation the caller read, `expected`, with g' as its floor.
pub fn call(
    client: &mut postgres::Client,
    cause: &str,
    restore_id: Option<&str>,
    expected: u32,
    generation: u32,
) -> Raise {
    let expected = i64::from(expected);
    let floor = i64::from(generation);
    match client.query_one(
        "SELECT ownership_raise_generation($1, $2, $3, $4)",
        &[&cause, &restore_id, &expected, &floor],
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
pub fn generation(client: &mut postgres::Client) -> Result<u32, postgres::Error> {
    let held: i32 = client
        .query_one("SELECT generation FROM ownership_generation", &[])?
        .get(0);
    // The column's CHECK holds it at 1 or more.
    Ok(u32::try_from(held).unwrap_or_default())
}

/// Whether a raise to `generation` landed: the row holds it or more, and a
/// change row says the generation became it.
///
/// The row is read `FOR SHARE` first, which waits for a raise still in
/// flight (its COMMIT not yet answered) to settle, within the session's
/// statement timeout; a timeout is an error, so the raise stays not known.
/// The change row is read in a statement of its own after, so it sees what
/// that raise committed (M2 2.3: hold nothing until it has; review-b1-pr1
/// F5).
pub fn landed(client: &mut postgres::Client, generation: u32) -> Result<bool, postgres::Error> {
    let floor = i64::from(generation);
    let held: i32 = client
        .query_one("SELECT generation FROM ownership_generation FOR SHARE", &[])?
        .get(0);
    if i64::from(held) < floor {
        return Ok(false);
    }
    client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM ownership_change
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
