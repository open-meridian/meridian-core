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
//! blind: it reads back ([`landed`]) and holds nothing until it has. It
//! reads the session the call is sent on first ([`session`]), and the
//! read-back ends that session before it reads, so a raise sent and not yet
//! run cannot land after the read-back has answered (review-b1-pr1 F5).
//!
//! Every error says which statement it was: a statement timeout is not
//! known, and names the statement that ran past it.

/// Every refusal of the raise function begins with this.
pub const REFUSED: &str = "generation raise refused:";

/// The cause of a raise by a member that found the control database on a
/// new timeline (M2 6.4).
pub const CONTROL_TIMELINE: &str = "control-timeline";

/// The cause of the same raise where the floor lists no earlier one: the
/// first control-database identity a deployment's members ever look at (M2
/// 6.4; the coordinator and the CTO, 2026-12-13). The record says what
/// happened -- no timeline change, the identity was never answered -- and
/// it files no notice. Counted as an answer like [`CONTROL_TIMELINE`].
pub const CONTROL_FIRST_IDENTITY: &str = "control-first-identity";

/// How long a read-back waits for a lost call's session to end once told
/// to (a candidate figure; within a serving session's statement timeout).
pub const SESSION_ENDS_WITHIN: std::time::Duration = std::time::Duration::from_secs(2);

/// The session a call is sent on: its backend's process and when it began,
/// so a read-back ends that session and never another that took its pid.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Session {
    pub pid: i32,
    began: String,
}

/// The session `client` is on, read before a call is sent on it.
pub fn session(client: &mut postgres::Client) -> Result<Session, String> {
    client
        .query_one(
            "SELECT pid, backend_start::text FROM pg_stat_activity WHERE pid = pg_backend_pid()",
            &[],
        )
        .map(|row| Session {
            pid: row.get(0),
            began: row.get(1),
        })
        .map_err(|failed| format!("the read of the call's session: {}", said(&failed)))
}

/// Why a session on the record was not opened or not passed by its look,
/// or a read of the record gave nothing: for a right its login lacks
/// (SQLSTATE 42501, read from the server's error and never from its
/// words), or for anything else. What a seat take tells a login not made
/// by ([`crate::seat::NotTaken::NoRight`]) before it has sent anything.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unread {
    /// The login lacks a right: nothing another try settles.
    NoRight(String),
    /// Anything else: the record not reached, a session lost, a read that
    /// failed.
    Failed(String),
}

impl Unread {
    /// `words` for `failed`, typed by its SQLSTATE.
    pub fn of(failed: &postgres::Error, words: String) -> Self {
        if failed.code() == Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) {
            Self::NoRight(words)
        } else {
            Self::Failed(words)
        }
    }

    /// Whether its login lacks a right ([`Self::NoRight`]).
    pub fn no_right(&self) -> bool {
        matches!(self, Self::NoRight(_))
    }

    /// Its words.
    pub fn words(&self) -> &str {
        match self {
            Self::NoRight(words) | Self::Failed(words) => words,
        }
    }
}

impl std::fmt::Display for Unread {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.words())
    }
}

impl From<String> for Unread {
    fn from(words: String) -> Self {
        Self::Failed(words)
    }
}

impl From<Unread> for String {
    fn from(unread: Unread) -> Self {
        match unread {
            Unread::NoRight(words) | Unread::Failed(words) => words,
        }
    }
}

/// How a call of the raise function came back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Raise {
    /// The record's generation is g' now.
    Won(u32),
    /// The function refused it, and wrote nothing: its words.
    Refused(String),
    /// Not made: the login lacks the right to call it (SQLSTATE 42501).
    /// Nothing written, and nothing the record said of its generation.
    NoRight(String),
    /// Not known whether it landed: read back before anything else.
    NotKnown(String),
}

/// Call the raise function for `cause` (and a restore's ID) from the
/// generation the caller read, `expected`, with g' as its floor. Read the
/// client's [`session`] before, for the read-back of a call not known.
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
            Err(failed) => Raise::NotKnown(format!("{CALLED}: {}", said(&failed))),
        },
        Err(failed) => match failed.as_db_error() {
            Some(db)
                if db.code() == &postgres::error::SqlState::RAISE_EXCEPTION
                    && db.message().starts_with(REFUSED) =>
            {
                Raise::Refused(db.message().to_string())
            }
            // Refused before the function ran, so nothing was written and
            // the outcome is known (review-b1-pr2-4a F6): said as the right
            // the login lacks, and told by its type.
            Some(db) if db.code() == &postgres::error::SqlState::INSUFFICIENT_PRIVILEGE => {
                Raise::NoRight(format!(
                    "{REFUSED} {} ownership_raise_generation: {}",
                    crate::serving::NO_EXECUTE,
                    db.message()
                ))
            }
            _ => Raise::NotKnown(format!("{CALLED}: {}", said(&failed))),
        },
    }
}

/// The call's statement, as its errors name it.
const CALLED: &str = "the raise (SELECT ownership_raise_generation)";

/// The record's generation now, read through its function: a caller's
/// login holds no right on the record's tables (review-b1-pr1 F1, N1). The
/// record without its row answers NULL, an error that says so.
pub fn generation(client: &mut postgres::Client) -> Result<u32, Unread> {
    const READ: &str = "the read of the record's generation (SELECT ownership_generation_read())";
    let held: Option<i32> = client
        .query_one("SELECT ownership_generation_read()", &[])
        .and_then(|row| row.try_get(0))
        .map_err(|failed| Unread::of(&failed, format!("{READ}: {}", said(&failed))))?;
    let held = held.ok_or_else(|| format!("{READ}: the record holds no generation row"))?;
    // The column's CHECK holds it at 1 or more.
    Ok(u32::try_from(held).unwrap_or_default())
}

/// Whether the record names the identity of the control database `client`
/// is on as the one its newest 6.4 raise answered, compared by the server
/// (`ownership_identity_answered()`; DL 2026-12-21, conditions 1 and 2):
/// false where it names none or another, and on a server in recovery. A
/// login that may not call it is told by its type ([`Unread::NoRight`]).
pub fn identity_answered(client: &mut postgres::Client) -> Result<bool, Unread> {
    const READ: &str =
        "the read of the record's answered identity (SELECT ownership_identity_answered())";
    let answered: Option<bool> = client
        .query_one("SELECT ownership_identity_answered()", &[])
        .and_then(|row| row.try_get(0))
        .map_err(|failed| Unread::of(&failed, format!("{READ}: {}", said(&failed))))?;
    answered.ok_or_else(|| format!("{READ}: the record holds no generation row").into())
}

/// Whether a raise to `generation` landed: the row holds it or more, and a
/// change row says the generation became it.
///
/// Where the call's answer was lost, `lost` is the session it was sent on
/// ([`session`]), and is ended first, waiting at most
/// [`SESSION_ENDS_WITHIN`] for it to go: a raise sent and not yet run then
/// never runs, and one that ran has committed or rolled back (review-b1-pr1
/// F5). The read-back function reads the row `FOR SHARE` then, which waits
/// for a raise still in flight on another session to settle, within the
/// session's statement timeout, and the change row in a statement of its own
/// after, so it sees what that raise committed (M2 2.3: hold nothing until
/// it has). A function, because FOR SHARE needs UPDATE on the table and a
/// caller's login holds no right on it (review-b1-pr1 N1). Any error, a
/// timeout too, leaves the raise not known and names the statement.
pub fn landed(
    client: &mut postgres::Client,
    generation: u32,
    lost: Option<&Session>,
) -> Result<bool, String> {
    if let Some(lost) = lost {
        end(client, lost)?;
    }
    let floor = i64::from(generation);
    client
        .query_one("SELECT ownership_raise_landed($1)", &[&floor])
        .map(|row| row.get(0))
        .map_err(|failed| {
            format!(
                "the read-back (SELECT ownership_raise_landed: the row FOR SHARE, then the change row): {}",
                said(&failed)
            )
        })
}

/// End the lost call's session and wait, bounded, until it has gone: one
/// already gone is ended.
pub(crate) fn end(client: &mut postgres::Client, lost: &Session) -> Result<(), String> {
    let within = i64::try_from(SESSION_ENDS_WITHIN.as_millis()).unwrap_or(i64::MAX);
    let ended = client
        .query(
            "SELECT pg_terminate_backend(pid, $3) FROM pg_stat_activity
              WHERE pid = $1 AND backend_start::text = $2",
            &[&lost.pid, &lost.began, &within],
        )
        .map_err(|failed| {
            format!(
                "the end of the lost call's session {} (SELECT pg_terminate_backend): {}",
                lost.pid,
                said(&failed)
            )
        })?;
    match ended.first().map(|row| row.get::<_, bool>(0)) {
        None | Some(true) => Ok(()),
        Some(false) => Err(format!(
            "the lost call's session {} did not end within {:?}",
            lost.pid, SESSION_ENDS_WITHIN
        )),
    }
}

/// A database error with its causes: the client's own word is "db error".
/// One refused for the right the session's login lacks (SQLSTATE 42501)
/// says so first, in words that do not depend on the server's
/// ([`crate::serving::NO_EXECUTE`]).
pub(crate) fn said(failed: &postgres::Error) -> String {
    let mut said = failed.to_string();
    if failed.code() == Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE) {
        said = format!(
            "{} the ownership record's functions: {said}",
            crate::serving::NO_EXECUTE
        );
    }
    let mut source = std::error::Error::source(failed);
    while let Some(cause) = source {
        said = format!("{said}: {cause}");
        source = cause.source();
    }
    // A statement that ran past its session's statement timeout carries
    // the mark every cancelled query's words carry (SQLSTATE 57014): a
    // take reads it as the control database not answering (T12).
    if failed.code() == Some(&postgres::error::SqlState::QUERY_CANCELED) {
        said = format!("{said} {}", crate::serving::CANCELLED);
    }
    said
}
