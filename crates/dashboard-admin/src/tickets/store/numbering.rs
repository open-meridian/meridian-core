//! The release before's notices numbered where this release reads a
//! person's inbox by number (migration 21), and the read of a page after a
//! number that does it.

use super::INBOX_COLUMNS;
use crate::database::said;

/// The person's notices of other kinds the release before filed, which
/// took no number (migration 21), numbered after the person's last, in
/// their IDs' order: in the reading transaction, holding the person's head
/// as a filing does, so a notice is never read before one numbered below
/// it is kept.
fn numbers_the_unnumbered(
    client: &mut impl postgres::GenericClient,
    subject: &str,
) -> Result<(), String> {
    let unnumbered = client
        .query_opt(
            "SELECT 1 FROM dashboard_notice WHERE subject = $1 AND inbox_seq IS NULL LIMIT 1",
            &[&subject],
        )
        .map_err(said)?;
    if unnumbered.is_none() {
        return Ok(());
    }
    client
        .execute(
            "INSERT INTO dashboard_inbox_head (subject, seq) VALUES ($1, 0)
             ON CONFLICT (subject) DO NOTHING",
            &[&subject],
        )
        .map_err(said)?;
    let head: i64 = client
        .query_one(
            "SELECT seq FROM dashboard_inbox_head WHERE subject = $1 FOR UPDATE",
            &[&subject],
        )
        .map_err(said)?
        .get(0);
    let numbered = client
        .execute(
            "WITH numbered AS (
                 SELECT notice_id, $2 + row_number() OVER (ORDER BY notice_id) AS seq
                   FROM dashboard_notice WHERE subject = $1 AND inbox_seq IS NULL
             )
             UPDATE dashboard_notice n SET inbox_seq = numbered.seq
               FROM numbered WHERE n.notice_id = numbered.notice_id",
            &[&subject, &head],
        )
        .map_err(said)?;
    client
        .execute(
            "UPDATE dashboard_inbox_head SET seq = $2 WHERE subject = $1",
            &[&subject, &(head + numbered as i64)],
        )
        .map_err(said)?;
    Ok(())
}

/// A person's notices after `after`, at most `limit`, in their numbers'
/// order -- and first, where a reader's place has them, the notices of
/// other kinds a move by the release before passed, from `kinds_from` --
/// the release before's unnumbered notices numbered first where `number`
/// ([`numbered_unless_held`], which a filing can refuse): every read of the
/// inbox by number, so none reads past a notice another returns (the
/// re-review of C1 part 3's fixes, N4).
pub(super) fn page_after(
    client: &mut impl postgres::GenericClient,
    subject: &str,
    after: i64,
    kinds_from: Option<i64>,
    limit: usize,
    number: bool,
) -> Result<Vec<postgres::Row>, String> {
    if number {
        numbered_unless_held(client, subject)?;
    }
    client
        .query(
            &format!(
                "SELECT {INBOX_COLUMNS} FROM dashboard_notice
                  WHERE subject = $1
                    AND (inbox_seq > $2
                         OR (ticket_id IS NULL AND inbox_seq >= $4 AND inbox_seq <= $2))
                  ORDER BY inbox_seq LIMIT $3"
            ),
            &[&subject, &after, &(limit as i64), &kinds_from],
        )
        .map_err(said)
}

/// How long a read waits for the person's head to number the release
/// before's notices: a filing holds it for its own transaction alone.
const NUMBERING_WAITS: &str = "1s";

/// Said where a filing held the person's head past [`NUMBERING_WAITS`]:
/// the read's transaction has ended, and it is made again without
/// numbering ([`page_after`]).
pub(super) const HELD: &str =
    "a filing held the person's inbox while the read numbered it; read again without numbering";

/// The release before's notices numbered ([`numbers_the_unnumbered`]),
/// the person's head waited for at most [`NUMBERING_WAITS`]: where a filing
/// holds it longer, [`HELD`], and the read is made again without numbering
/// them; they are numbered -- after every number taken meanwhile -- at a
/// later read, so none is passed over (the re-review of C1 part 3's fixes,
/// N6). Both statements that wait on the head wait that long at most: the
/// insert that makes it, which waits on a filing that has moved it -- its
/// trigger updates the row -- and the lock that holds it (the third review
/// of C1 part 3, F2).
fn numbered_unless_held(
    client: &mut impl postgres::GenericClient,
    subject: &str,
) -> Result<(), String> {
    let unnumbered = client
        .query_opt(
            "SELECT 1 FROM dashboard_notice WHERE subject = $1 AND inbox_seq IS NULL LIMIT 1",
            &[&subject],
        )
        .map_err(said)?;
    if unnumbered.is_none() {
        return Ok(());
    }
    let was: String = client
        .query_one("SELECT current_setting('lock_timeout')", &[])
        .map_err(said)?
        .get(0);
    waits(client, NUMBERING_WAITS)?;
    for statement in [
        "INSERT INTO dashboard_inbox_head (subject, seq) VALUES ($1, 0)
         ON CONFLICT (subject) DO NOTHING",
        "SELECT seq FROM dashboard_inbox_head WHERE subject = $1 FOR UPDATE",
    ] {
        match client.execute(statement, &[&subject]) {
            Ok(_) => {}
            Err(failed)
                if failed.code() == Some(&postgres::error::SqlState::LOCK_NOT_AVAILABLE) =>
            {
                return Err(HELD.into());
            }
            Err(failed) => return Err(said(failed)),
        }
    }
    waits(client, &was)?;
    numbers_the_unnumbered(client, subject)
}

/// How long the transaction's statements wait for a lock, from here on.
fn waits(client: &mut impl postgres::GenericClient, timeout: &str) -> Result<(), String> {
    client
        .execute("SELECT set_config('lock_timeout', $1, true)", &[&timeout])
        .map_err(said)?;
    Ok(())
}
