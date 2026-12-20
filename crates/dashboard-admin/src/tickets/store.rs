//! Where tickets, their notes, notices and inbox places are kept: the
//! dashboard's own tables (migration 0005), or this process's memory, for
//! tests and for a dashboard given no database.
//!
//! Notes are insert-only, and every change is one transaction with the note
//! of kind change recording it, on the ticket's row locked, so a person's
//! two acts, or an act and a note, cannot interleave. A repeat folds into
//! the open ticket from the same instance under the same key, held by a
//! unique index rather than by asking first.

use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use super::{Author, Change, Note, Notice, Provenance, Reference, State, Subject, Ticket};
use crate::database::{said, Database};

/// One notice in a person's inbox, of whichever kind: every kind is
/// numbered in the person's one sequence and read after a place (the
/// dashboard event stream spec, ruling 3; migration 21).
#[derive(Debug, Clone, PartialEq)]
pub enum InboxNotice {
    /// A ticket's.
    Ticket(Notice),
    /// A service account's, to its owner: disabled or removed, or one of
    /// its prepared changes lapsed with it.
    ServiceAccount(crate::service_accounts::store::Notice),
    /// A prepared change's, to everyone it is shown to.
    Prepared(crate::prepared::store::PreparedNotice),
    /// A latency or backlog episode's, a component's or a plugin's health,
    /// or a dataset's gap: what the latency notices' store keeps.
    Episode(crate::latency::notices::Notice),
}

impl InboxNotice {
    pub fn notice_id(&self) -> &str {
        match self {
            InboxNotice::Ticket(notice) => &notice.notice_id,
            InboxNotice::ServiceAccount(notice) => &notice.notice_id,
            InboxNotice::Prepared(notice) => &notice.notice_id,
            InboxNotice::Episode(notice) => &notice.notice_id,
        }
    }
}

/// What filing a new ticket came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Inserted {
    Made,
    /// An open ticket from the same instance already holds the key: the
    /// filing is a repeat, to be folded into it.
    KeyHeld(String),
}

/// A store for tickets. Blocking: [`super::Tickets`] calls it off the async
/// runtime.
pub trait TicketStore: Send + Sync {
    /// Keep a new ticket, with the notes it was filed with (the rules'
    /// advice) and the notices that tell people of it.
    fn insert(&self, ticket: &Ticket, notices: &[Notice]) -> Result<Inserted, String>;

    /// A repeat: the seen count and last seen, and the seen text with its
    /// quarantine where it changed. The count after.
    fn fold(
        &self,
        ticket_id: &str,
        seen: Option<(&str, bool, &[String])>,
        now_ns: i64,
    ) -> Result<i64, String>;

    /// The tickets one instance filed under one key, newest first, without
    /// their notes.
    fn by_key(&self, instance: &str, key: &str) -> Result<Vec<Ticket>, String>;

    /// One ticket, with its notes.
    fn ticket(&self, ticket_id: &str) -> Result<Option<Ticket>, String>;

    /// Every ticket, without notes, newest first: who may see each is
    /// computed per read, from the access fold.
    fn tickets(&self) -> Result<Vec<Ticket>, String>;

    /// The tickets older than `before` (every ticket where it is empty),
    /// newest first, at most `limit`, without notes: the table a chunk at a
    /// time (stage M; the store memory audit of 2026-11-09, item 9).
    fn tickets_before(&self, before: &str, limit: usize) -> Result<Vec<Ticket>, String>;

    /// The tickets named, without notes: what a person's unread notices are
    /// of (stage M; the store memory audit of 2026-11-09, item 9), so the
    /// count every open page asks for reads those, never the whole table.
    fn tickets_named(&self, ticket_ids: &[String]) -> Result<Vec<Ticket>, String>;

    /// How many tickets a person filed, at a page or through a client, since
    /// `since_ns`: their rate (requirement 60).
    fn filed_since(&self, subject: &str, since_ns: i64) -> Result<usize, String>;

    /// Append a note, numbered after the last, and its notices. Its number.
    fn add_note(&self, ticket_id: &str, note: &Note, notices: &[Notice]) -> Result<i32, String>;

    /// A person's act: the ticket's state, owner and due date as `change`
    /// says, a released text, and the note of kind change recording it, in
    /// one transaction -- refused when the ticket has gained a note since
    /// `against_notes`, so an act is never taken on a ticket its taker has
    /// not seen. False when it had.
    fn change(
        &self,
        ticket_id: &str,
        against_notes: i32,
        change: &Change,
        note: &Note,
        notices: &[Notice],
    ) -> Result<bool, String>;

    /// A person's notices of every kind after `after` -- a number of the
    /// person's inbox, 0 for all -- in the order they were kept, at most
    /// `limit`, each with its number. A person's notices are numbered as
    /// they are kept, inside the keeping transaction, so a number is never
    /// kept after a higher one (W6.24; review-E F2): never by their IDs,
    /// which are minted earlier. Held in memory, a ticket's notices alone
    /// are numbered: the other kinds are kept by their own stores there.
    fn notices(
        &self,
        subject: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, InboxNotice)>, String>;

    /// A person's latest notices, newest first, at most `limit`.
    fn latest_notices(&self, subject: &str, limit: usize) -> Result<Vec<Notice>, String>;

    /// Where a reader -- a delegation, or empty for the person's pages -- has
    /// read a person's inbox to: the last number it read, 0 before its first.
    fn cursor(&self, subject: &str, reader: &str) -> Result<i64, String>;

    /// The reader's place moved on to `to`, the number of `notice_id`;
    /// never back, and the notice ID kept beside it never a lower one.
    fn advance(&self, subject: &str, reader: &str, to: i64, notice_id: &str) -> Result<(), String>;

    /// What is new for one reader, of every kind, at most `limit`, oldest
    /// first, each with its number, and the reader's place as it was read
    /// from: the place is not moved ([`TicketStore::pass`] moves it).
    fn read_page(&self, subject: &str, reader: &str, limit: usize) -> Result<InboxPage, String>;

    /// The reader's place moved past `read` -- the numbers and IDs of the
    /// first notices of a page read from `from`, oldest first; the whole
    /// page where `whole` -- only if it is still where the page was read
    /// from. False, and nothing moved, where another read moved it since,
    /// so one reader's reads at once -- an agent's two calls through one
    /// delegation, on two copies of the dashboard -- return each notice to
    /// one of them (the review of v31a-core-1, finding 4).
    fn pass(
        &self,
        subject: &str,
        reader: &str,
        from: InboxPlace,
        read: &[(i64, String)],
        whole: bool,
    ) -> Result<bool, String>;

    /// Mark a person's notices of these tickets read. How many were unread.
    fn mark_read(&self, subject: &str, ticket_ids: &[String]) -> Result<usize, String>;

    fn unread(&self, subject: &str) -> Result<Vec<Notice>, String>;

    /// What one instance filed, ticket after `after`, at most `limit`.
    fn filed_by(&self, instance: &str, after: &str, limit: usize) -> Result<Vec<Ticket>, String>;

    /// Remove notices older than `before_ns`. How many.
    fn sweep(&self, before_ns: i64) -> Result<usize, String>;
}

/// What is new in `subject`'s inbox for one reader -- a delegation, or
/// empty for the person's pages -- of every kind, at most `limit`, oldest
/// first, and the reader's place advanced past it (W6.24; the event stream
/// spec's ruling 3).
pub fn read_new(
    store: &dyn TicketStore,
    subject: &str,
    reader: &str,
    limit: usize,
) -> Result<Vec<InboxNotice>, String> {
    for _ in 0..READS_AT_ONCE {
        let page = store.read_page(subject, reader, limit)?;
        let read = page.numbered();
        if store.pass(subject, reader, page.place, &read, true)? {
            return Ok(page.notices.into_iter().map(|(_, n)| n).collect());
        }
    }
    Err(MOVED_MEANWHILE.into())
}

/// How many times a read is made again when another read by the same
/// reader moved its place first.
pub const READS_AT_ONCE: usize = 8;

/// Why a read gave up: another read by the same reader moved its place
/// each time.
pub const MOVED_MEANWHILE: &str =
    "this reader's place in the inbox was moved by its other reads at once; read again";

/// Where a reader had read a person's inbox to, as a page was read from it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InboxPlace {
    /// The last number it read.
    pub after: i64,
    /// Where a move by the release before 21 began passing notices of
    /// other kinds, read before those after the place (migration 21).
    pub kinds_from: Option<i64>,
}

/// A page of a person's inbox read for one reader, and where from.
#[derive(Debug, Clone, Default)]
pub struct InboxPage {
    pub place: InboxPlace,
    /// Each with its number, oldest first.
    pub notices: Vec<(i64, InboxNotice)>,
}

impl InboxPage {
    /// Each notice's number and ID, oldest first: what passing it takes.
    pub fn numbered(&self) -> Vec<(i64, String)> {
        self.notices
            .iter()
            .map(|(number, notice)| (*number, notice.notice_id().to_string()))
            .collect()
    }
}

// ── In memory ────────────────────────────────────────────────────────────────

#[derive(Default)]
struct Kept {
    tickets: BTreeMap<String, Ticket>,
    /// Each with its number in its person's inbox, in the order kept.
    notices: Vec<(i64, Notice)>,
    /// Each person's last number taken.
    heads: HashMap<String, i64>,
    cursors: HashMap<(String, String), i64>,
}

impl Kept {
    /// Notices kept, each taking its person's next number.
    fn keep(&mut self, notices: &[Notice]) {
        for notice in notices {
            let head = self.heads.entry(notice.subject.clone()).or_default();
            *head += 1;
            self.notices.push((*head, notice.clone()));
        }
    }
}

/// For tests, and for a dashboard given no database, where a restart
/// forgets every ticket.
#[derive(Default)]
pub struct InMemory {
    kept: Mutex<Kept>,
}

impl InMemory {
    fn lock(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.kept.lock().expect("ticket store lock poisoned")
    }
}

fn without_notes(ticket: &Ticket) -> Ticket {
    Ticket {
        notes: Vec::new(),
        ..ticket.clone()
    }
}

impl TicketStore for InMemory {
    fn insert(&self, ticket: &Ticket, notices: &[Notice]) -> Result<Inserted, String> {
        let mut kept = self.lock();
        if !ticket.idempotency_key.is_empty() {
            if let Some(held) = kept.tickets.values().find(|held| {
                held.state == State::Open
                    && held.filed_by.instance == ticket.filed_by.instance
                    && held.idempotency_key == ticket.idempotency_key
            }) {
                return Ok(Inserted::KeyHeld(held.ticket_id.clone()));
            }
        }
        let mut kept_ticket = ticket.clone();
        kept_ticket.note_count = ticket.notes.len() as i32;
        kept.tickets.insert(ticket.ticket_id.clone(), kept_ticket);
        kept.keep(notices);
        Ok(Inserted::Made)
    }

    fn fold(
        &self,
        ticket_id: &str,
        seen: Option<(&str, bool, &[String])>,
        now_ns: i64,
    ) -> Result<i64, String> {
        let mut kept = self.lock();
        let ticket = kept
            .tickets
            .get_mut(ticket_id)
            .ok_or_else(|| format!("no ticket {ticket_id}"))?;
        ticket.seen_count += 1;
        ticket.last_seen_ns = now_ns;
        if let Some((text, suspect, rules)) = seen {
            ticket.seen = text.to_string();
            ticket.suspect = suspect;
            ticket.matched_rules = rules.to_vec();
        }
        Ok(ticket.seen_count)
    }

    fn by_key(&self, instance: &str, key: &str) -> Result<Vec<Ticket>, String> {
        let kept = self.lock();
        let mut found: Vec<Ticket> = kept
            .tickets
            .values()
            .filter(|t| t.filed_by.instance == instance && t.idempotency_key == key)
            .map(without_notes)
            .collect();
        found.sort_by(|a, b| b.ticket_id.cmp(&a.ticket_id));
        Ok(found)
    }

    fn ticket(&self, ticket_id: &str) -> Result<Option<Ticket>, String> {
        Ok(self.lock().tickets.get(ticket_id).cloned())
    }

    fn tickets(&self) -> Result<Vec<Ticket>, String> {
        Ok(self
            .lock()
            .tickets
            .values()
            .rev()
            .map(without_notes)
            .collect())
    }

    fn tickets_before(&self, before: &str, limit: usize) -> Result<Vec<Ticket>, String> {
        Ok(self
            .lock()
            .tickets
            .values()
            .rev()
            .filter(|t| before.is_empty() || t.ticket_id.as_str() < before)
            .take(limit)
            .map(without_notes)
            .collect())
    }

    fn tickets_named(&self, ticket_ids: &[String]) -> Result<Vec<Ticket>, String> {
        let held = self.lock();
        Ok(ticket_ids
            .iter()
            .filter_map(|id| held.tickets.get(id))
            .map(without_notes)
            .collect())
    }

    fn filed_since(&self, subject: &str, since_ns: i64) -> Result<usize, String> {
        Ok(self
            .lock()
            .tickets
            .values()
            .filter(|t| {
                t.filed_by.subject == subject
                    && t.filed_by.provenance != Provenance::Plugin
                    && t.filed_at_ns >= since_ns
            })
            .count())
    }

    fn add_note(&self, ticket_id: &str, note: &Note, notices: &[Notice]) -> Result<i32, String> {
        let mut kept = self.lock();
        let ticket = kept
            .tickets
            .get_mut(ticket_id)
            .ok_or_else(|| format!("no ticket {ticket_id}"))?;
        let number = ticket.notes.len() as i32 + 1;
        ticket.notes.push(Note {
            number,
            ..note.clone()
        });
        ticket.note_count = number;
        kept.keep(notices);
        Ok(number)
    }

    fn change(
        &self,
        ticket_id: &str,
        against_notes: i32,
        change: &Change,
        note: &Note,
        notices: &[Notice],
    ) -> Result<bool, String> {
        let mut kept = self.lock();
        let open_key_held = |kept: &Kept, ticket: &Ticket| {
            change.state == State::Open
                && ticket.state != State::Open
                && !ticket.idempotency_key.is_empty()
                && kept.tickets.values().any(|other| {
                    other.ticket_id != ticket.ticket_id
                        && other.state == State::Open
                        && other.filed_by.instance == ticket.filed_by.instance
                        && other.idempotency_key == ticket.idempotency_key
                })
        };
        let held = kept
            .tickets
            .get(ticket_id)
            .ok_or_else(|| format!("no ticket {ticket_id}"))?
            .clone();
        if held.notes.len() as i32 != against_notes {
            return Ok(false);
        }
        if open_key_held(&kept, &held) {
            return Err(super::KEY_HELD.into());
        }
        let ticket = kept.tickets.get_mut(ticket_id).expect("held above");
        change.apply(ticket);
        let number = ticket.notes.len() as i32 + 1;
        ticket.notes.push(Note {
            number,
            ..note.clone()
        });
        ticket.note_count = number;
        kept.keep(notices);
        Ok(true)
    }

    fn notices(
        &self,
        subject: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, InboxNotice)>, String> {
        let kept = self.lock();
        let mut found: Vec<(i64, Notice)> = kept
            .notices
            .iter()
            .filter(|(number, n)| n.subject == subject && *number > after)
            .cloned()
            .collect();
        found.sort_by_key(|(number, _)| *number);
        found.truncate(limit);
        Ok(found
            .into_iter()
            .map(|(number, notice)| (number, InboxNotice::Ticket(notice)))
            .collect())
    }

    fn latest_notices(&self, subject: &str, limit: usize) -> Result<Vec<Notice>, String> {
        let kept = self.lock();
        let mut found: Vec<Notice> = kept
            .notices
            .iter()
            .map(|(_, n)| n)
            .filter(|n| n.subject == subject)
            .cloned()
            .collect();
        found.sort_by(|a, b| b.notice_id.cmp(&a.notice_id));
        found.truncate(limit);
        Ok(found)
    }

    fn cursor(&self, subject: &str, reader: &str) -> Result<i64, String> {
        Ok(self
            .lock()
            .cursors
            .get(&(subject.to_string(), reader.to_string()))
            .copied()
            .unwrap_or_default())
    }

    fn advance(&self, subject: &str, reader: &str, to: i64, _: &str) -> Result<(), String> {
        let mut kept = self.lock();
        let at = kept
            .cursors
            .entry((subject.to_string(), reader.to_string()))
            .or_default();
        *at = (*at).max(to);
        Ok(())
    }

    fn read_page(&self, subject: &str, reader: &str, limit: usize) -> Result<InboxPage, String> {
        let after = self.cursor(subject, reader)?;
        Ok(InboxPage {
            place: InboxPlace {
                after,
                kinds_from: None,
            },
            notices: self.notices(subject, after, limit)?,
        })
    }

    fn pass(
        &self,
        subject: &str,
        reader: &str,
        from: InboxPlace,
        read: &[(i64, String)],
        _: bool,
    ) -> Result<bool, String> {
        // One lock from the look to the move.
        let mut kept = self.lock();
        let place = (subject.to_string(), reader.to_string());
        if kept.cursors.get(&place).copied().unwrap_or_default() != from.after {
            return Ok(false);
        }
        if let Some((to, _)) = read.last() {
            kept.cursors.insert(place, *to);
        }
        Ok(true)
    }

    fn mark_read(&self, subject: &str, ticket_ids: &[String]) -> Result<usize, String> {
        let mut kept = self.lock();
        let mut marked = 0;
        for (_, notice) in kept
            .notices
            .iter_mut()
            .filter(|(_, n)| n.subject == subject && !n.read && ticket_ids.contains(&n.ticket_id))
        {
            notice.read = true;
            marked += 1;
        }
        Ok(marked)
    }

    fn unread(&self, subject: &str) -> Result<Vec<Notice>, String> {
        Ok(self
            .lock()
            .notices
            .iter()
            .map(|(_, n)| n)
            .filter(|n| n.subject == subject && !n.read)
            .cloned()
            .collect())
    }

    fn filed_by(&self, instance: &str, after: &str, limit: usize) -> Result<Vec<Ticket>, String> {
        let kept = self.lock();
        Ok(kept
            .tickets
            .values()
            .filter(|t| {
                t.filed_by.provenance == Provenance::Plugin
                    && t.filed_by.instance == instance
                    && t.ticket_id.as_str() > after
            })
            .take(limit)
            .map(without_notes)
            .collect())
    }

    fn sweep(&self, before_ns: i64) -> Result<usize, String> {
        let mut kept = self.lock();
        let before = kept.notices.len();
        kept.notices.retain(|(_, n)| n.changed_ns >= before_ns);
        Ok(before - kept.notices.len())
    }
}

// ── In Postgres ──────────────────────────────────────────────────────────────

pub struct InPostgres {
    database: Database,
}

impl InPostgres {
    /// On a database already verified at start.
    pub fn on(database: Database) -> Self {
        Self { database }
    }
}

const TICKET_COLUMNS: &str = "ticket_id, title, seen, kind, concerns_kind, concerns_instance, \
     concerns_plugin, concerns_version, step, operation, reason, paths, filed_provenance, \
     filed_subject, filed_person, filed_delegation, filed_client, filed_instance, \
     idempotency_key, state, resolution, cites, owner, owner_name, due, suspect, \
     matched_rules, fingerprint, seen_count, first_seen_ns, last_seen_ns, filed_at_ns, \
     (SELECT count(*) FROM dashboard_ticket_note n WHERE n.ticket_id = t.ticket_id)::integer";

fn provenance(said: &str) -> Provenance {
    match said {
        "client" => Provenance::Client,
        "plugin" => Provenance::Plugin,
        "rules" => Provenance::Rules,
        _ => Provenance::Person,
    }
}

fn state(said: &str) -> State {
    match said {
        "resolved" => State::Resolved,
        "closed" => State::Closed,
        _ => State::Open,
    }
}

fn ticket_of(row: &postgres::Row) -> Ticket {
    let filed: String = row.get(12);
    let held: String = row.get(19);
    Ticket {
        ticket_id: row.get(0),
        title: row.get(1),
        seen: row.get(2),
        kind: row.get(3),
        concerns: Subject {
            kind: row.get(4),
            instance: row.get(5),
            plugin: row.get(6),
            version: row.get(7),
        },
        step: row.get(8),
        operation: row.get(9),
        reason: row.get(10),
        paths: row.get(11),
        references: Vec::new(),
        filed_by: Author {
            provenance: provenance(&filed),
            subject: row.get(13),
            person: row.get(14),
            delegation_id: row.get(15),
            client_name: row.get(16),
            instance: row.get(17),
        },
        idempotency_key: row.get(18),
        state: state(&held),
        resolution: row.get(20),
        cites: row.get(21),
        owner: row.get(22),
        owner_name: row.get(23),
        due: row.get(24),
        suspect: row.get(25),
        matched_rules: row.get(26),
        fingerprint: row.get(27),
        seen_count: row.get(28),
        first_seen_ns: row.get(29),
        last_seen_ns: row.get(30),
        filed_at_ns: row.get(31),
        notes: Vec::new(),
        note_count: row.get(32),
    }
}

fn author_of(row: &postgres::Row, from: usize) -> Author {
    let said: String = row.get(from);
    Author {
        provenance: provenance(&said),
        subject: row.get(from + 1),
        person: row.get(from + 2),
        delegation_id: row.get(from + 3),
        client_name: row.get(from + 4),
        instance: row.get(from + 5),
    }
}

const NOTICE_COLUMNS: &str = "notice_id, subject, ticket_id, kind, author_provenance, \
     author_subject, author_person, author_delegation, author_client, author_instance, \
     changed_ns, read";

fn notice_of(row: &postgres::Row) -> Notice {
    Notice {
        notice_id: row.get(0),
        subject: row.get(1),
        ticket_id: row.get(2),
        kind: row.get(3),
        author: author_of(row, 4),
        changed_ns: row.get(10),
        read: row.get(11),
    }
}

/// A notice of any kind as the inbox reads it: a ticket's columns first, as
/// [`NOTICE_COLUMNS`] (a ticket's ID empty where there is none), then its
/// number and what the other kinds name.
const INBOX_COLUMNS: &str = "notice_id, subject, coalesce(ticket_id, ''), kind, \
     author_provenance, author_subject, author_person, author_delegation, author_client, \
     author_instance, changed_ns, read, inbox_seq, service_account_id, prepared_call_id, \
     plugin_instance_id, about";

/// A notice by what it names: a ticket, a service account, a prepared
/// change, or else an episode -- a plugin's or a component's -- with its
/// number.
fn inbox_notice_of(row: &postgres::Row) -> (i64, InboxNotice) {
    let number: i64 = row.get(12);
    let ticket_id: String = row.get(2);
    let service_account_id: String = row.get(13);
    let prepared_call_id: String = row.get(14);
    let (notice_id, subject, kind): (String, String, String) = (row.get(0), row.get(1), row.get(3));
    let changed_ns: i64 = row.get(10);
    let notice = if !ticket_id.is_empty() {
        InboxNotice::Ticket(notice_of(row))
    } else if !service_account_id.is_empty() {
        InboxNotice::ServiceAccount(crate::service_accounts::store::Notice {
            notice_id,
            subject,
            service_account_id,
            kind,
            prepared_call_id,
            by_subject: row.get(5),
            by_name: row.get(6),
            changed_ns,
        })
    } else if !prepared_call_id.is_empty() {
        InboxNotice::Prepared(crate::prepared::store::PreparedNotice {
            notice_id,
            subject,
            prepared_call_id,
            kind,
            by_subject: row.get(5),
            by_name: row.get(6),
            through_delegation: row.get(7),
            client_name: row.get(8),
            changed_ns,
            read: row.get(11),
        })
    } else {
        InboxNotice::Episode(crate::latency::notices::Notice {
            notice_id,
            subject,
            plugin_instance_id: row.get(15),
            kind,
            about: row.get(16),
            changed_ns,
        })
    };
    (number, notice)
}

/// Said in a transaction that moves a reader's place or files a notice:
/// this release reads and numbers every kind, so migration 21's triggers
/// keep its moves as they are and number its notices as they are inserted.
/// A move not said so is the release before's, which reads a ticket's
/// notices alone: kept where it moved, with where it began passing notices
/// of another kind. A notice of another kind not said so is the release
/// before's: inserted with no number, and numbered by this release's next
/// read of the person's inbox ([`InPostgres::read_new`]).
pub(crate) fn every_kind(client: &mut impl postgres::GenericClient) -> Result<(), String> {
    client
        .execute(
            "SELECT set_config('meridian.inbox_every_kind', 'on', true)",
            &[],
        )
        .map_err(said)?;
    Ok(())
}

/// A reader's place, only where a page was read from it ([`InPostgres::pass`]).
macro_rules! place_as_read {
    () => {
        "
          WHERE subject = $1 AND reader = $2 AND seq = $3
            AND kinds_from IS NOT DISTINCT FROM $4"
    };
}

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
/// the release before's unnumbered notices numbered first: every read of
/// the inbox by number, so none reads past a notice another returns (the
/// re-review of C1 part 3's fixes, N4).
fn page_after(
    client: &mut impl postgres::GenericClient,
    subject: &str,
    after: i64,
    kinds_from: Option<i64>,
    limit: usize,
) -> Result<Vec<postgres::Row>, String> {
    numbers_the_unnumbered(client, subject)?;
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

/// The references of these tickets, in place, by one read.
fn with_references(
    conn: &mut impl postgres::GenericClient,
    tickets: &mut [Ticket],
) -> Result<(), String> {
    if tickets.is_empty() {
        return Ok(());
    }
    let ids: Vec<String> = tickets.iter().map(|t| t.ticket_id.clone()).collect();
    let rows = conn
        .query(
            "SELECT ticket_id, kind, value, account_id, found_in_text
               FROM dashboard_ticket_reference WHERE ticket_id = ANY($1)
              ORDER BY ticket_id, position",
            &[&ids],
        )
        .map_err(said)?;
    let mut by_ticket: HashMap<String, Vec<Reference>> = HashMap::new();
    for row in rows {
        by_ticket.entry(row.get(0)).or_default().push(Reference {
            kind: row.get(1),
            value: row.get(2),
            account_id: row.get(3),
            found: row.get(4),
        });
    }
    for ticket in tickets.iter_mut() {
        ticket.references = by_ticket.remove(&ticket.ticket_id).unwrap_or_default();
    }
    Ok(())
}

fn insert_note(
    tx: &mut postgres::Transaction<'_>,
    ticket_id: &str,
    number: i32,
    note: &Note,
) -> Result<(), String> {
    let a = &note.author;
    tx.execute(
        "INSERT INTO dashboard_ticket_note (ticket_id, number, kind, author_provenance,
             author_subject, author_person, author_delegation, author_client, author_instance,
             noted_ns, note, suspect, matched_rules)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)",
        &[
            &ticket_id,
            &number,
            &note.kind,
            &a.provenance.as_str(),
            &a.subject,
            &a.person,
            &a.delegation_id,
            &a.client_name,
            &a.instance,
            &note.noted_ns,
            &note.note,
            &note.suspect,
            &note.matched_rules,
        ],
    )
    .map_err(said)?;
    Ok(())
}

/// Each takes its person's next number as it is inserted (migration 15's
/// trigger, every kind since migration 21), holding that person's head row until the transaction ends: in
/// the people's order, so two transactions telling the same people take
/// their heads in one order and never deadlock on them: the second waits.
fn insert_notices(tx: &mut postgres::Transaction<'_>, notices: &[Notice]) -> Result<(), String> {
    let mut in_order: Vec<&Notice> = notices.iter().collect();
    in_order.sort_by(|a, b| a.subject.cmp(&b.subject));
    for notice in in_order {
        let a = &notice.author;
        tx.execute(
            "INSERT INTO dashboard_notice (notice_id, subject, ticket_id, kind,
                 author_provenance, author_subject, author_person, author_delegation,
                 author_client, author_instance, changed_ns, read)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, false)",
            &[
                &notice.notice_id,
                &notice.subject,
                &notice.ticket_id,
                &notice.kind,
                &a.provenance.as_str(),
                &a.subject,
                &a.person,
                &a.delegation_id,
                &a.client_name,
                &a.instance,
                &notice.changed_ns,
            ],
        )
        .map_err(said)?;
    }
    Ok(())
}

impl TicketStore for InPostgres {
    fn insert(&self, ticket: &Ticket, notices: &[Notice]) -> Result<Inserted, String> {
        let mut conn = self.database.conn()?;
        let mut tx = conn.transaction().map_err(said)?;
        let f = &ticket.filed_by;
        let made = tx
            .execute(
                "INSERT INTO dashboard_ticket (ticket_id, title, seen, kind, concerns_kind,
                     concerns_instance, concerns_plugin, concerns_version, step, operation,
                     reason, paths, filed_provenance, filed_subject, filed_person,
                     filed_delegation, filed_client, filed_instance, idempotency_key, state,
                     resolution, cites, owner, owner_name, due, suspect, matched_rules,
                     fingerprint, seen_count, first_seen_ns, last_seen_ns, filed_at_ns)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
                         $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26, $27, $28,
                         $29, $30, $31, $32)
                 ON CONFLICT (filed_instance, idempotency_key)
                     WHERE state = 'open' AND idempotency_key <> '' DO NOTHING",
                &[
                    &ticket.ticket_id,
                    &ticket.title,
                    &ticket.seen,
                    &ticket.kind,
                    &ticket.concerns.kind,
                    &ticket.concerns.instance,
                    &ticket.concerns.plugin,
                    &ticket.concerns.version,
                    &ticket.step,
                    &ticket.operation,
                    &ticket.reason,
                    &ticket.paths,
                    &f.provenance.as_str(),
                    &f.subject,
                    &f.person,
                    &f.delegation_id,
                    &f.client_name,
                    &f.instance,
                    &ticket.idempotency_key,
                    &ticket.state.as_str(),
                    &ticket.resolution,
                    &ticket.cites,
                    &ticket.owner,
                    &ticket.owner_name,
                    &ticket.due,
                    &ticket.suspect,
                    &ticket.matched_rules,
                    &ticket.fingerprint,
                    &ticket.seen_count,
                    &ticket.first_seen_ns,
                    &ticket.last_seen_ns,
                    &ticket.filed_at_ns,
                ],
            )
            .map_err(said)?;
        if made == 0 {
            let held = tx
                .query_one(
                    "SELECT ticket_id FROM dashboard_ticket
                      WHERE filed_instance = $1 AND idempotency_key = $2 AND state = 'open'",
                    &[&f.instance, &ticket.idempotency_key],
                )
                .map_err(said)?;
            return Ok(Inserted::KeyHeld(held.get(0)));
        }
        for (position, reference) in ticket.references.iter().enumerate() {
            tx.execute(
                "INSERT INTO dashboard_ticket_reference
                     (ticket_id, position, kind, value, account_id, found_in_text)
                 VALUES ($1, $2, $3, $4, $5, $6)",
                &[
                    &ticket.ticket_id,
                    &(position as i32),
                    &reference.kind,
                    &reference.value,
                    &reference.account_id,
                    &reference.found,
                ],
            )
            .map_err(said)?;
        }
        for (n, note) in ticket.notes.iter().enumerate() {
            insert_note(&mut tx, &ticket.ticket_id, n as i32 + 1, note)?;
        }
        insert_notices(&mut tx, notices)?;
        tx.commit().map_err(said)?;
        Ok(Inserted::Made)
    }

    fn fold(
        &self,
        ticket_id: &str,
        seen: Option<(&str, bool, &[String])>,
        now_ns: i64,
    ) -> Result<i64, String> {
        let mut conn = self.database.conn()?;
        let row = match seen {
            None => conn.query_one(
                "UPDATE dashboard_ticket SET seen_count = seen_count + 1, last_seen_ns = $2
                  WHERE ticket_id = $1 RETURNING seen_count",
                &[&ticket_id, &now_ns],
            ),
            Some((text, suspect, rules)) => conn.query_one(
                "UPDATE dashboard_ticket SET seen_count = seen_count + 1, last_seen_ns = $2,
                        seen = $3, suspect = $4, matched_rules = $5
                  WHERE ticket_id = $1 RETURNING seen_count",
                &[&ticket_id, &now_ns, &text, &suspect, &rules],
            ),
        }
        .map_err(said)?;
        Ok(row.get(0))
    }

    fn by_key(&self, instance: &str, key: &str) -> Result<Vec<Ticket>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {TICKET_COLUMNS} FROM dashboard_ticket t
                      WHERE filed_instance = $1 AND idempotency_key = $2
                      ORDER BY ticket_id DESC"
                ),
                &[&instance, &key],
            )
            .map_err(said)?;
        let mut found: Vec<Ticket> = rows.iter().map(ticket_of).collect();
        with_references(&mut *conn, &mut found)?;
        Ok(found)
    }

    fn ticket(&self, ticket_id: &str) -> Result<Option<Ticket>, String> {
        let mut conn = self.database.conn()?;
        let Some(row) = conn
            .query_opt(
                &format!("SELECT {TICKET_COLUMNS} FROM dashboard_ticket t WHERE ticket_id = $1"),
                &[&ticket_id],
            )
            .map_err(said)?
        else {
            return Ok(None);
        };
        let mut ticket = [ticket_of(&row)];
        with_references(&mut *conn, &mut ticket)?;
        let [mut ticket] = ticket;
        let notes = conn
            .query(
                "SELECT number, kind, author_provenance, author_subject, author_person,
                        author_delegation, author_client, author_instance, noted_ns, note,
                        suspect, matched_rules
                   FROM dashboard_ticket_note WHERE ticket_id = $1 ORDER BY number",
                &[&ticket_id],
            )
            .map_err(said)?;
        ticket.notes = notes
            .iter()
            .map(|row| Note {
                number: row.get(0),
                kind: row.get(1),
                author: author_of(row, 2),
                noted_ns: row.get(8),
                note: row.get(9),
                suspect: row.get(10),
                matched_rules: row.get(11),
            })
            .collect();
        Ok(Some(ticket))
    }

    fn tickets(&self) -> Result<Vec<Ticket>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!("SELECT {TICKET_COLUMNS} FROM dashboard_ticket t ORDER BY ticket_id DESC"),
                &[],
            )
            .map_err(said)?;
        let mut found: Vec<Ticket> = rows.iter().map(ticket_of).collect();
        with_references(&mut *conn, &mut found)?;
        Ok(found)
    }

    fn tickets_before(&self, before: &str, limit: usize) -> Result<Vec<Ticket>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {TICKET_COLUMNS} FROM dashboard_ticket t
                      WHERE ($1 = '' OR ticket_id < $1)
                      ORDER BY ticket_id DESC LIMIT $2"
                ),
                &[&before, &(limit as i64)],
            )
            .map_err(said)?;
        let mut found: Vec<Ticket> = rows.iter().map(ticket_of).collect();
        with_references(&mut *conn, &mut found)?;
        Ok(found)
    }

    fn tickets_named(&self, ticket_ids: &[String]) -> Result<Vec<Ticket>, String> {
        if ticket_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {TICKET_COLUMNS} FROM dashboard_ticket t WHERE ticket_id = ANY($1)
                      ORDER BY ticket_id DESC"
                ),
                &[&ticket_ids],
            )
            .map_err(said)?;
        let mut found: Vec<Ticket> = rows.iter().map(ticket_of).collect();
        with_references(&mut *conn, &mut found)?;
        Ok(found)
    }

    fn filed_since(&self, subject: &str, since_ns: i64) -> Result<usize, String> {
        let mut conn = self.database.conn()?;
        let row = conn
            .query_one(
                "SELECT count(*) FROM dashboard_ticket
                  WHERE filed_subject = $1 AND filed_provenance <> 'plugin' AND filed_at_ns >= $2",
                &[&subject, &since_ns],
            )
            .map_err(said)?;
        Ok(row.get::<_, i64>(0) as usize)
    }

    fn add_note(&self, ticket_id: &str, note: &Note, notices: &[Notice]) -> Result<i32, String> {
        let mut conn = self.database.conn()?;
        let mut tx = conn.transaction().map_err(said)?;
        tx.query_one(
            "SELECT ticket_id FROM dashboard_ticket WHERE ticket_id = $1 FOR UPDATE",
            &[&ticket_id],
        )
        .map_err(said)?;
        let number: i32 = tx
            .query_one(
                "SELECT coalesce(max(number), 0) + 1 FROM dashboard_ticket_note WHERE ticket_id = $1",
                &[&ticket_id],
            )
            .map_err(said)?
            .get(0);
        insert_note(&mut tx, ticket_id, number, note)?;
        insert_notices(&mut tx, notices)?;
        tx.commit().map_err(said)?;
        Ok(number)
    }

    fn change(
        &self,
        ticket_id: &str,
        against_notes: i32,
        change: &Change,
        note: &Note,
        notices: &[Notice],
    ) -> Result<bool, String> {
        let mut conn = self.database.conn()?;
        let mut tx = conn.transaction().map_err(said)?;
        tx.query_one(
            "SELECT ticket_id FROM dashboard_ticket WHERE ticket_id = $1 FOR UPDATE",
            &[&ticket_id],
        )
        .map_err(said)?;
        let notes: i32 = tx
            .query_one(
                "SELECT count(*)::integer FROM dashboard_ticket_note WHERE ticket_id = $1",
                &[&ticket_id],
            )
            .map_err(said)?
            .get(0);
        if notes != against_notes {
            return Ok(false);
        }
        let changed = tx.execute(
            "UPDATE dashboard_ticket SET state = $2, resolution = $3, cites = $4, owner = $5,
                    owner_name = $6, due = $7,
                    suspect = CASE WHEN $8 THEN false ELSE suspect END,
                    matched_rules = CASE WHEN $8 THEN '{}'::text[] ELSE matched_rules END
              WHERE ticket_id = $1",
            &[
                &ticket_id,
                &change.state.as_str(),
                &change.resolution,
                &change.cites,
                &change.owner,
                &change.owner_name,
                &change.due,
                &change.release_ticket,
            ],
        );
        if let Err(failed) = changed {
            // Reopening a plugin's ticket while another, filed since under
            // the same key, is open: the index holds one open per key.
            if failed.code() == Some(&postgres::error::SqlState::UNIQUE_VIOLATION) {
                return Err(super::KEY_HELD.into());
            }
            return Err(said(failed));
        }
        if let Some(number) = change.release_note {
            tx.execute(
                "UPDATE dashboard_ticket_note SET suspect = false, matched_rules = '{}'
                  WHERE ticket_id = $1 AND number = $2",
                &[&ticket_id, &number],
            )
            .map_err(said)?;
        }
        insert_note(&mut tx, ticket_id, notes + 1, note)?;
        insert_notices(&mut tx, notices)?;
        tx.commit().map_err(said)?;
        Ok(true)
    }

    fn notices(
        &self,
        subject: &str,
        after: i64,
        limit: usize,
    ) -> Result<Vec<(i64, InboxNotice)>, String> {
        let mut conn = self.database.conn()?;
        let rows = meridian_changes::transaction::write(&mut conn, said, |tx| {
            page_after(&mut **tx, subject, after, None, limit)
        })?;
        Ok(rows.iter().map(inbox_notice_of).collect())
    }

    fn latest_notices(&self, subject: &str, limit: usize) -> Result<Vec<Notice>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {NOTICE_COLUMNS} FROM dashboard_notice
                      WHERE subject = $1 AND ticket_id IS NOT NULL ORDER BY notice_id DESC LIMIT $2"
                ),
                &[&subject, &(limit as i64)],
            )
            .map_err(said)?;
        Ok(rows.iter().map(notice_of).collect())
    }

    fn cursor(&self, subject: &str, reader: &str) -> Result<i64, String> {
        let mut conn = self.database.conn()?;
        Ok(conn
            .query_opt(
                "SELECT seq FROM dashboard_inbox_cursor WHERE subject = $1 AND reader = $2",
                &[&subject, &reader],
            )
            .map_err(said)?
            .map(|row| row.get(0))
            .unwrap_or_default())
    }

    fn advance(&self, subject: &str, reader: &str, to: i64, notice_id: &str) -> Result<(), String> {
        let mut conn = self.database.conn()?;
        meridian_changes::transaction::write(&mut conn, said, |tx| {
            every_kind(&mut **tx)?;
            // Never across the notices of other kinds a move by the
            // release before passed, which a read by number does not
            // return: only a read of the place does (the re-review of C1
            // part 3's fixes, N4).
            let marked = tx
                .query_opt(
                    "SELECT kinds_from FROM dashboard_inbox_cursor
                      WHERE subject = $1 AND reader = $2 FOR UPDATE",
                    &[&subject, &reader],
                )
                .map_err(said)?
                .and_then(|row| row.get::<_, Option<i64>>(0));
            if let Some(from) = marked {
                return Err(format!(
                    "the place has notices of other kinds from number {from} that the release \
                     before passed and nothing has read: read the place first"
                ));
            }
            // The notice's ID kept beside its number, as the release before
            // this one reads a place: never a lower one than it holds, since
            // the numbers' order is not the IDs' (review 2 of v31a-core-1,
            // finding 3).
            tx.execute(
                "INSERT INTO dashboard_inbox_cursor (subject, reader, notice_id, seq)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (subject, reader) DO UPDATE
                    SET seq = excluded.seq,
                        notice_id = greatest(dashboard_inbox_cursor.notice_id, excluded.notice_id)
                  WHERE dashboard_inbox_cursor.seq < excluded.seq",
                &[&subject, &reader, &notice_id, &to],
            )
            .map_err(said)?;
            Ok(())
        })
    }

    fn read_page(&self, subject: &str, reader: &str, limit: usize) -> Result<InboxPage, String> {
        let mut conn = self.database.conn()?;
        let mut tx = conn.transaction().map_err(said)?;
        every_kind(&mut tx)?;
        // The place made where it is the reader's first.
        tx.execute(
            "INSERT INTO dashboard_inbox_cursor (subject, reader, notice_id, seq)
             VALUES ($1, $2, '', 0) ON CONFLICT (subject, reader) DO NOTHING",
            &[&subject, &reader],
        )
        .map_err(said)?;
        let place = tx
            .query_one(
                "SELECT seq, kinds_from FROM dashboard_inbox_cursor
                  WHERE subject = $1 AND reader = $2",
                &[&subject, &reader],
            )
            .map_err(said)?;
        let place = InboxPlace {
            after: place.get(0),
            kinds_from: place.get(1),
        };
        let rows = page_after(&mut tx, subject, place.after, place.kinds_from, limit)?;
        tx.commit().map_err(said)?;
        Ok(InboxPage {
            place,
            notices: rows.iter().map(inbox_notice_of).collect(),
        })
    }

    fn pass(
        &self,
        subject: &str,
        reader: &str,
        from: InboxPlace,
        read: &[(i64, String)],
        whole: bool,
    ) -> Result<bool, String> {
        let InboxPlace { after, kinds_from } = from;
        if read.is_empty() && !(whole && kinds_from.is_some()) {
            return Ok(true);
        }
        // The highest notice ID read kept beside the number, as the release
        // before this one reads a place by ID alone: the last by number may
        // have a lower ID than one read before it, and the place's ID never
        // moves back, so the release before reads nothing this one read
        // again (review 2 of v31a-core-1, finding 3). Every notice passed
        // was read first.
        let highest = read
            .iter()
            .map(|(_, notice_id)| notice_id.clone())
            .max()
            .unwrap_or_default();
        let mut conn = self.database.conn()?;
        meridian_changes::transaction::write(&mut conn, said, |tx| {
            every_kind(&mut **tx)?;
            // Moved only from where the page was read: a read that moved
            // it meanwhile returned what this one read.
            let moved = match read.last() {
                Some((last, _)) if *last > after => tx.execute(
                    concat!(
                        "UPDATE dashboard_inbox_cursor
                            SET seq = $5, notice_id = greatest(notice_id, $6), kinds_from = NULL",
                        place_as_read!()
                    ),
                    &[&subject, &reader, &after, &kinds_from, last, &highest],
                ),
                // A part of the notices passed alone: read on from the next.
                Some((last, _)) => tx.execute(
                    concat!(
                        "UPDATE dashboard_inbox_cursor SET kinds_from = $5",
                        place_as_read!()
                    ),
                    &[&subject, &reader, &after, &kinds_from, &(last + 1)],
                ),
                // All of them read: none passed is left.
                None => tx.execute(
                    concat!(
                        "UPDATE dashboard_inbox_cursor SET kinds_from = NULL",
                        place_as_read!()
                    ),
                    &[&subject, &reader, &after, &kinds_from],
                ),
            }
            .map_err(said)?;
            Ok(moved == 1)
        })
    }

    fn mark_read(&self, subject: &str, ticket_ids: &[String]) -> Result<usize, String> {
        let mut conn = self.database.conn()?;
        let marked = conn
            .execute(
                "UPDATE dashboard_notice SET read = true
                  WHERE subject = $1 AND NOT read AND ticket_id = ANY($2)",
                &[&subject, &ticket_ids],
            )
            .map_err(said)?;
        Ok(marked as usize)
    }

    fn unread(&self, subject: &str) -> Result<Vec<Notice>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {NOTICE_COLUMNS} FROM dashboard_notice
                      WHERE subject = $1 AND ticket_id IS NOT NULL AND NOT read ORDER BY notice_id"
                ),
                &[&subject],
            )
            .map_err(said)?;
        Ok(rows.iter().map(notice_of).collect())
    }

    fn filed_by(&self, instance: &str, after: &str, limit: usize) -> Result<Vec<Ticket>, String> {
        let mut conn = self.database.conn()?;
        let rows = conn
            .query(
                &format!(
                    "SELECT {TICKET_COLUMNS} FROM dashboard_ticket t
                      WHERE filed_provenance = 'plugin' AND filed_instance = $1 AND ticket_id > $2
                      ORDER BY ticket_id LIMIT $3"
                ),
                &[&instance, &after, &(limit as i64)],
            )
            .map_err(said)?;
        Ok(rows.iter().map(ticket_of).collect())
    }

    fn sweep(&self, before_ns: i64) -> Result<usize, String> {
        let mut conn = self.database.conn()?;
        let swept = conn
            .execute(
                "DELETE FROM dashboard_notice WHERE changed_ns < $1 AND ticket_id IS NOT NULL",
                &[&before_ns],
            )
            .map_err(said)?;
        Ok(swept as usize)
    }
}
