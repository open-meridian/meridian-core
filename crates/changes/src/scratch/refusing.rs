//! The ownership record refusing a member's login a session, for a right it
//! lacks (SQLSTATE 42501).

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::unanswered::Open;

/// What a session so refused is told.
pub const WORDS: &str = "the connect to the record: db error: FATAL: permission denied for \
                         database [sqlstate 42501]";

/// The record at a URL, its sessions refused where it is told to.
pub struct Refusing {
    url: String,
    /// What its sessions call themselves, and none beside them does.
    named: String,
    left: Arc<AtomicUsize>,
}

impl Refusing {
    pub fn at(url: &str) -> Arc<Self> {
        static MADE: AtomicUsize = AtomicUsize::new(0);
        let nth = MADE.fetch_add(1, Ordering::SeqCst);
        Arc::new(Self {
            url: url.to_string(),
            named: format!("refusing-{}-{nth}", std::process::id()),
            left: Arc::default(),
        })
    }

    /// How its member opens a session.
    pub fn open(&self) -> Arc<Open> {
        let mut config: postgres::Config = self.url.parse().unwrap();
        config.application_name(&self.named);
        let left = Arc::clone(&self.left);
        Arc::new(move || {
            let one_less = |left: usize| left.checked_sub(1);
            match left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, one_less) {
                Ok(_) => Err(WORDS.into()),
                Err(_) => config.connect(postgres::NoTls).map_err(|e| e.to_string()),
            }
        })
    }

    /// Whether each session it was to refuse was asked for.
    pub fn met(&self) -> bool {
        self.left.load(Ordering::SeqCst) == 0
    }

    /// Every session its member opened on it ended, and the next `sessions`
    /// refused. By their name: the record is a schema of the database other
    /// tests share, whose sessions are theirs.
    pub fn refuses(&self, sessions: usize) {
        self.left.store(sessions, Ordering::SeqCst);
        let mut client = postgres::Client::connect(&self.url, postgres::NoTls).unwrap();
        let ended = "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity
                      WHERE application_name = $1";
        client.query(ended, &[&self.named]).unwrap();
    }
}
