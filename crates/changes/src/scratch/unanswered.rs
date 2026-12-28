//! A change to the record whose answer is lost, or never comes (M2 2.3).

use std::sync::{Arc, Weak};

use super::silence::Silence;

/// How a test's member opens the record.
pub type Open = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// The record at `url`, opened by a member whose next call of `function`
/// has its answer lost: the call itself comes to nothing. While it is under
/// way `then` is done to the record, the function its own again: what the
/// record saw by the read-back, the change made there or not.
pub fn once(
    url: &str,
    function: &str,
    then: impl Fn(&mut postgres::Client) + Send + 'static,
) -> Arc<Open> {
    let record = url.to_string();
    let open: Arc<Open> = Arc::new(move || connected(&record));
    called(url, function, Arc::downgrade(&open), move |client| {
        then(client);
        ended(client);
    });
    open
}

/// The record at `url`, silent from the next call of `function` on, that
/// call's session with it, until [`Self::answers`].
pub struct Frozen {
    url: String,
    silence: Arc<Silence>,
    open: Arc<Open>,
}

impl Frozen {
    pub fn at(url: &str, function: &str) -> Self {
        let silence = Arc::new(Silence::before(url));
        let through = silence.through(url);
        let open: Arc<Open> = Arc::new(move || connected(&through));
        let falls = Arc::clone(&silence);
        called(url, function, Arc::downgrade(&open), move |_| falls.falls());
        Self {
            url: url.to_string(),
            silence,
            open,
        }
    }

    /// How a member opens it.
    pub fn open(&self) -> Arc<Open> {
        Arc::clone(&self.open)
    }

    /// It answers again, the call it fell silent on come to nothing.
    pub fn answers(&self) {
        let mut client = connected(&self.url).expect("the record answers");
        ended(&mut client);
        self.silence.ends();
    }
}

/// `function` stands aside for one that comes to nothing once it is
/// [`ended`]; as it is first called, for as long as `open` is held, it is its
/// own again and `then` is done. A sequence says both, which no rollback
/// takes back.
fn called(
    url: &str,
    function: &str,
    open: Weak<Open>,
    then: impl Fn(&mut postgres::Client) + Send + 'static,
) {
    let mut client = connected(url).expect("the record answers");
    let its = client
        .query_one(
            "SELECT pg_get_function_arguments(oid), pg_get_function_result(oid),
                    pg_get_function_identity_arguments(oid) FROM pg_proc
              WHERE proname = $1 AND pronamespace = current_schema()::regnamespace
              ORDER BY pronargs DESC LIMIT 1",
            &[&function],
        )
        .expect("a function of the name");
    let (arguments, result, of): (String, String, String) = (its.get(0), its.get(1), its.get(2));
    client
        .batch_execute(&format!(
            "DROP SEQUENCE IF EXISTS answers_lost;
             CREATE SEQUENCE answers_lost;
             ALTER FUNCTION {function}({of}) RENAME TO {function}_answered;
             CREATE FUNCTION {function}({arguments}) RETURNS {result} LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM nextval('answers_lost');
                 FOR waited IN 1..3000 LOOP
                     EXIT WHEN (SELECT last_value FROM answers_lost) > 1;
                     PERFORM pg_sleep(0.01);
                 END LOOP;
                 RAISE EXCEPTION 'the answer was lost' USING ERRCODE = 'connection_failure';
             END $$"
        ))
        .expect("the function stands aside");
    let function = function.to_string();
    std::thread::spawn(move || {
        /// A test whose record was not done to as it says fails, whatever
        /// it asserts.
        struct Whole;
        impl Drop for Whole {
            fn drop(&mut self) {
                if std::thread::panicking() {
                    std::process::abort();
                }
            }
        }
        let _whole = Whole;
        let is_called = |client: &mut postgres::Client| -> Option<bool> {
            let row = client.query_one("SELECT is_called FROM answers_lost, pg_sleep(0.01)", &[]);
            row.ok().map(|row| row.get(0))
        };
        loop {
            match is_called(&mut client) {
                Some(true) => break,
                // The test ended, its record with it.
                None => return,
                Some(false) if open.strong_count() == 0 => return,
                Some(false) => {}
            }
        }
        client
            .batch_execute(&format!(
                "DROP FUNCTION {function}({of});
                 ALTER FUNCTION {function}_answered RENAME TO {function}"
            ))
            .expect("the function is its own again");
        then(&mut client);
    });
}

/// The call under way comes to nothing.
fn ended(client: &mut postgres::Client) {
    client
        .batch_execute("SELECT setval('answers_lost', 2)")
        .expect("the call is ended");
}

fn connected(url: &str) -> Result<postgres::Client, String> {
    postgres::Client::connect(url, postgres::NoTls).map_err(|failed| failed.to_string())
}
