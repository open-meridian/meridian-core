//! A change to the record whose answer is lost, or never comes (M2 2.3).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;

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
) -> Lost {
    let record = url.to_string();
    Lost {
        open: Arc::new(move || connected(&record)),
        _aside: called(url, function, move |client| {
            then(client);
            ended(client);
        }),
    }
}

/// What [`once`] gives back: held by its test until the test is done with
/// the record, and dropped before the record is, since its drop waits for
/// what is being done there.
#[must_use = "its drop waits for what is done to the record"]
pub struct Lost {
    open: Arc<Open>,
    _aside: Aside,
}

impl Lost {
    /// How a member opens it.
    pub fn open(&self) -> Arc<Open> {
        Arc::clone(&self.open)
    }
}

/// The record at `url`, silent from the next call of `function` on, that
/// call's session with it, until [`Self::answers`]. Held as [`Lost`] is.
pub struct Frozen {
    url: String,
    silence: Arc<Silence>,
    open: Arc<Open>,
    _aside: Aside,
}

impl Frozen {
    pub fn at(url: &str, function: &str) -> Self {
        let silence = Arc::new(Silence::before(url));
        let through = silence.through(url);
        let open: Arc<Open> = Arc::new(move || connected(&through));
        let falls = Arc::clone(&silence);
        Self {
            url: url.to_string(),
            silence,
            open,
            _aside: called(url, function, move |_| falls.falls()),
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

/// The thread that waits for a function's first call and does to the record
/// what its test says. Dropped, it waits for a call no longer, and is waited
/// for where one came. A record that was not done to as its test says fails
/// the test, whatever it asserts: the thread's panic is then the test's. So
/// does a function never called, whose answer was then never lost.
struct Aside {
    over: Arc<AtomicBool>,
    /// Its thread, that answers whether the function was called.
    thread: Option<JoinHandle<bool>>,
}

impl Drop for Aside {
    fn drop(&mut self) {
        self.over.store(true, Ordering::SeqCst);
        let done = self.thread.take().map(JoinHandle::join);
        if std::thread::panicking() {
            return;
        }
        match done {
            Some(Err(panic)) => std::panic::resume_unwind(panic),
            Some(Ok(called)) => assert!(called, "the function that stands aside was never called"),
            None => {}
        }
    }
}

/// `function` stands aside for one that comes to nothing once it is
/// [`ended`]; as it is first called, for as long as what this gives back is
/// held, it is its own again and `then` is done. A sequence says both, which
/// no rollback takes back.
fn called(
    url: &str,
    function: &str,
    then: impl Fn(&mut postgres::Client) + Send + 'static,
) -> Aside {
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
    let over = Arc::new(AtomicBool::new(false));
    let held = Arc::clone(&over);
    let thread = std::thread::spawn(move || {
        let called = "SELECT is_called FROM answers_lost, pg_sleep(0.01)";
        loop {
            // Read before it is asked: a call made by then is found.
            let over = over.load(Ordering::SeqCst);
            if (client.query_one(called, &[]).expect("the record")).get(0) {
                break;
            }
            if over {
                return false;
            }
        }
        client
            .batch_execute(&format!(
                "DROP FUNCTION {function}({of});
                 ALTER FUNCTION {function}_answered RENAME TO {function}"
            ))
            .expect("the function is its own again");
        then(&mut client);
        true
    });
    Aside {
        over: held,
        thread: Some(thread),
    }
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
