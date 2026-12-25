//! A change to the record whose answer is lost (M2 2.3).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// How a test's member opens the record.
pub type Open = dyn Fn() -> Result<postgres::Client, String> + Send + Sync;

/// The record at `url`, opened by a member whose next call of `function`
/// has its answer lost: the call itself comes to nothing, noted in a
/// sequence, which no rollback takes back. As the member next opens the
/// record, `then` is done to it first, the function its own again: what the
/// record saw by the read-back, the change made there or not.
pub fn once(
    url: &str,
    function: &str,
    then: impl Fn(&mut postgres::Client) + Send + Sync + 'static,
) -> Arc<Open> {
    let mut client = connected(url).expect("the record answers");
    let its = client
        .query_one(
            "SELECT pg_get_function_arguments(oid), pg_get_function_result(oid) FROM pg_proc
              WHERE proname = $1 AND pronamespace = current_schema()::regnamespace",
            &[&function],
        )
        .expect("one function of the name");
    let (arguments, result): (String, String) = (its.get(0), its.get(1));
    client
        .batch_execute(&format!(
            "CREATE SEQUENCE answers_lost;
             ALTER FUNCTION {function} RENAME TO {function}_answered;
             CREATE FUNCTION {function}({arguments}) RETURNS {result} LANGUAGE plpgsql AS $$
             BEGIN
                 PERFORM nextval('answers_lost');
                 RAISE EXCEPTION 'the answer was lost' USING ERRCODE = 'connection_failure';
             END $$"
        ))
        .expect("the function stands aside");
    let (url, function) = (url.to_string(), function.to_string());
    let done = AtomicBool::new(false);
    Arc::new(move || {
        let mut client = connected(&url)?;
        if done.load(Ordering::SeqCst) {
            return Ok(client);
        }
        let lost: bool = client
            .query_one("SELECT is_called FROM answers_lost", &[])
            .map_err(|failed| failed.to_string())?
            .get(0);
        if lost && !done.swap(true, Ordering::SeqCst) {
            client
                .batch_execute(&format!(
                    "DROP SEQUENCE answers_lost;
                     DROP FUNCTION {function};
                     ALTER FUNCTION {function}_answered RENAME TO {function}"
                ))
                .expect("the function is its own again");
            then(&mut client);
        }
        Ok(client)
    })
}

fn connected(url: &str) -> Result<postgres::Client, String> {
    postgres::Client::connect(url, postgres::NoTls).map_err(|failed| failed.to_string())
}
