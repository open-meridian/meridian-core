//! A member's probe of every path it needs (step 3b; spec/a-deployment-
//! scales-out-and-fails-over-by-configuration section 10; plan 5i; ruling
//! 1051): what `meridian status` and `meridian doctor` read, run in the pod
//! as `meridian-<component> probe`, and what CI's failover tests time a
//! takeover by.
//!
//! One JSON object on stdout, never a credential: each path's address as
//! `host:port` only, whether it answered and in how long, and why not.
//! - `member`: this member's mode, lag and partitions, as it wrote them
//!   beside its readiness (`member.json`), and whether it is ready.
//! - `paths`: the broker, the database (with its `data_checksums` and
//!   `full_page_writes`, which integrity at rest needs on, whether it is a
//!   primary, and where it archives its WAL, the archiver's last segment
//!   and whether it is failing), and the API server where the member holds
//!   a lease.
//! - `partitions` (the lake and the book; step 3d, approved 2026-11-15):
//!   each partition the member's database names, the writer group that
//!   owns it, the database that group writes to, and for the book how many
//!   accounts it holds -- `[{partition, group, database, accounts}]`. What
//!   `meridian partition` and `meridian account move` read before a move;
//!   group 0's writer holds the store's control assignments, so its probe
//!   is the one read.
//! - `answers`: the component's change log asked on the bus, as a follower
//!   asks it -- answered by whichever member writes -- with the epoch and
//!   head it answered.
//!
//! Exit 0 when every path answers and the component does; 1 otherwise.

use std::net::ToSocketAddrs;
use std::time::{Duration, Instant};

use prost::Message as _;
use serde_json::{json, Value};

use crate::var;

/// How long each path is given.
const WITHIN: Duration = Duration::from_secs(2);

/// What a probe names a component's paths by.
pub struct Paths {
    pub component: &'static str,
    /// The change log's domain the component answers on, if it keeps one.
    pub domain: Option<&'static str>,
    /// The variable its database's URL is in, if it has one.
    pub database: Option<&'static str>,
    /// The prefix its record's tables are kept under, whose last scrub and
    /// integrity findings the probe reports (step 3b); none for a component
    /// with no record.
    pub record: Option<&'static str>,
}

/// `host:port` of a URL, nothing else of it: never a user or a password.
/// A database given in libpq's key=value form is read for its `host` (or
/// `hostaddr`) and `port` alone, and one naming neither is said in a fixed
/// phrase, never as the string it was given in.
pub fn address_of(url: &str, default_port: u16) -> Option<String> {
    if !url.contains("://") && url.contains('=') {
        return Some(key_value_address(url, default_port));
    }
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let rest = rest.rsplit_once('@').map_or(rest, |(_, host)| host);
    let host_port = rest.split(['/', '?', ',']).next()?.trim();
    if host_port.is_empty() {
        return None;
    }
    if host_port.starts_with('[') {
        return Some(host_port.to_string());
    }
    match host_port.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) && !port.is_empty() => {
            Some(format!("{host}:{port}"))
        }
        _ => Some(format!("{host_port}:{default_port}")),
    }
}

/// [`address_of`] for libpq's key=value form: the first host and port.
fn key_value_address(given: &str, default_port: u16) -> String {
    let joined = given
        .split('=')
        .map(str::trim)
        .collect::<Vec<_>>()
        .join("=");
    let value = |key: &str| {
        joined
            .split_whitespace()
            .find_map(|pair| pair.strip_prefix(key)?.strip_prefix('='))
            .map(|value| {
                value
                    .trim_matches('\'')
                    .split(',')
                    .next()
                    .unwrap_or("")
                    .to_string()
            })
            .filter(|value| !value.is_empty())
    };
    match value("host").or_else(|| value("hostaddr")) {
        Some(host) => {
            let port = value("port").unwrap_or_else(|| default_port.to_string());
            format!("{host}:{port}")
        }
        None => "an address in a form the probe cannot read".into(),
    }
}

/// `work`'s answer, or `None` where it took longer than `within`. The work
/// is left running on a thread of its own, never waited for: the probe
/// answers in its bound and exits.
fn within<T, F>(within: Duration, work: F) -> Option<T>
where
    T: Send + 'static,
    F: FnOnce() -> T + Send + 'static,
{
    let (said, heard) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = said.send(work());
    });
    heard.recv_timeout(within).ok()
}

/// `address` resolved within [`WITHIN`]. The system's resolver is never
/// waited on past it: with the cluster's DNS gone (CI 42300989974: the one
/// CoreDNS was on the node stopped), a name's lookup is retried for tens of
/// seconds, and a probe that waited would answer nothing at all -- not even
/// the member's own mode, which it reads from a file.
fn resolved(address: &str) -> Result<std::net::SocketAddr, String> {
    let asked = address.to_string();
    match within(WITHIN, move || {
        asked.to_socket_addrs().map(|mut addrs| addrs.next())
    }) {
        None => Err(format!(
            "{address} did not resolve within {} s: is the cluster's DNS answering?",
            WITHIN.as_secs()
        )),
        Some(Err(failed)) => Err(format!("{address} did not resolve: {failed}")),
        Some(Ok(None)) => Err(format!("{address} resolved to nothing")),
        Some(Ok(Some(socket))) => Ok(socket),
    }
}

/// Reach `address` by TCP within [`WITHIN`], its name resolved within it.
fn reach(path: &str, address: &str) -> Value {
    let started = Instant::now();
    let reached = resolved(address).and_then(|socket| {
        std::net::TcpStream::connect_timeout(&socket, WITHIN).map_err(|failed| {
            format!(
                "{address} did not answer within {} s: {failed}",
                WITHIN.as_secs()
            )
        })
    });
    let ms = started.elapsed().as_millis() as u64;
    match reached {
        Ok(_) => json!({ "path": path, "address": address, "ok": true, "ms": ms }),
        Err(why) => json!({ "path": path, "address": address, "ok": false, "ms": ms, "why": why }),
    }
}

/// The database reached, and what integrity at rest asks of it.
fn database(url: &str, record: Option<&str>) -> Value {
    let Some(address) = address_of(url, 5432) else {
        return json!({ "path": "database", "ok": false, "why": "no database address is set" });
    };
    let mut found = reach("database", &address);
    if found["ok"] != json!(true) {
        return found;
    }
    let started = Instant::now();
    let config: postgres::Config = match url.parse() {
        Ok(config) => config,
        Err(failed) => {
            found["ok"] = json!(false);
            found["why"] = json!(format!("the database's URL did not read: {failed}"));
            return found;
        }
    };
    // A session, and what it is asked, never waited on past twice the
    // bound: a primary being replaced can take a connection and not answer.
    let record = record.map(str::to_string);
    let named = meridian_changes::tls::names_ssl_mode(url);
    let session = within(WITHIN * 2, move || {
        session(config, named, record.as_deref())
    });
    match session {
        Some(Ok(said)) => {
            for (key, value) in said {
                found[key] = value;
            }
            found["ms"] = json!(started.elapsed().as_millis() as u64);
        }
        Some(Err(failed)) => {
            found["ok"] = json!(false);
            found["why"] = json!(format!("{address} refused a session: {failed}"));
        }
        None => {
            found["ok"] = json!(false);
            found["why"] = json!(format!(
                "{address} did not answer a session within {} s",
                (WITHIN * 2).as_secs()
            ));
        }
    }
    found
}

/// One session's answers: the settings integrity at rest needs, whether it
/// is a primary, and the record's last scrub and findings.
fn session(
    mut config: postgres::Config,
    named: bool,
    record: Option<&str>,
) -> Result<Vec<(&'static str, Value)>, String> {
    config.connect_timeout(WITHIN);
    // Over TLS where the deployment's internal TLS is on (ruling 1084).
    let (config, tls) = meridian_changes::tls::secured(config, named)
        .map_err(|failed| format!("the database's TLS: {failed}"))?;
    let mut client = config.connect(tls).map_err(|failed| {
        failed
            .as_db_error()
            .map_or(failed.to_string(), |e| e.message().to_string())
    })?;
    let mut setting = |name: &str| {
        client
            .query_one(&format!("SHOW {name}"), &[])
            .map(|row| row.get::<_, String>(0))
            .unwrap_or_default()
    };
    let mut said = vec![
        ("data_checksums", json!(setting("data_checksums"))),
        ("full_page_writes", json!(setting("full_page_writes"))),
    ];
    let archiving = setting("archive_mode");
    said.push((
        "primary",
        json!(client
            .query_one("SELECT NOT pg_is_in_recovery()", &[])
            .map(|row| row.get::<_, bool>(0))
            .unwrap_or(false)),
    ));
    // The WAL archive (backup.walArchive), where the database keeps one:
    // when it last archived, and whether it is failing now -- the newest
    // point a restore into a new cluster reaches is no later than that.
    if archiving == "on" {
        said.push(("archive", archived(&mut client)));
    }
    // Its record's last scrub and findings, where it keeps them.
    if let Some(prefix) = record {
        let now_ns = meridian_clock::Clock::now_ns(&*crate::clock());
        if let Ok(found) = meridian_changes::integrity::last(&mut client, prefix, now_ns) {
            said.push(("integrity", found));
        }
    }
    // The lake's and the book's partitions, as this database names them.
    if let Some(found) = record.and_then(|prefix| partitions_read(&mut client, prefix)) {
        said.push(("partitions", found));
    }
    Ok(said)
}

/// The record's last scrub across a store's databases, database 0 first
/// (step 3d; `lake.databases`, `bor.databases`), each scrubbed by its own
/// loop and its run kept in that database: database 0's, with the oldest
/// "not complete since" of all of them in its place, and, with several,
/// `not_complete_database` naming the database it is in (review finding
/// F7). Each read at once, in a session of its own; none where database 0
/// cannot be.
#[doc(hidden)]
pub fn integrity_across(urls: &[String], record: &str) -> Option<Value> {
    integrity_and_unread(urls, record).0
}

/// [`integrity_across`], and why each database past the first that did
/// not answer a session did not, as the database path says it of the
/// first (fold-in of review finding F7): one that is not read is said,
/// never passed over.
#[doc(hidden)]
pub fn integrity_and_unread(urls: &[String], record: &str) -> (Option<Value>, Vec<String>) {
    let read: Vec<Result<Option<Value>, String>> = std::thread::scope(|scope| {
        let reading: Vec<_> = urls
            .iter()
            .map(|url| scope.spawn(move || last_scrub(url, record)))
            .collect();
        reading
            .into_iter()
            // A reader that stopped before it answered has not read its
            // database: said as unread, never passed over as answered.
            .map(|thread| {
                thread
                    .join()
                    .unwrap_or_else(|_| Err("its reader stopped before it answered".into()))
            })
            .collect()
    });
    let unread = read
        .iter()
        .enumerate()
        .skip(1)
        .filter_map(|(d, said)| {
            said.as_ref()
                .err()
                .map(|why| format!("database {d}: {why}"))
        })
        .collect();
    let Some(Ok(Some(mut said))) = read.first().cloned() else {
        return (None, unread);
    };
    if urls.len() > 1 {
        let oldest = read
            .iter()
            .enumerate()
            .filter_map(|(d, said)| {
                Some((
                    d,
                    said.as_ref().ok()?.as_ref()?["not_complete_since_ns"].as_i64()?,
                ))
            })
            .min_by_key(|(_, since)| *since);
        said["not_complete_since_ns"] = json!(oldest.map(|(_, since)| since));
        said["not_complete_database"] = json!(oldest.map(|(d, _)| d));
    }
    (Some(said), unread)
}

/// A store's databases past the first (step 3d): the integrity its
/// database path says, as [`integrity_across`] reads every one of them.
fn across_databases(found: &mut Value, store: &str, url: &str, record: &str) {
    let Ok(databases) = meridian_changes::databases::Databases::from_env(store, url) else {
        return;
    };
    if !databases.several() || found.get("integrity").is_none() {
        return;
    }
    let (said, unread) = integrity_and_unread(databases.urls(), record);
    if let Some(said) = said {
        found["integrity"] = said;
    }
    if !unread.is_empty() {
        found["ok"] = json!(false);
        found["why"] = json!(unread.join("; "));
    }
}

/// The record's last scrub in the database at `url`, read in a session of
/// its own within twice [`WITHIN`]: none where the database answers and
/// does not say, and why not, by its address alone, where it does not
/// answer a session -- as the database path says it.
fn last_scrub(url: &str, record: &str) -> Result<Option<Value>, String> {
    let address = address_of(url, 5432).unwrap_or_else(|| "its address".into());
    let (url, record) = (url.to_string(), record.to_string());
    let read = within(WITHIN * 2, move || {
        let mut config: postgres::Config = url
            .parse()
            .map_err(|failed| format!("its URL did not read: {failed}"))?;
        config.connect_timeout(WITHIN);
        let named = meridian_changes::tls::names_ssl_mode(&url);
        let (config, tls) = meridian_changes::tls::secured(config, named)
            .map_err(|failed| format!("its TLS: {failed}"))?;
        let mut client = config.connect(tls).map_err(|failed| {
            failed
                .as_db_error()
                .map_or(failed.to_string(), |e| e.message().to_string())
        })?;
        let now_ns = meridian_clock::Clock::now_ns(&*crate::clock());
        Ok::<_, String>(meridian_changes::integrity::last(&mut client, &record, now_ns).ok())
    });
    match read {
        Some(Ok(said)) => Ok(said),
        Some(Err(failed)) => Err(format!("{address} refused a session: {failed}")),
        None => Err(format!(
            "{address} did not answer a session within {} s",
            (WITHIN * 2).as_secs()
        )),
    }
}

/// How long the read of a member's partitions may take, within the
/// database path's own bound.
const PARTITIONS_WITHIN: Duration = Duration::from_secs(1);

/// Each partition `record`'s database names with the writer group it names
/// for it and, for the book, its accounts: none for a store that is neither
/// the lake nor the book, or whose database does not yet say.
#[doc(hidden)]
pub fn partitions_read(client: &mut postgres::Client, record: &str) -> Option<Value> {
    let (store, sql) = match record {
        "lake" => (
            "lake",
            "SELECT dataset, writer_group, NULL::bigint FROM lake_partition ORDER BY dataset",
        ),
        "book" => (
            "bor",
            "SELECT h.partition, h.writer_group, \
                    (SELECT count(*) FROM book_account a WHERE a.partition = h.partition) \
               FROM book_partition_head h ORDER BY h.partition",
        ),
        _ => return None,
    };
    // Inside the database path's bound, and given a second of its own: a
    // count over a large book that ran the bound out would have a healthy
    // database read as not answering (review finding 13). Past it the
    // probe says no partitions, and the session's own bound is as it was.
    client
        .batch_execute(&format!(
            "SET statement_timeout = {}",
            PARTITIONS_WITHIN.as_millis()
        ))
        .ok()?;
    let rows = client.query(sql, &[]);
    let _ = client.batch_execute("RESET statement_timeout");
    let rows = rows.ok()?;
    let whole = |name: &str, default: u32| {
        var(name)
            .and_then(|said| said.trim().parse::<u32>().ok())
            .unwrap_or(default)
    };
    let groups = whole(meridian_changes::groups::COUNT_VAR, 1);
    let databases = whole(&meridian_changes::databases::count_var(store), 1);
    let named: Vec<(String, Option<u32>, Option<u64>)> = rows
        .iter()
        .map(|row| {
            (
                row.get::<_, String>(0),
                row.get::<_, Option<i32>>(1).map(|group| group as u32),
                row.get::<_, Option<i64>>(2).map(|accounts| accounts as u64),
            )
        })
        .collect();
    Some(partitions(&named, groups, databases))
}

/// The probe's `partitions`: each partition's writer group -- the one its
/// database names, else its owner by the store's count of groups -- the
/// database that group writes to, and its accounts where it holds any (the
/// book's; the book's `control` holds none, and says none).
fn partitions(named: &[(String, Option<u32>, Option<u64>)], groups: u32, databases: u32) -> Value {
    Value::Array(
        named
            .iter()
            .map(|(partition, group, accounts)| {
                let group =
                    group.unwrap_or_else(|| meridian_changes::groups::owner(partition, groups));
                let mut said = json!({
                    "partition": partition,
                    "group": group,
                    "database": meridian_changes::databases::of_group(group, databases),
                });
                if let Some(accounts) = accounts.filter(|_| partition != meridian_changes::CONTROL)
                {
                    said["accounts"] = json!(accounts);
                }
                said
            })
            .collect(),
    )
}

/// The archiver's own account (`pg_stat_archiver`): its last segment
/// archived, how long ago, and whether its newest attempt failed. Times in
/// UTC; nothing of a segment's content.
fn archived(client: &mut postgres::Client) -> Value {
    let asked = client.query_one(
        "SELECT coalesce(to_char(last_archived_time AT TIME ZONE 'UTC', \
         'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), ''), \
         coalesce(extract(epoch FROM now() - last_archived_time)::bigint, -1), \
         failed_count, \
         coalesce(last_failed_time > coalesce(last_archived_time, '-infinity'), false) \
         FROM pg_stat_archiver",
        &[],
    );
    match asked {
        Ok(row) => {
            let at: String = row.get(0);
            let ago: i64 = row.get(1);
            json!({
                "last_archived_at": at,
                "seconds_since": (ago >= 0).then_some(ago),
                "failed": row.get::<_, i64>(2),
                "failing": row.get::<_, bool>(3),
            })
        }
        Err(failed) => json!({ "why": failed.to_string() }),
    }
}

/// Ask the component's change log on the bus, as a follower asks it:
/// sent as `component`, the sender its grant names (M5 4.1, 4.3).
async fn answers(domain: &str, component: &str) -> Value {
    let topic = meridian_changes::read_changes_topic(domain);
    let Some(url) = var("MERIDIAN_BROKER_URL") else {
        return json!({ "topic": topic, "ok": false, "why": "no broker is set" });
    };
    let started = Instant::now();
    let backend = match tokio::time::timeout(WITHIN, meridian_bus::NatsBackend::connect(&url)).await
    {
        Ok(Ok(backend)) => backend,
        Ok(Err(failed)) => {
            return json!({ "topic": topic, "ok": false, "why": format!("the broker refused: {failed}") })
        }
        Err(_) => {
            return json!({ "topic": topic, "ok": false, "why": "the broker did not answer within 2 s" })
        }
    };
    let bus = match asking_bus(std::sync::Arc::new(backend), component) {
        Ok(bus) => bus,
        Err(why) => return json!({ "topic": topic, "ok": false, "why": why }),
    };
    let asked = meridian_changes::ReadChangesRequest {
        partition: meridian_changes::CONTROL.to_string(),
        after_sequence: i64::MAX as u64,
        page_size: 1,
    };
    match bus
        .call(
            &topic,
            "meridian.v1.ReadChangesRequest",
            asked.encode_to_vec(),
            None,
            Some(WITHIN),
        )
        .await
    {
        Ok((_, body)) => {
            let reply =
                meridian_changes::ReadChangesReply::decode(body.as_slice()).unwrap_or_default();
            json!({ "topic": topic, "ok": true, "ms": started.elapsed().as_millis() as u64,
                    "epoch": reply.epoch, "head": reply.head })
        }
        Err(failed) => {
            json!({ "topic": topic, "ok": false, "ms": started.elapsed().as_millis() as u64,
                               "why": failed.to_string() })
        }
    }
}

/// The bus the probe asks on, over `backend`: sending as `component`, as
/// the component's own bus does. The URL's user is the runtime's shared
/// one for four of them, and holds no request grant under its own name. Its
/// envelope names the component's own instance too: a store refuses one
/// naming any other (M5 3.4, step 2).
fn asking_bus(
    backend: std::sync::Arc<dyn meridian_bus::Backend>,
    component: &str,
) -> Result<meridian_bus::Bus, String> {
    let probing = var("MERIDIAN_INSTANCE_ID").unwrap_or_else(|| component.to_string());
    let bus = meridian_bus::Bus::single(&probing, backend, crate::clock());
    bus.send_as(component)?;
    Ok(bus)
}

/// What this member wrote of itself beside its readiness.
fn member() -> Value {
    let Some(ready) = var("MERIDIAN_READY_FILE").map(std::path::PathBuf::from) else {
        return json!({});
    };
    let mut said: Value = ready
        .parent()
        .and_then(|dir| std::fs::read_to_string(dir.join("member.json")).ok())
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_else(|| json!({}));
    said["ready"] = json!(ready.exists());
    said
}

/// Probe every path, print what was found, and answer whether all held.
pub fn run(paths: &Paths) -> Result<(), String> {
    let mut found = Vec::new();
    if let Some(url) = var("MERIDIAN_BROKER_URL") {
        if let Some(address) = address_of(&url, 4222) {
            found.push(reach("broker", &address));
        }
    }
    if let Some(url) = paths.database.and_then(var) {
        let mut path = database(&url, paths.record);
        if let Some(record) = paths.record {
            across_databases(&mut path, paths.component, &url, record);
        }
        found.push(path);
    }
    if var("MERIDIAN_LEASE_NAME").is_some() {
        if let Some(host) = var("KUBERNETES_SERVICE_HOST") {
            let port = var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|| "443".into());
            let address = if host.contains(':') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            };
            found.push(reach("api-server", &address));
        }
    }
    let answered = match paths.domain {
        Some(domain) => {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|failed| failed.to_string())?;
            let answered = runtime.block_on(answers(domain, paths.component));
            // Never waiting on a lookup the broker's client left running
            // on the blocking pool: the answer is in, within its bound.
            runtime.shutdown_background();
            Some(answered)
        }
        None => None,
    };
    let held = found.iter().all(|path| path["ok"] == json!(true))
        && answered.as_ref().is_none_or(|a| a["ok"] == json!(true));
    // The store's partitions, read with the database's session, said at
    // the top: about the store, not the path.
    let partitions = found
        .iter_mut()
        .find_map(|path| path.as_object_mut()?.remove("partitions"));
    let mut said = json!({
        "component": paths.component,
        "member": member(),
        "paths": found,
        "answers": answered,
        "ok": held,
    });
    if let Some(partitions) = partitions {
        said["partitions"] = partitions;
    }
    println!("{said}");
    if held {
        Ok(())
    } else {
        Err(format!(
            "{}: a path it needs did not answer",
            paths.component
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn work_past_its_bound_is_not_waited_for() {
        let started = Instant::now();
        let said = within(Duration::from_millis(50), || {
            std::thread::sleep(Duration::from_secs(5));
            1
        });
        assert_eq!(said, None);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(within(Duration::from_secs(1), || 2), Some(2));
    }

    #[test]
    fn a_name_that_does_not_resolve_says_so_in_its_bound() {
        let started = Instant::now();
        let said = reach("broker", "no-such-name.invalid:4222");
        assert_eq!(said["ok"], json!(false));
        assert!(said["why"]
            .as_str()
            .unwrap()
            .contains("no-such-name.invalid:4222"));
        assert!(started.elapsed() <= WITHIN + Duration::from_millis(500));
    }

    /// Step 3d (approved 2026-11-15): the probe's `partitions`.
    #[test]
    fn each_partition_says_its_group_its_groups_database_and_the_books_accounts() {
        // The book over two groups and two databases: P1 named group 1's,
        // P0 unnamed and so its owner's by the count; control holds no
        // account.
        let owner = meridian_changes::groups::owner("P0", 2);
        let said = partitions(
            &[
                ("P0".into(), None, Some(12)),
                ("P1".into(), Some(1), Some(3)),
                ("control".into(), Some(0), Some(0)),
            ],
            2,
            2,
        );
        assert_eq!(
            said,
            json!([
                {"partition": "P0", "group": owner, "database": owner, "accounts": 12},
                {"partition": "P1", "group": 1, "database": 1, "accounts": 3},
                {"partition": "control", "group": 0, "database": 0},
            ])
        );
        // The lake: ranges and datasets, no accounts; three groups on two
        // databases, group 2 writing to database 0.
        let said = partitions(
            &[
                ("feed:prices/0000-7fff".into(), Some(2), None),
                ("feed:prices/8000-ffff".into(), Some(1), None),
            ],
            3,
            2,
        );
        assert_eq!(
            said,
            json!([
                {"partition": "feed:prices/0000-7fff", "group": 2, "database": 0},
                {"partition": "feed:prices/8000-ffff", "group": 1, "database": 1},
            ])
        );
        // One group, one database: everything group 0's, database 0.
        assert_eq!(
            partitions(&[("P0".into(), None, Some(1))], 1, 1),
            json!([{"partition": "P0", "group": 0, "database": 0, "accounts": 1}])
        );
    }

    /// A backend that remembers whom its bus sends as.
    #[derive(Default)]
    struct SentAs(std::sync::Mutex<Vec<String>>);

    impl meridian_bus::Backend for SentAs {
        fn publish(
            &self,
            _: &str,
            _: meridian_bus::Envelope,
        ) -> Result<u64, meridian_bus::BusError> {
            Ok(0)
        }
        fn subscribe(&self, pattern: &str) -> meridian_bus::Subscription {
            meridian_bus::MemoryBackend::new().subscribe(pattern)
        }
        fn subscribe_shared(&self, pattern: &str, _: &str) -> meridian_bus::Subscription {
            self.subscribe(pattern)
        }
        fn dropped(&self) -> u64 {
            0
        }
        fn send_as(&self, sender: &str) {
            self.0.lock().unwrap().push(sender.to_string());
        }
    }

    /// Review b2-part2a F1: the probe asks its change log as the component,
    /// the sender its grant names, never as the credential's user: the
    /// runtime's four share one credential and send as their own names.
    #[test]
    fn the_probe_asks_as_its_component() {
        for component in ["lake", "bor", "street", "conductor", "instrument"] {
            let backend = std::sync::Arc::new(SentAs::default());
            let bus = asking_bus(backend.clone(), component).unwrap();
            assert_eq!(bus.instance_id(), component);
            assert_eq!(*backend.0.lock().unwrap(), vec![component.to_string()]);
        }
    }

    #[test]
    fn an_address_never_carries_a_credential() {
        assert_eq!(
            address_of("nats://lake:s3cret@broker.ns.svc:4222", 4222).as_deref(),
            Some("broker.ns.svc:4222")
        );
        assert_eq!(
            address_of("postgres://app:pw@db:5432/meridian?sslmode=disable", 5432).as_deref(),
            Some("db:5432")
        );
        assert_eq!(
            address_of("postgres://app@db/meridian", 5432).as_deref(),
            Some("db:5432")
        );
        assert_eq!(
            address_of("nats://a:b@n1:4222,nats://n2:4222", 4222).as_deref(),
            Some("n1:4222")
        );
        assert_eq!(address_of("", 1), None);
    }

    /// A database given in libpq's key=value form: its address alone, and a
    /// store's database past the first in that form that is not read is
    /// said without its password or the string it was given in.
    #[test]
    fn a_key_value_address_carries_neither_its_password_nor_its_string() {
        let given = "host=127.0.0.1 port=1 user=app password=s3cret dbname=meridian";
        assert_eq!(address_of(given, 5432).as_deref(), Some("127.0.0.1:1"));
        let (_, unread) = integrity_and_unread(&[given.to_string(), given.to_string()], "lake");
        let why = unread.join("; ");
        assert!(why.starts_with("database 1: 127.0.0.1:1 "), "{why}");
        assert!(!why.contains("s3cret"), "{why}");
        assert!(!why.contains(given), "{why}");
        assert!(!why.contains("user=app"), "{why}");
    }
}
