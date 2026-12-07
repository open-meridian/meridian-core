//! The namespace's Leases in memory, as the API server keeps them: for the
//! shards' tests, and for a plugin's serving's in the sidecar's binary crate.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use super::lease_name;
use crate::lease::{Leases, Record, Wrote};

/// The namespace's Leases, as the API server keeps them: every write
/// conditional on the version read. `down` answers nothing.
#[derive(Default)]
pub struct Memory {
    pub leases: Mutex<HashMap<String, Record>>,
    pub down: AtomicBool,
    /// When each Lease was last written.
    written: Mutex<HashMap<String, tokio::time::Instant>>,
    /// How many Leases were made: each made one's uid.
    made: std::sync::atomic::AtomicU64,
}

impl Memory {
    fn up(&self) -> Result<(), String> {
        if self.down.load(Ordering::SeqCst) {
            Err("the API server did not answer".into())
        } else {
            Ok(())
        }
    }
    fn wrote(&self, name: &str) {
        self.written
            .lock()
            .unwrap()
            .insert(name.to_string(), tokio::time::Instant::now());
    }
    pub fn written_at(&self, name: &str) -> tokio::time::Instant {
        self.written.lock().unwrap()[name]
    }
    /// A Lease made free, as the launcher or the chart makes each shard's
    /// before its pods start (item 31); one already there is kept.
    pub fn make(&self, name: &str) {
        let mut leases = self.leases.lock().unwrap();
        if leases.contains_key(name) {
            return;
        }
        let uid = format!("{name}@{}", self.made.fetch_add(1, Ordering::SeqCst));
        leases.insert(
            name.to_string(),
            Record {
                holder: String::new(),
                duration_seconds: 0,
                acquire_time: String::new(),
                renew_time: String::new(),
                transitions: 0,
                resource_version: "1".into(),
                uid,
                metadata: serde_json::Value::Null,
            },
        );
        drop(leases);
        self.wrote(name);
    }
    /// The instance's `count` shard Leases, made.
    pub fn make_shards(&self, count: u32) {
        for shard in 0..count.max(1) {
            self.make(&lease_name("feed-1", shard));
        }
    }
    pub fn holder(&self, name: &str) -> String {
        self.leases
            .lock()
            .unwrap()
            .get(name)
            .map(|record| record.holder.clone())
            .unwrap_or_default()
    }
}

impl Leases for Memory {
    async fn get(&self, name: &str) -> Result<Option<Record>, String> {
        self.up()?;
        Ok(self.leases.lock().unwrap().get(name).cloned())
    }
    async fn create(&self, name: &str, record: &Record) -> Result<Wrote, String> {
        self.up()?;
        let mut leases = self.leases.lock().unwrap();
        if leases.contains_key(name) {
            return Ok(Wrote::Conflict);
        }
        let mut record = record.clone();
        record.resource_version = "1".into();
        // The API server's: a Lease made again has another.
        record.uid = format!("{name}@{}", self.made.fetch_add(1, Ordering::SeqCst));
        leases.insert(name.to_string(), record);
        self.wrote(name);
        Ok(Wrote::Done("1".into()))
    }
    async fn update(&self, name: &str, record: &Record) -> Result<Wrote, String> {
        self.up()?;
        let mut leases = self.leases.lock().unwrap();
        let Some(current) = leases.get(name) else {
            return Ok(Wrote::Conflict);
        };
        if current.resource_version != record.resource_version {
            return Ok(Wrote::Conflict);
        }
        let next = (current.resource_version.parse::<u64>().unwrap() + 1).to_string();
        let mut record = record.clone();
        record.resource_version = next.clone();
        record.uid = current.uid.clone();
        leases.insert(name.to_string(), record);
        self.wrote(name);
        Ok(Wrote::Done(next))
    }
}
