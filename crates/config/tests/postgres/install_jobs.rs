//! A single install's job and records in Postgres (v32 item 20, migration
//! 37): the row and its began record in one commit, the failed record and
//! the row's clearing in one commit, and a deposed writer's job committing
//! nothing, so the new writer finds the row and carries the job on.

use super::*;
use meridian_config::install_jobs::{
    InstallJobs, PluginInstallChange, PluginInstallChangeKind, PluginInstallJob,
};

fn job(version: &str) -> (PluginInstallJob, PluginInstallChange) {
    let by = Author {
        by: "local|ada".into(),
        note: "a test".into(),
        ..Default::default()
    };
    (
        PluginInstallJob {
            listing: "open-meridian/snaptrade".into(),
            version: version.into(),
            registry: "community".into(),
            pack: String::new(),
            envelope: Default::default(),
            note: "a test".into(),
            started_at_ns: 7,
            finished_at_ns: 0,
            reason: String::new(),
        },
        PluginInstallChange {
            kind: PluginInstallChangeKind::Began,
            listing: "open-meridian/snaptrade".into(),
            version: version.into(),
            registry: "community".into(),
            pack: String::new(),
            by,
            reason: String::new(),
            at_ns: 7,
        },
    )
}

#[test]
fn an_install_job_is_kept_with_its_began_record_and_its_failure_in_one_commit() {
    let (_url, store) = store_at("install_job");
    let (row, began) = job("1.4.0");
    assert!(store.begin_plugin_install(&row, &began).unwrap());
    assert!(
        !store.begin_plugin_install(&row, &began).unwrap(),
        "one row a listing and version"
    );
    assert_eq!(
        store.plugin_install_jobs().unwrap(),
        std::slice::from_ref(&row)
    );
    let failed = PluginInstallChange {
        kind: PluginInstallChangeKind::Failed,
        reason: "the copy: 503".into(),
        at_ns: 9,
        ..began.clone()
    };
    store.fail_plugin_install(&failed).unwrap();
    assert_eq!(
        store.plugin_install_jobs().unwrap(),
        [PluginInstallJob {
            finished_at_ns: 9,
            reason: "the copy: 503".into(),
            ..row.clone()
        }],
        "the last failed install, kept"
    );
    assert_eq!(
        store.plugin_install_changes("").unwrap(),
        [began.clone(), failed],
        "began, then failed"
    );
    // Asked again, the failed row is replaced by the new job.
    assert!(store.begin_plugin_install(&row, &began).unwrap());
    assert_eq!(
        store.plugin_install_jobs().unwrap(),
        std::slice::from_ref(&row)
    );
    store
        .end_plugin_install(&row.listing, &row.version, None)
        .unwrap();
    let (row, began) = job("1.5.0");
    assert!(store.begin_plugin_install(&row, &began).unwrap());
    // Ended because the version was found recorded: its own record, in the
    // commit that clears the row (review-d4-pr1 F10).
    let found = PluginInstallChange {
        kind: PluginInstallChangeKind::FoundInstalled,
        reason: "found installed, recorded by local|bob".into(),
        at_ns: 11,
        ..began.clone()
    };
    store
        .end_plugin_install(&row.listing, &row.version, Some(&found))
        .unwrap();
    assert!(store.plugin_install_jobs().unwrap().is_empty());
    assert_eq!(
        store.plugin_install_changes("").unwrap().last(),
        Some(&found),
        "the found-installed record kept"
    );
}

#[test]
fn a_deposed_writer_s_install_job_commits_nothing_and_the_new_writer_finds_it() {
    let (url, writer) = store_at("install_job_fenced");
    assert_eq!(writer.adopt().unwrap(), 1);
    let (row, began) = job("1.4.0");
    assert!(writer.begin_plugin_install(&row, &began).unwrap());
    let standby = PostgresStore::connect(&url, 1).unwrap();
    assert_eq!(
        standby
            .take_over(&meridian_changes::TookOver::unnamed("a test"))
            .unwrap(),
        2
    );
    let failed = PluginInstallChange {
        kind: PluginInstallChangeKind::Failed,
        reason: "the copy: 503".into(),
        at_ns: 9,
        ..began.clone()
    };
    let mut wrong = Vec::new();
    for (what, refused) in [
        ("fail", writer.fail_plugin_install(&failed).err()),
        (
            "end",
            writer
                .end_plugin_install(&row.listing, &row.version, None)
                .err(),
        ),
        (
            "begin",
            writer
                .begin_plugin_install(&job("1.5.0").0, &job("1.5.0").1)
                .err(),
        ),
    ] {
        match refused {
            None => wrong.push(format!("{what}: a deposed writer's write was kept")),
            Some(refused) if !refused.to_string().contains(meridian_changes::FENCED) => {
                wrong.push(format!("{what}: {refused}"))
            }
            Some(_) => {}
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    assert_eq!(
        standby.plugin_install_jobs().unwrap(),
        [row],
        "the new writer finds the job to carry on"
    );
    assert_eq!(standby.plugin_install_changes("").unwrap(), [began]);
}

#[test]
fn a_pack_job_is_kept_with_the_bound_it_began_with() {
    // review-d4-pr1 F4: a restart holds a pack's job to the bound it
    // began with, so the bound is kept with the job.
    let (_url, store) = store_at("pack_job_bound");
    let job = meridian_config::store::PackJob {
        pack: "open-meridian/brokerage".into(),
        held: Default::default(),
        members: Vec::new(),
        envelope: Default::default(),
        note: "a test".into(),
        began_at_ns: 7,
        bound_ns: 600_000_000_000,
    };
    store.put_pack_job(&job).unwrap();
    assert_eq!(store.pack_jobs().unwrap(), std::slice::from_ref(&job));
    store.end_pack_job(&job.pack).unwrap();
    assert!(store.pack_jobs().unwrap().is_empty());
}
