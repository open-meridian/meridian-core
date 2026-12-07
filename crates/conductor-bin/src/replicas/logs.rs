//! Each store's log's names in [`super::LOGS`], held to the store's own: a
//! captured store's `Spec`, and the lake's, by which a finding is appended
//! to its `control` partition.

use super::{logger, Logger, LOGS};

fn row(prefix: &str) -> &'static super::Log {
    LOGS.iter()
        .find(|log| log.prefix == prefix)
        .unwrap_or_else(|| panic!("no log of prefix {prefix}"))
}

#[test]
fn each_logs_names_are_its_stores_own() {
    for spec in [
        &meridian_config::postgres::CHANGES,
        &meridian_instrument::postgres::CHANGES,
        &meridian_street::postgres::CHANGES,
    ] {
        let log = row(spec.prefix);
        assert_eq!(log.store, spec.component, "{}'s component", spec.prefix);
        assert_eq!(log.head, Some(spec.head), "{}'s head", spec.prefix);
        assert_eq!(
            log.table,
            format!("{}_change", spec.prefix),
            "{}'s log",
            spec.prefix
        );
    }
    let lake = row(meridian_lake::postgres::LOG_PREFIX);
    assert_eq!(lake.store, "lake");
    assert_eq!(lake.head, Some(meridian_lake::postgres::LOG_HEAD));
    assert_eq!(
        row("book").head,
        None,
        "the book's journal keeps no findings in control"
    );
}

/// Each row's findings appended as its log keeps them: the lake's as bytes,
/// the book's not at all, every other store's by its names.
#[test]
fn each_logs_findings_are_appended_as_it_keeps_them() {
    for log in LOGS {
        let wanted = match (log.store, log.head) {
            ("lake", Some(head)) => Logger::Bytes {
                store: "lake",
                prefix: log.prefix,
                head,
            },
            (_, None) => Logger::Unlogged,
            (store, Some(head)) => Logger::Named {
                store,
                prefix: log.prefix,
                head,
            },
        };
        assert_eq!(logger(log), wanted, "{}", log.prefix);
    }
    assert!(matches!(logger(row("lake")), Logger::Bytes { .. }));
    assert_eq!(logger(row("book")), Logger::Unlogged);
    for prefix in ["config", "instrument", "street"] {
        assert!(
            matches!(logger(row(prefix)), Logger::Named { .. }),
            "{prefix}"
        );
    }
}
