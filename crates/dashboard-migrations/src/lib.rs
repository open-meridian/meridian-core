//! The dashboard's schema migrations, as data: each one's version, name and
//! SQL, in order. Its own crate, so a binary that lists them -- the upgrade
//! preflight -- links no part of the dashboard; meridian-dashboard-sign-in's
//! `database` applies them, with the records each owes the past.

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
}

/// In order, and never reordered or edited after release: the record of what
/// ran names a version, and editing one makes that record a lie.
///
/// The first predates the history table, which is why it -- and every one
/// after it -- is written to be run again harmlessly: a database made by a
/// release before the history existed has the accounts table and no record
/// of it, and is brought up to date by running everything once.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "local_account",
        sql: include_str!("../migrations/0001_local_account.sql"),
    },
    Migration {
        version: 2,
        name: "terminal_session",
        sql: include_str!("../migrations/0002_terminal_session.sql"),
    },
    Migration {
        version: 3,
        name: "delegation",
        sql: include_str!("../migrations/0003_delegation.sql"),
    },
    Migration {
        version: 4,
        name: "tool_call",
        sql: include_str!("../migrations/0004_tool_call.sql"),
    },
    Migration {
        version: 5,
        name: "ticket",
        sql: include_str!("../migrations/0005_ticket.sql"),
    },
    Migration {
        version: 6,
        name: "terminal_sessions_retired",
        sql: include_str!("../migrations/0006_terminal_sessions_retired.sql"),
    },
    Migration {
        version: 7,
        name: "a_new_tool_asks_again",
        sql: include_str!("../migrations/0007_a_new_tool_asks_again.sql"),
    },
    Migration {
        version: 8,
        name: "an_agents_prepared_change",
        sql: include_str!("../migrations/0008_an_agents_prepared_change.sql"),
    },
    Migration {
        version: 9,
        name: "a_service_account",
        sql: include_str!("../migrations/0009_a_service_account.sql"),
    },
    Migration {
        version: 10,
        name: "a_latency_episode",
        sql: include_str!("../migrations/0010_a_latency_episode.sql"),
    },
    Migration {
        version: 11,
        name: "data_use",
        sql: include_str!("../migrations/0011_data_use.sql"),
    },
    Migration {
        version: 12,
        name: "a_browser_session",
        sql: include_str!("../migrations/0012_a_browser_session.sql"),
    },
    Migration {
        version: 13,
        name: "a_plugin_page_session",
        sql: include_str!("../migrations/0013_a_plugin_page_session.sql"),
    },
    Migration {
        version: 14,
        name: "in_flight",
        sql: include_str!("../migrations/0014_in_flight.sql"),
    },
    Migration {
        version: 15,
        name: "the_inbox_in_commit_order",
        sql: include_str!("../migrations/0015_the_inbox_in_commit_order.sql"),
    },
    Migration {
        version: 16,
        name: "each_delegation_change_its_own_record",
        sql: include_str!("../migrations/0016_each_delegation_change_its_own_record.sql"),
    },
    Migration {
        version: 17,
        name: "append_only_records",
        sql: include_str!("../migrations/0017_append_only_records.sql"),
    },
    Migration {
        version: 18,
        name: "a_sessions_own_record",
        sql: include_str!("../migrations/0018_a_sessions_own_record.sql"),
    },
    Migration {
        version: 19,
        name: "an_extension_in_flight",
        sql: include_str!("../migrations/0019_an_extension_in_flight.sql"),
    },
    Migration {
        version: 20,
        name: "the_bounds_a_session_is_counted_by",
        sql: include_str!("../migrations/0020_the_bounds_a_session_is_counted_by.sql"),
    },
    Migration {
        version: 21,
        name: "every_notice_in_the_inbox_sequence",
        sql: include_str!("../migrations/0021_every_notice_in_the_inbox_sequence.sql"),
    },
];
