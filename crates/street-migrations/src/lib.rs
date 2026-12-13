//! The street store's schema migrations, as data: each one's version, name and
//! SQL, in order. Its own crate, so a binary that lists them -- the upgrade
//! preflight -- links no store; meridian-street's `migrations` applies them.

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
}

/// In order, and never reordered or edited after release: the record of what
/// ran names a version, and editing one makes that record a lie.
///
/// Migration 1 was renamed from `ledger` to `street` on 2026-09-20, which
/// breaks that rule on purpose and exactly once. The rule protects databases
/// that have already run a migration: their `schema_migration` holds the old
/// name and nothing here can reach in and change it. On 2026-09-20 one
/// database had run it, ours, and rebuilding it cost a `DROP SCHEMA` and a
/// `migrate`. Ruled by the product owner: cheaper to correct the name than to
/// carry a wrong one into every deployment that follows.
///
/// From here the rule holds without the exception, because the next database
/// to run this is one we cannot reach.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "street",
        sql: include_str!("../migrations/0001_street.sql"),
    },
    Migration {
        version: 2,
        name: "custodial_position_and_completion",
        sql: include_str!("../migrations/0002_custodial_position_and_completion.sql"),
    },
    Migration {
        version: 3,
        name: "numbers_carry_their_own_scale",
        sql: include_str!("../migrations/0003_numbers_carry_their_own_scale.sql"),
    },
    Migration {
        version: 4,
        name: "the_account_side",
        sql: include_str!("../migrations/0004_the_account_side.sql"),
    },
    Migration {
        version: 5,
        name: "every_change_numbered",
        sql: include_str!("../migrations/0005_every_change_numbered.sql"),
    },
    Migration {
        version: 6,
        name: "what_cannot_move",
        sql: include_str!("../migrations/0006_what_cannot_move.sql"),
    },
    Migration {
        version: 7,
        name: "the_edge_keeps_its_own",
        sql: include_str!("../migrations/0007_the_edge_keeps_its_own.sql"),
    },
    Migration {
        version: 8,
        name: "the_custodians_activity",
        sql: include_str!("../migrations/0008_the_custodians_activity.sql"),
    },
    Migration {
        version: 9,
        name: "the_gap_before_the_street_listened",
        sql: include_str!("../migrations/0009_the_gap_before_the_street_listened.sql"),
    },
    Migration {
        version: 10,
        name: "an_activity_re_resolved",
        sql: include_str!("../migrations/0010_an_activity_re_resolved.sql"),
    },
    Migration {
        version: 11,
        name: "money_names_its_instrument",
        sql: include_str!("../migrations/0011_money_names_its_instrument.sql"),
    },
    Migration {
        version: 12,
        name: "a_computed_date_keeps_its_basis",
        sql: include_str!("../migrations/0012_a_computed_date_keeps_its_basis.sql"),
    },
    Migration {
        version: 13,
        name: "change_log",
        sql: include_str!("../migrations/0013_change_log.sql"),
    },
    Migration {
        version: 14,
        name: "writer_took_over",
        sql: include_str!("../migrations/0014_writer_took_over.sql"),
    },
    // Each takeover a token's (M2 3.1, 2.4, 6.4; review-b1-pr2 A-F1).
    Migration {
        version: 15,
        name: "takeover_token",
        sql: include_str!("../migrations/0015_takeover_token.sql"),
    },
];
