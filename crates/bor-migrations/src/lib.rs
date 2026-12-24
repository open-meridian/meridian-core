//! The book of record's schema migrations, as data: each one's version, name and
//! SQL, in order. Its own crate, so a binary that lists them -- the upgrade
//! preflight -- links no store; meridian-bor's `migrations` applies them.

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
}

/// In order, and never reordered or edited after release.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "book",
        sql: include_str!("../migrations/0001_book.sql"),
    },
    Migration {
        version: 2,
        name: "money_names_its_instrument",
        sql: include_str!("../migrations/0002_money_names_its_instrument.sql"),
    },
    Migration {
        version: 3,
        name: "the_order_path",
        sql: include_str!("../migrations/0003_the_order_path.sql"),
    },
    Migration {
        version: 4,
        name: "venue_originated_fills",
        sql: include_str!("../migrations/0004_venue_originated_fills.sql"),
    },
    Migration {
        version: 5,
        name: "booking",
        sql: include_str!("../migrations/0005_booking.sql"),
    },
    Migration {
        version: 6,
        name: "book_snapshots",
        sql: include_str!("../migrations/0006_book_snapshots.sql"),
    },
    Migration {
        version: 7,
        name: "change_log",
        sql: include_str!("../migrations/0007_change_log.sql"),
    },
    Migration {
        version: 8,
        name: "writer_took_over",
        sql: include_str!("../migrations/0008_writer_took_over.sql"),
    },
    // Integrity at rest (step 3b): the journal's chain, its findings and
    // its scrubs.
    Migration {
        version: 9,
        name: "journal_chain",
        sql: include_str!("../migrations/0009_journal_chain.sql"),
    },
    // A new database timeline raises the epoch (contract v30, stage C): the
    // identity the writer last saw.
    Migration {
        version: 10,
        name: "database_identity",
        sql: include_str!("../migrations/0010_database_identity.sql"),
    },
    // An account's placement key (step 3d; section 6.3): what it was placed
    // in its partition by, kept at its creation.
    Migration {
        version: 11,
        name: "placement",
        sql: include_str!("../migrations/0011_placement.sql"),
    },
    // A partition's writer group (step 3d; ruled 2026-11-14): set by a
    // move's switch, and filled with the rendezvous owner at start.
    Migration {
        version: 12,
        name: "writer_group",
        sql: include_str!("../migrations/0012_writer_group.sql"),
    },
    // Each writer group's epoch (step 3d; `book_writer_group` approved
    // 2026-11-14): kept while the group owns no partition.
    Migration {
        version: 13,
        name: "writer_group_epoch",
        sql: include_str!("../migrations/0013_writer_group_epoch.sql"),
    },
    // The records owed to `~control` by a member that does not write it
    // (step 3d; `book_control_owed` approved 2026-11-14).
    Migration {
        version: 14,
        name: "control_owed",
        sql: include_str!("../migrations/0014_control_owed.sql"),
    },
    // The book's members and the revision each runs (step 3d;
    // `book_member` ruled 2026-11-15, item 9): what a move home waits on.
    Migration {
        version: 15,
        name: "member",
        sql: include_str!("../migrations/0015_member.sql"),
    },
    // What each member serves as (step 3d, stage T; `writer_group` and
    // `mode` approved 2026-11-15): what a writer told to stop waits on.
    Migration {
        version: 16,
        name: "member_serves",
        sql: include_str!("../migrations/0016_member_serves.sql"),
    },
    // A plugin shard's epoch as this database last saw it (step 3d,
    // checkpoint 5, item 32): what a write stamped with an epoch is checked
    // against, in its own transaction.
    Migration {
        version: 17,
        name: "shard_fence",
        sql: include_str!("../migrations/0017_shard_fence.sql"),
    },
    // A key's scope is (account, sender, key) (M8 3.8, the expand): each
    // entry's verified sender, filled once where it was empty.
    Migration {
        version: 18,
        name: "entry_sender",
        sql: include_str!("../migrations/0018_entry_sender.sql"),
    },
    // The token's generation on every head, and each takeover a token's
    // (M2 3.1, 3.3, 6.4; review-b1-pr2 A-F1).
    Migration {
        version: 19,
        name: "token_generation",
        sql: include_str!("../migrations/0019_token_generation.sql"),
    },
    // A head a move let go is a state, `let-go`, admitting nothing; v31's
    // pointer heads (epoch -1) let go at their sequence (M2 3.3, 4.2).
    Migration {
        version: 20,
        name: "head_let_go",
        sql: include_str!("../migrations/0020_head_let_go.sql"),
    },
    // The identity each writer group's token was made good on, kept on its
    // own row (M2 3.3, 4.6).
    Migration {
        version: 21,
        name: "writer_group_identity",
        sql: include_str!("../migrations/0021_writer_group_identity.sql"),
    },
    // Whether a head says its database holds the partition whole: what a
    // head at its last move's close is opened by (M2 3.3, 4.2 step 5).
    Migration {
        version: 22,
        name: "head_copy_whole",
        sql: include_str!("../migrations/0022_head_copy_whole.sql"),
    },
];
