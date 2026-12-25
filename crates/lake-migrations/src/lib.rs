//! The lake's schema migrations, as data: each one's version, name and
//! SQL, in order. Its own crate, so a binary that lists them -- the upgrade
//! preflight -- links no store; meridian-lake's `migrations` applies them.

pub struct Migration {
    pub version: i64,
    pub name: &'static str,
    pub sql: &'static str,
}

/// In order, and never reordered or edited after release.
pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "lake",
        sql: include_str!("../migrations/0001_lake.sql"),
    },
    Migration {
        version: 2,
        name: "closed_day",
        sql: include_str!("../migrations/0002_closed_day.sql"),
    },
    // Contract v28's quality states (W10.12; ruling 423).
    Migration {
        version: 3,
        name: "quality",
        sql: include_str!("../migrations/0003_quality.sql"),
    },
    // The latest in force chosen in SQL (found on dev 2026-10-26).
    Migration {
        version: 4,
        name: "latest",
        sql: include_str!("../migrations/0004_latest.sql"),
    },
    // The latest read served by an index (ruling 770).
    Migration {
        version: 5,
        name: "latest_index",
        sql: include_str!("../migrations/0005_latest_index.sql"),
    },
    // The datasets' listing's counts served by indexes (ruling 816).
    Migration {
        version: 6,
        name: "dataset_counts",
        sql: include_str!("../migrations/0006_dataset_counts.sql"),
    },
    // An underlying's expirations read from the listing alone (856, 858).
    Migration {
        version: 7,
        name: "listing",
        sql: include_str!("../migrations/0007_listing.sql"),
    },
    // The listing's quality counts, served without counting every row
    // (contract v29; rulings 619 and 816).
    Migration {
        version: 8,
        name: "quality_counts",
        sql: include_str!("../migrations/0008_quality_counts.sql"),
    },
    Migration {
        version: 9,
        name: "change_log",
        sql: include_str!("../migrations/0009_change_log.sql"),
    },
    Migration {
        version: 10,
        name: "writer_took_over",
        sql: include_str!("../migrations/0010_writer_took_over.sql"),
    },
    Migration {
        version: 11,
        name: "control_log",
        sql: include_str!("../migrations/0011_control_log.sql"),
    },
    // Integrity at rest (step 3b): each row's digest, its findings and its
    // scrubs.
    Migration {
        version: 12,
        name: "row_digest",
        sql: include_str!("../migrations/0012_row_digest.sql"),
    },
    // The record path batched (ruled 2026-11-10): each subject's last
    // sequence in a dataset, found by an index.
    Migration {
        version: 13,
        name: "subject_sequence",
        sql: include_str!("../migrations/0013_subject_sequence.sql"),
    },
    // The write-ahead stream's position (the `ha` profile; the resilience
    // spec's section 4, rulings of 2026-11-08): committed with each batch.
    Migration {
        version: 14,
        name: "write_ahead",
        sql: include_str!("../migrations/0014_write_ahead.sql"),
    },
    // A dataset's gaps (W10.14): what the stream dropped before the lake
    // took it, each gap's every state, and where a dataset's next begins.
    Migration {
        version: 15,
        name: "dataset_gap",
        sql: include_str!("../migrations/0015_dataset_gap.sql"),
    },
    // A new database timeline raises the epoch (contract v30, stage C): the
    // identity the writer last saw.
    Migration {
        version: 16,
        name: "database_identity",
        sql: include_str!("../migrations/0016_database_identity.sql"),
    },
    // The unattributed gap (contract v30, stage C2; approved 2026-11-11):
    // each run the stream skipped keeps the gap recorded for it at once.
    Migration {
        version: 17,
        name: "unattributed_gap",
        sql: include_str!("../migrations/0017_unattributed_gap.sql"),
    },
    // Writer groups (step 3d; approved 2026-11-12): each group past the
    // first's epoch, which a dataset its writer begins is checked against.
    Migration {
        version: 18,
        name: "writer_group",
        sql: include_str!("../migrations/0018_writer_group.sql"),
    },
    // Hash ranges (step 3d; section 6.1, approved 2026-11-12): each range's
    // own head row, and each row's range and anchor.
    Migration {
        version: 19,
        name: "ranges",
        sql: include_str!("../migrations/0019_ranges.sql"),
    },
    // lake_row partitioned online (step 3d; section 6.2): the rows kept so
    // far said to name no range, checked without holding reads back, then
    // the table kept so far made the new table's default partition, and
    // `lake_latest` (approved 2026-11-12).
    Migration {
        version: 20,
        name: "partitioned_prepare",
        sql: include_str!("../migrations/0020_partitioned_prepare.sql"),
    },
    Migration {
        version: 21,
        name: "partitioned_validate",
        sql: include_str!("../migrations/0021_partitioned_validate.sql"),
    },
    Migration {
        version: 22,
        name: "partitioned",
        sql: include_str!("../migrations/0022_partitioned.sql"),
    },
    // lake_row's partitions made by lake_row's owner (step 3d): the lake
    // serves under a login that may not create in the schema.
    Migration {
        version: 23,
        name: "leaves",
        sql: include_str!("../migrations/0023_leaves.sql"),
    },
    // A month's table analysed once its first batch is in (step 3d;
    // `lake_analyze_month` approved 2026-11-14).
    Migration {
        version: 24,
        name: "analyse_months",
        sql: include_str!("../migrations/0024_analyse_months.sql"),
    },
    // A range's writer group (step 3d; ruled 2026-11-14): set by a move's
    // switch, and filled with the rendezvous owner at start.
    Migration {
        version: 25,
        name: "writer_group",
        sql: include_str!("../migrations/0025_writer_group.sql"),
    },
    // A group's part of a write split across groups (step 3d; spec 6.7,
    // ruled 2026-11-15): what its rows did, for the answering group to add.
    Migration {
        version: 26,
        name: "write_ahead_part",
        sql: include_str!("../migrations/0026_write_ahead_part.sql"),
    },
    // The lake's members and the revision each runs (step 3d; ruled
    // 2026-11-15, item 9): what a move home waits on.
    Migration {
        version: 27,
        name: "member",
        sql: include_str!("../migrations/0027_member.sql"),
    },
    // Where a range's source stood in the stream at its last move (step
    // 3d; `taken_from` ruled 2026-11-15): what its target leaves uncounted.
    Migration {
        version: 28,
        name: "taken_from",
        sql: include_str!("../migrations/0028_taken_from.sql"),
    },
    // A part's rows refused by the lake's rule 5, and the refusal (step 3d;
    // `refused` and `refused_detail` ruled 2026-11-15): what the group
    // answering the write answers it with.
    Migration {
        version: 29,
        name: "part_refused",
        sql: include_str!("../migrations/0029_part_refused.sql"),
    },
    // What each member serves as (step 3d, stage T; `writer_group` and
    // `mode` approved 2026-11-15): what a writer told to stop waits on.
    Migration {
        version: 30,
        name: "member_serves",
        sql: include_str!("../migrations/0030_member_serves.sql"),
    },
    // A plugin shard's epoch as this database last saw it (step 3d,
    // checkpoint 5, item 32): what a write stamped with an epoch is checked
    // against, in its own transaction.
    Migration {
        version: 31,
        name: "shard_fence",
        sql: include_str!("../migrations/0031_shard_fence.sql"),
    },
    // The write-ahead stream a range's `taken_from` was taken in (step 3d;
    // `taken_in` approved 2026-11-19, item 202): a place in another stream
    // leaves nothing uncounted.
    Migration {
        version: 32,
        name: "taken_in",
        sql: include_str!("../migrations/0032_taken_in.sql"),
    },
    // The token's generation on every head, and each takeover a token's
    // (M2 3.1, 3.3, 6.4; review-b1-pr2 A-F1).
    Migration {
        version: 33,
        name: "token_generation",
        sql: include_str!("../migrations/0033_token_generation.sql"),
    },
    // A range's row a move let go is a state, `let-go`, admitting nothing;
    // v31's pointer rows (epoch -1) let go at their head (M2 3.3, 4.2).
    Migration {
        version: 34,
        name: "head_let_go",
        sql: include_str!("../migrations/0034_head_let_go.sql"),
    },
    // The identity each writer group's token was made good on, kept on its
    // own row (M2 3.3, 4.6).
    Migration {
        version: 35,
        name: "writer_group_identity",
        sql: include_str!("../migrations/0035_writer_group_identity.sql"),
    },
    // A month's table ends where the next begins in UTC, whatever zone the
    // session that makes it is in, and each made otherwise is mended.
    Migration {
        version: 36,
        name: "month_ends",
        sql: include_str!("../migrations/0036_month_ends.sql"),
    },
];
