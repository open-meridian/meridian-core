//! The control logs the deployment's history is read from.

use meridian_grants::broker_tables::INTERNAL;

/// The component that reads the history, by the topic table's name for it.
const READER: &str = "conductor";

/// A store whose `control` partition the history reads: its change log's
/// domain and the component its records name.
#[derive(Debug, Clone, Copy)]
pub struct Source {
    pub domain: &'static str,
    pub component: &'static str,
}

/// The stores whose control partitions carry their takeovers and findings
/// (contract v30, stage D), the lake's source switches among them. Each is
/// asked only where the topic table lets the conductor ask ([`asked`]): the
/// instrument store's log it does not, so that store's takeovers and
/// findings are not in the history, and its page and its tool say so.
///
/// INTERIM(v33): the instrument store's takeovers are not in the Resilience history, which the conductor may not read from its change log; ended by the seat changes the conductor reads from the ownership record (its section 2.4), and its findings by the contract 33 proposal.
pub const SOURCES: &[Source] = &[
    Source {
        domain: "lake",
        component: "lake",
    },
    Source {
        domain: "reference",
        component: "instrument",
    },
    Source {
        domain: "street",
        component: "street",
    },
    Source {
        domain: "config",
        component: "conductor",
    },
    // The book's control journal (step 3d; section 6.3, option (c)): its
    // takeovers and findings as `~control` entries.
    Source {
        domain: "book",
        component: "bor",
    },
];

/// The sources the conductor asks: those whose change log the topic table
/// names it a publisher of an ask to. The broker refuses any other, and the
/// refusal is heard only as a wait that ran out, at every read of the page.
pub fn asked() -> impl Iterator<Item = &'static Source> {
    SOURCES.iter().filter(|source| may_ask(source))
}

fn may_ask(source: &Source) -> bool {
    let topic = meridian_changes::read_changes_topic(source.domain);
    INTERNAL
        .iter()
        .any(|row| row.topic == topic && row.publisher.contains(&READER))
}
