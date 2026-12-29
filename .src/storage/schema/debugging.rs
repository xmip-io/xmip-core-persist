//! The tables the debugger is kept in, in the administration database
//! (`super::super::debugging`): whether it is active, its breakpoints and
//! its paused Journeys, each a table of its own. `super::tables` lists them
//! among every table, in the order the scripts make them; their indexes'
//! numbers are of `super::searchable`'s, never reused.

use super::searchable::{column, index, maybe};
use super::{Column, Database, Index, Kind, Table};

/// Whether the debugger is active: one row, by whom and since when, how
/// many times anything of the debugger changed, and the place up to which
/// every paused Journey is resumed.
const DEBUGGER: &[Column] = &[
    column("debugger", Kind::Identifier),
    column("active", Kind::Flag),
    column("changed_by", Kind::Text),
    column("since_at", Kind::Time),
    column("revision", Kind::Number),
    column("resumed_through", Kind::Number),
];

/// The debugger.
pub(super) const DEBUGGER_TABLE: Table = Table {
    database: Database::Administration,
    name: "debugger",
    since: 1,
    keeps: "whether the debugger is active for the cluster, one row: who activated or \
            deactivated it last and when, how many times anything of the debugger changed, \
            and the place up to which every paused Journey is resumed",
    columns: DEBUGGER,
    key: &["debugger"],
    unique: &[],
    indexes: &[],
};

const BREAKPOINT: &[Column] = &[
    column("breakpoint", Kind::Identifier),
    column("scope", Kind::LongText),
    maybe("expression", Kind::LongText),
    column("from_hit", Kind::Number),
    column("every", Kind::Flag),
    maybe("journey", Kind::Identifier),
    column("set_by", Kind::Text),
    column("set_at", Kind::Time),
    column("hits", Kind::Number),
];

/// In the order they were set.
const BREAKPOINT_INDEXES: &[Index] = &[index(33, "breakpoint_set", &["set_at"])];

/// A breakpoint.
pub(super) const BREAKPOINT_TABLE: Table = Table {
    database: Database::Administration,
    name: "breakpoint",
    since: 1,
    keeps: "each breakpoint set: the scope it stands on, the Expression a Message's \
            properties must hold, the hit it pauses from, whether it pauses every Journey \
            that reaches it, the one Journey it is for, who set it and when, and how many \
            Journeys reached it",
    columns: BREAKPOINT,
    key: &["breakpoint"],
    unique: &[],
    indexes: BREAKPOINT_INDEXES,
};

const PAUSED_JOURNEY: &[Column] = &[
    column("journey", Kind::Identifier),
    column("breakpoint", Kind::Identifier),
    column("message", Kind::Identifier),
    column("node", Kind::Text),
    column("subscription", Kind::Text),
    column("place", Kind::Number),
    column("paused_at", Kind::Time),
    maybe("resumed_by", Kind::Text),
    column("kept", Kind::Bytes),
    column("waiting", Kind::Flag),
    column("resumed", Kind::Flag),
];

/// Those no operator resumed, in the order they paused and by their
/// breakpoint; and those one did, until a node has moved them on: each
/// index as long as what it finds, never the table.
const PAUSED_JOURNEY_INDEXES: &[Index] = &[
    Index {
        only: Some("waiting"),
        ..index(34, "paused_journey_waiting", &["place"])
    },
    Index {
        only: Some("waiting"),
        ..index(35, "paused_journey_breakpoint", &["breakpoint", "place"])
    },
    Index {
        only: Some("resumed"),
        ..index(36, "paused_journey_resumed", &["place"])
    },
];

/// A paused Journey.
pub(super) const PAUSED_JOURNEY_TABLE: Table = Table {
    database: Database::Administration,
    name: "paused_journey",
    since: 1,
    keeps: "each Journey paused at a breakpoint, until a node has moved it on: the \
            breakpoint, its Message, the node it paused on, its Subscription, its place \
            among the paused, when it paused, who resumed it, and what its queue keeps \
            beside its Message",
    columns: PAUSED_JOURNEY,
    key: &["journey"],
    unique: &[],
    indexes: PAUSED_JOURNEY_INDEXES,
};
