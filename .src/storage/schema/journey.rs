//! The three tables a Xmip Journey is kept in, in the runtime database: the
//! Xmip Journey and each entry of it, written once and never over (the owner,
//! 2026-12-31), and where it stands, for a search. `super::tables` lists them
//! among every table, in the order the scripts make them.

use super::searchable::{
    JOURNEY, JOURNEY_ENTRY, JOURNEY_INDEXES, JOURNEY_STANDING, JOURNEY_STANDING_INDEXES,
};
use super::{Database, Table};

pub(super) const JOURNEY_TABLE: Table = Table {
    database: Database::Runtime,
    name: "journey",
    since: 1,
    keeps: "every Xmip Journey, once, as the Xmip Subscription that matched made it and \
            never changed, every single value of it in a column of its own",
    columns: JOURNEY,
    key: &["journey"],
    unique: &[],
    indexes: JOURNEY_INDEXES,
};

pub(super) const JOURNEY_ENTRY_TABLE: Table = Table {
    database: Database::Runtime,
    name: "journey_entry",
    since: 1,
    keeps: "what happened to each Xmip Journey, an entry at a time, each once and never \
            changed, by its Xmip Journey and its number from one",
    columns: JOURNEY_ENTRY,
    key: &["journey", "number"],
    unique: &[],
    indexes: &[],
};

pub(super) const JOURNEY_STANDING_TABLE: Table = Table {
    database: Database::Runtime,
    name: "journey_standing",
    since: 1,
    keeps: "where each Xmip Journey stands, for a search: how many entries it has and what \
            the last of them says; made from the entries, and the one of the three that \
            changes",
    columns: JOURNEY_STANDING,
    key: &["journey"],
    unique: &[],
    indexes: JOURNEY_STANDING_INDEXES,
};
