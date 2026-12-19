//! Compact lifecycle facts and materialized populations (problem 674).

use super::{Column, Database, Kind, Table};

const COLUMNS: &[Column] = &[
    Column {
        name: "id",
        kind: Kind::Identifier,
        null: false,
        since: 1,
    },
    Column {
        name: "body",
        kind: Kind::Bytes,
        null: false,
        since: 1,
    },
];

const fn table(name: &'static str, keeps: &'static str) -> Table {
    Table {
        database: Database::Runtime,
        name,
        since: 1,
        keeps,
        columns: COLUMNS,
        key: &["id"],
        unique: &[],
        indexes: &[],
    }
}

pub(super) const LIFE: Table = table(
    "process_lifecycle",
    "compact lifecycle facts by Instance, committed with its conditional turn; terminal \
     facts survive cleanup of detailed Instance bodies",
);
pub(super) const POPULATION: Table = table(
    "process_population",
    "materialized running, waiting, suspended and terminal populations by configured \
     definition, with capture coverage and elapsed completion-duration statistics",
);
pub(super) const COMPLETIONS: Table = table(
    "process_completions",
    "durable completion counts and elapsed-duration statistics by configured definition \
     and UTC day, committed with completion and retained independently of Instance bodies",
);
