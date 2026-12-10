//! The table what each node attempted across the firewall is kept in, in
//! the runtime database (`super::super::crossing`; ADR-0072, amendment
//! 2026-12-08): Crossing, its columns and its index, read by its node.
//! `super::tables` lists it among every table, in the order the scripts make
//! them; its index's number is one of `super::searchable`'s, never reused.

use super::searchable::{column, index};
use super::{Column, Database, Index, Kind, Table};

/// One crossing's attempts as one node counted them (`super::super::crossing`):
/// keyed by the digest of its node, direction, protocol, place and peer,
/// each in a column of its own, with its counts and the first and the last
/// attempt on the node's clock; Xmip Storage sets none of it. A count is a
/// whole number of 64 bits, as the node counts it.
const CROSSING: &[Column] = &[
    column("crossing", Kind::Identifier),
    column("node", Kind::Text),
    column("direction", Kind::Word),
    column("protocol", Kind::Text),
    column("place", Kind::Text),
    column("peer", Kind::Text),
    column("attempts", Kind::Number),
    column("refused", Kind::Number),
    column("first_at", Kind::Time),
    column("last_at", Kind::Time),
];

/// By its node: what one node counted, one range, and every record, one
/// range from the first. On a column of its key alone, so a record written
/// over another of its key keeps the entry it had.
const CROSSING_INDEXES: &[Index] = &[index(32, "crossing_node", &["node"])];

/// Crossing.
pub(super) const CROSSING_TABLE: Table = Table {
    database: Database::Runtime,
    name: "crossing",
    since: 1,
    keeps: "what each node attempted across the firewall, as it counted it: one record to \
            each node, direction, protocol, place and far side, with how many attempts, \
            how many of them were refused, and the first and the last on the node's clock",
    columns: CROSSING,
    key: &["crossing"],
    unique: &[],
    indexes: CROSSING_INDEXES,
};
