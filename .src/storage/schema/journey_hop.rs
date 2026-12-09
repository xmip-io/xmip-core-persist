//! The table each step a Message took is kept in, in the runtime database
//! (`super::super::hop`; ADR-0066, amendment 2026-12-09; open problem
//! 445): Journey Hop, searched by its Message and by its step and
//! Definition. `super::tables` lists it among every table, in the order
//! the scripts make them.

use super::searchable::{JOURNEY_HOP, JOURNEY_HOP_INDEXES};
use super::{Database, Table};

/// Journey Hop.
pub(super) const HOP_TABLE: Table = Table {
    database: Database::Runtime,
    name: "journey_hop",
    since: 1,
    keeps: "each step a Message took, by an identifier named from the Message or the \
            Journey and the step: received at a Receive Location, with its Receive \
            Port, work-processed by a Work Process or sent through a Send Location, \
            the one that sent it after any failover, with its Send Port; the node \
            that took it, written in the step's own write, a step taken again over \
            the one before",
    columns: JOURNEY_HOP,
    key: &["hop"],
    unique: &[],
    indexes: JOURNEY_HOP_INDEXES,
};
