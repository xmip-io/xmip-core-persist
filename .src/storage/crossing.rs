//! What Xmip's nodes attempted across the firewall, as each node counted
//! it: the runtime database's `crossing` table, a table of its own (the
//! owner, 2026-10-10: *every type of data goes into dedicated tables,
//! dedicated columns*), what the Firewall & Proxy Report reads (the owner,
//! 2026-12-08: *The firewall report has to be done. Open and closed, what
//! are Xmip banging*).
//!
//! **Written by the node that counted.** A record is one crossing's
//! attempts as one node counted them: the node, the direction it says, the
//! protocol, the port or path, the far side as it knew it, how many
//! attempts and how many of them were refused, and the first and the last
//! on its own clock. Xmip Storage sets none of its values.
//!
//! **One record to a key.** Its key is its node, direction, protocol,
//! place and peer together, and a record written replaces the one of its
//! key: a node writes its counts so far, never an increment.
//!
//! **Durable with the next durable write**, not on return, as a Stream
//! chunk is (`XmipStorage::write_chunk`): a node's counts ride the commits
//! it makes anyway, and a crash before one loses at most the counts since
//! the last, which the node writes again.

use codec::cursor::Cursor;
use codec::digest::Sha256;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::row::{Columned, Row, Value};

/// What a crossing's records are kept under in the runtime database.
pub(crate) const CROSSING: &str = "crossing";

/// The index of the records by their node: every record, one range of it.
pub(crate) const BY_NODE: (&str, &str) = (CROSSING, "crossing_node");

/// One crossing's attempts as one node counted them: a dedicated table,
/// `crossing` (the owner, 2026-10-10: every type of data goes into
/// dedicated tables, dedicated columns).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CrossingRecord {
    /// The node that made or took the attempts, by its name in the cluster's file.
    pub node: String,
    /// `inbound` or `outbound`, as the node says it.
    pub direction: String,
    /// The protocol the attempt crossed over: a transport's scheme, `file`, `sftp`, `http`.
    pub protocol: String,
    /// The TCP port, or the path a file-based Location touches, in words.
    pub place: String,
    /// The node or far end on the other side, as the node knew it; empty where it did not.
    pub peer: String,
    /// How many attempts.
    pub attempts: u64,
    /// How many of them were refused.
    pub refused: u64,
    /// The first and the last attempt, in nanoseconds since the Unix epoch, the node's clock.
    pub first_unix_nanos: u64,
    pub last_unix_nanos: u64,
}

impl CrossingRecord {
    /// Its key's five fields, in the order the records are read in.
    fn key(&self) -> [&str; 5] {
        [
            self.node.as_str(),
            self.direction.as_str(),
            self.protocol.as_str(),
            self.place.as_str(),
            self.peer.as_str(),
        ]
    }
}

/// `crossings` in the order they are read: by node, direction, protocol,
/// place and peer.
pub(crate) fn ordered(crossings: &mut [CrossingRecord]) {
    crossings.sort_unstable_by(|one, other| one.key().cmp(&other.key()));
}

impl Form for CrossingRecord {
    fn write(&self, out: &mut Vec<u8>) {
        for part in self.key() {
            field::text(out, part);
        }
        out.u64_be(self.attempts).u64_be(self.refused);
        out.u64_be(self.first_unix_nanos)
            .u64_be(self.last_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            node: field::read_text(cursor)?,
            direction: field::read_text(cursor)?,
            protocol: field::read_text(cursor)?,
            place: field::read_text(cursor)?,
            peer: field::read_text(cursor)?,
            attempts: cursor.u64_be()?,
            refused: cursor.u64_be()?,
            first_unix_nanos: cursor.u64_be()?,
            last_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Columned for CrossingRecord {
    /// Its key as one identifier: the first sixteen bytes, big-endian, of
    /// the SHA-256 (`codec::digest`) of its node, direction, protocol,
    /// place and peer, each after its length in eight bytes big-endian, so
    /// no two keys meet by running one field into the next. The same on
    /// every node and every build, so a record written again replaces the
    /// one of its key.
    fn id(&self) -> u128 {
        let mut digest = Sha256::new();
        for part in self.key() {
            let length = u64::try_from(part.len()).unwrap_or(u64::MAX);
            digest.update(&length.to_be_bytes());
            digest.update(part.as_bytes());
        }
        let mut id = [0u8; 16];
        id.copy_from_slice(&digest.finish()[..16]);
        u128::from_be_bytes(id)
    }

    /// Nothing: every value is the node's, kept as written.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row {
        let text = |text: &str| Some(Value::Text(text.to_string()));
        vec![
            ("node", text(&self.node)),
            ("direction", text(&self.direction)),
            ("protocol", text(&self.protocol)),
            ("place", text(&self.place)),
            ("peer", text(&self.peer)),
            ("attempts", Some(Value::Count(self.attempts))),
            ("refused", Some(Value::Count(self.refused))),
            ("first_at", Some(Value::Time(self.first_unix_nanos))),
            ("last_at", Some(Value::Time(self.last_unix_nanos))),
        ]
    }
}

#[cfg(test)]
mod tests;
