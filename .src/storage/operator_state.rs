//! What an operator changed on a node and a restart keeps, each type of it
//! a table of the administration database's own: the scopes paused, a row
//! each, gone once resumed (`scope_pause`), and each Subscription's standing
//! once an operator first set it (`subscription_state`). The times are the
//! acts' own, as their node publishes them; a row's identifier is the
//! name-based one of what it stands for (`super::hold::named`).

use codec::cursor::Cursor;
use codec::field::{optional, read_optional, read_text, text};
use codec::form::Form;
use codec::writer::ByteWriter;

use super::row::{Columned, Row, Value};

/// The `scope_pause` table.
pub(crate) const SCOPE_PAUSE: &str = "scope_pause";
/// The `subscription_state` table.
pub(crate) const SUBSCRIPTION_STATE: &str = "subscription_state";

/// A scope paused on a node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScopePauseRecord {
    /// The name-based identifier of `scope`.
    pub pause: u128,
    /// The node it is on, by its scope.
    pub node: String,
    pub scope: String,
    pub paused_by: String,
    pub paused_unix_nanos: u64,
}

/// A Subscription's standing on its node.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionStateRecord {
    /// The identifier of the Subscription's queue.
    pub subscription: u128,
    /// The node it is on, by its scope.
    pub node: String,
    pub name: String,
    pub paused: bool,
    /// Who paused it; none while it is active.
    pub paused_by: Option<String>,
    /// When its state began.
    pub since_unix_nanos: u64,
}

impl Form for ScopePauseRecord {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.pause);
        text(out, &self.node);
        text(out, &self.scope);
        text(out, &self.paused_by);
        out.u64_be(self.paused_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            pause: cursor.u128_be()?,
            node: read_text(cursor)?,
            scope: read_text(cursor)?,
            paused_by: read_text(cursor)?,
            paused_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Form for SubscriptionStateRecord {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.subscription);
        text(out, &self.node);
        text(out, &self.name);
        out.byte(u8::from(self.paused));
        optional(out, self.paused_by.as_ref(), |out, by| text(out, by));
        out.u64_be(self.since_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            subscription: cursor.u128_be()?,
            node: read_text(cursor)?,
            name: read_text(cursor)?,
            paused: cursor.byte()? != 0,
            paused_by: read_optional(cursor, read_text)?,
            since_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Columned for ScopePauseRecord {
    fn id(&self) -> u128 {
        self.pause
    }

    /// Its time is its act's.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row {
        let text = |text: &str| Some(Value::Text(text.to_string()));
        vec![
            ("node", text(&self.node)),
            ("scope", text(&self.scope)),
            ("paused_by", text(&self.paused_by)),
            ("paused_at", Some(Value::Time(self.paused_unix_nanos))),
        ]
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    /// A scope paused, every value of it one.
    pub(in crate::storage) fn paused(pause: u128, node: &str) -> ScopePauseRecord {
        ScopePauseRecord {
            pause,
            node: node.to_string(),
            scope: format!("{node}/SendPort/{pause}"),
            paused_by: "alice".to_string(),
            paused_unix_nanos: 5,
        }
    }

    #[test]
    fn each_record_comes_back_from_its_bytes_as_it_was() {
        let pause = paused(7, "a node");
        assert_eq!(ScopePauseRecord::from_bytes(&pause.bytes()), Ok(pause));
        for paused_by in [None, Some("alice".to_string())] {
            let state = SubscriptionStateRecord {
                subscription: 8,
                node: "a node".to_string(),
                name: "orders".to_string(),
                paused: paused_by.is_some(),
                paused_by,
                since_unix_nanos: 3,
            };
            let bytes = state.bytes();
            assert_eq!(SubscriptionStateRecord::from_bytes(&bytes), Ok(state));
        }
    }
}
