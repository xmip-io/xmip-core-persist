//! The debugger's three records in the administration database, and the
//! columns each is searched by: whether it is active, its breakpoints and
//! its paused Journeys. What they are and which Journey pauses is the
//! debugger's own (`debugger`); the embedded Storage node decides it under
//! its one writer (`embedded::debugging`).

use debugger::{Activation, Breakpoint, XmipPausedJourney};

use super::row::{Columned, Row, Value, text};

/// The kinds the records are kept under, each its table's name.
pub(crate) const DEBUGGER: &str = "debugger";
pub(crate) const BREAKPOINT: &str = "breakpoint";
pub(crate) const PAUSED_JOURNEY: &str = "paused_journey";

/// The identifier of the debugger's one row.
pub(crate) const ONE: u128 = 0;

/// The breakpoints in the order they were set.
pub(crate) const BY_SET: (&str, &str) = (BREAKPOINT, "breakpoint_set");
/// The Journeys no operator resumed, in the order they paused.
pub(crate) const WAITING: (&str, &str) = (PAUSED_JOURNEY, "paused_journey_waiting");
/// The same, by their breakpoint.
pub(crate) const AT_BREAKPOINT: (&str, &str) = (PAUSED_JOURNEY, "paused_journey_breakpoint");
/// The Journeys an operator resumed that no node has moved on.
pub(crate) const RESUMED: (&str, &str) = (PAUSED_JOURNEY, "paused_journey_resumed");

impl Columned for Activation {
    fn id(&self) -> u128 {
        ONE
    }

    /// Its time is set where it changes: a revision alone changes none.
    fn stamp(&mut self, _: u64, _: Option<&Self>) {}

    fn row(&self) -> Row<'_> {
        vec![
            ("active", Some(Value::Flag(self.active))),
            ("changed_by", Some(text(&self.by))),
            ("since_at", Some(Value::Time(self.since_unix_nanos))),
            ("revision", Some(Value::Count(self.revision))),
            ("resumed_through", Some(Value::Count(self.resumed_through))),
        ]
    }
}

impl Columned for Breakpoint {
    fn id(&self) -> u128 {
        self.id
    }

    /// Set when it was first written; its hits counted since change it not.
    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.set_unix_nanos = before.map_or(now, |before| before.set_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        vec![
            ("scope", Some(text(&self.scope))),
            ("expression", self.expression.as_deref().map(text)),
            ("from_hit", Some(Value::Count(self.from_hit))),
            ("every", Some(Value::Flag(self.all))),
            ("journey", self.journey.map(Value::Id)),
            ("set_by", Some(text(&self.by))),
            ("set_at", Some(Value::Time(self.set_unix_nanos))),
            ("hits", Some(Value::Count(self.hits))),
        ]
    }
}

impl Columned for XmipPausedJourney {
    fn id(&self) -> u128 {
        self.journey
    }

    fn stamp(&mut self, now: u64, before: Option<&Self>) {
        self.paused_unix_nanos = before.map_or(now, |before| before.paused_unix_nanos);
    }

    fn row(&self) -> Row<'_> {
        let waiting = self.resumed_by.is_none();
        vec![
            ("breakpoint", Some(Value::Id(self.breakpoint))),
            ("message", Some(Value::Id(self.message))),
            ("node", Some(text(&self.node))),
            ("subscription", Some(text(&self.subscription))),
            ("place", Some(Value::Count(self.place))),
            ("paused_at", Some(Value::Time(self.paused_unix_nanos))),
            ("resumed_by", self.resumed_by.as_deref().map(text)),
            ("kept", Some(Value::Bytes(&self.kept))),
            ("waiting", Some(Value::Flag(waiting))),
            ("resumed", Some(Value::Flag(!waiting))),
        ]
    }
}
