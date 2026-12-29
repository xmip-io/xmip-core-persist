//! What became of a Storage node's part in its cluster (`super`), told to
//! its node as it happens so an operator finds it afterwards: its standing
//! says what it is now, and the next change writes over that. Each turn is
//! told once, by the Storage node it happened to, in its epoch.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use xcore::Severity;
use xcore::lock::Locked;

use super::StorageNode;

/// What a Storage node turned into, or lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turn {
    /// Promoted: the primary from now.
    Promoted,
    /// A primary stopped in order, and a standby it named succeeds it.
    HandedOver,
    /// A primary stopped in order, and none succeeds it: its cluster takes
    /// no write until it is back.
    Unsucceeded,
    /// A primary no more, though it did not stop: another is of a later
    /// epoch, or its witness granted it nothing more.
    SteppedDown,
    /// A standby whose primary went without a word, or stopped with no
    /// successor.
    PrimaryLost,
}

impl Turn {
    /// The action its audit record names.
    #[must_use]
    pub const fn action(self) -> &'static str {
        match self {
            Self::Promoted => "storage.promoted",
            Self::HandedOver => "storage.handed-over",
            Self::Unsucceeded => "storage.unsucceeded",
            Self::SteppedDown => "storage.stepped-down",
            Self::PrimaryLost => "storage.primary-lost",
        }
    }

    /// How severe it is: a warning wherever the cluster is left with no
    /// primary, or with one fewer than it had.
    #[must_use]
    pub const fn severity(self) -> Severity {
        match self {
            Self::Promoted | Self::HandedOver => Severity::Information,
            Self::Unsucceeded | Self::SteppedDown | Self::PrimaryLost => Severity::Warning,
        }
    }
}

/// One turn, as its node is told it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Turned {
    pub turn: Turn,
    /// The epoch it turned in: the one it was promoted in, or was of.
    pub epoch: u64,
    /// What happened, in words.
    pub said: String,
}

/// What a Storage node tells each turn to.
pub(super) type Recorded = Arc<dyn Fn(Turned) + Send + Sync>;

impl StorageNode {
    /// `recorded` called with each turn from now on, on the thread it
    /// happened on, which settles which is the primary: it hands the turn on
    /// and returns. Called before [`StorageNode::start`], it is told the
    /// first promotion too.
    pub fn recording(&self, recorded: impl Fn(Turned) + Send + Sync + 'static) {
        *self.recording.locked() = Some(Arc::new(recorded));
    }

    /// `turn` in `epoch` told, `said` its words.
    pub(super) fn turned(&self, turn: Turn, epoch: u64, said: &str) {
        let recorded = self.recording.locked().clone();
        if let Some(recorded) = recorded {
            recorded(Turned {
                turn,
                epoch,
                said: said.to_string(),
            });
        }
    }

    /// A primary's stop in order came to `said`, its successor having kept
    /// its epoch where it is `succeeded`: told once for the stop.
    pub(super) fn stopped_in_order(&self, succeeded: bool, said: &str) {
        if self.listed.len() < 2 || self.concluded.swap(true, Ordering::SeqCst) {
            return;
        }
        let turn = if succeeded {
            Turn::HandedOver
        } else {
            Turn::Unsucceeded
        };
        self.turned(turn, self.held().epoch, said);
    }
}
