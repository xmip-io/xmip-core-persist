//! A batch's failure, told to every write that was in it.

use crate::PersistError;

/// The failure of a batch, said again to each write that was in it.
pub(super) fn again(error: &PersistError) -> PersistError {
    match error {
        PersistError::Unconfirmed { reason } => PersistError::Unconfirmed {
            reason: reason.clone(),
        },
        PersistError::Refused { scope, reason } => PersistError::Refused {
            scope: scope.clone(),
            reason: reason.clone(),
        },
        PersistError::Engine { engine, reason } => PersistError::Engine {
            engine,
            reason: reason.clone(),
        },
        PersistError::Standby { reason } => PersistError::Standby {
            reason: reason.clone(),
        },
        other => super::malformed(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One failure answers every operation of its batch. Until 2026-12-25 a
    /// standby's refusal reached all but the first as a malformed record, so
    /// their clients never asked the next node.
    #[test]
    fn a_standbys_refusal_told_again_is_a_standbys_refusal() {
        let refused = PersistError::Standby {
            reason: "another node writes".to_string(),
        };
        std::assert_matches!(
            again(&refused),
            PersistError::Standby { reason } if reason == "another node writes"
        );
    }
}
