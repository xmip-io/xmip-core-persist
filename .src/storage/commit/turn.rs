//! The Work Process transition and its audit entries share one writer
//! stage. A stale claim or instance never reserves an audit sequence number.

use super::{Batch, Op, Writer};
use crate::storage::Turn;
use crate::{Engine, PersistError};

impl<R: Engine> Writer<R> {
    pub(super) fn turn(
        &mut self,
        mut turn: Turn,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<bool, PersistError> {
        let records = std::mem::take(&mut turn.audit);
        if !super::super::instance::turn(&self.store, batch, turn, now)? {
            return Ok(false);
        }
        for entry in records {
            self.decide(Op::Audit(Box::new(entry)), now, batch)?;
        }
        Ok(true)
    }
}
