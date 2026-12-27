//! A step handed on and the audit record of the act it was share one writer
//! stage: a claim that is another's writes neither, and a hand-on asked
//! again, its answer lost, audits nothing twice.

use super::{Batch, Done, Op, Writer};
use crate::storage::HandOn;
use crate::storage::claim::{self, Handed};
use crate::{Engine, PersistError};

impl<R: Engine> Writer<R> {
    pub(super) fn handed(
        &mut self,
        mut asked: HandOn,
        now: i128,
        batch: &mut Batch<'_>,
    ) -> Result<Done, PersistError> {
        let audit = asked.audit.take();
        let handed = claim::hand_on(&self.store, batch, asked, now)?;
        if handed == Handed::Now
            && let Some(entry) = audit
        {
            self.decide(Op::Audit(entry), now, batch)?;
        }
        Ok(Done::Yes(handed != Handed::Refused))
    }
}
