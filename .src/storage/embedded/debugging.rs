//! The embedded Storage node's debugger: whether it is active, its
//! breakpoints and its paused Journeys, each changed by the administration
//! database's one writer, which decides which Journey pauses — so two nodes
//! never pause two at a breakpoint that pauses one — and tells every node
//! waiting on the debugger as it writes.

use codec::form::Form;
use debugger::Which;
use debugger::{Activation, Breakpoint, Change, MOST_BREAKPOINTS, PausedJourney, Read, Standing};
use xcore::lock::Locked;

use super::super::debugging::{
    AT_BREAKPOINT, BREAKPOINT, BY_SET, DEBUGGER, ONE, PAUSED_JOURNEY, RESUMED, WAITING,
};
use super::super::record::malformed;
use super::super::row::{self, Value};
use super::super::watch::{self, Watched};
use super::Embedded;
use crate::{Engine, PersistError};

/// The most paused Journeys one read answers.
const PAGE: u32 = 1000;

/// Records written or taken out in one write, by their kind and key.
type Records = Vec<(&'static str, Vec<u8>, Option<Vec<u8>>)>;

fn record(kind: &'static str, id: u128, value: Option<&impl Form>) -> Records {
    vec![(kind, id.to_be_bytes().to_vec(), value.map(Form::bytes))]
}

impl<R: Engine + 'static, A: Engine> Embedded<R, A> {
    /// `change` made, and every waiter on the debugger told: whether it
    /// changed anything, or, of a Journey that reached a breakpoint, whether
    /// it pauses: `change_debugger`.
    pub(super) fn debugger_changed(&self, change: &Change) -> Result<bool, PersistError> {
        let _one = self.administering.locked();
        let mut now = self.activation()?;
        let written = match change {
            Change::Activate { by } | Change::Deactivate { by } => {
                let active = matches!(change, Change::Activate { .. });
                if now.active == active {
                    return Ok(false);
                }
                if !active {
                    // Every Journey paused has a place up to this one.
                    now.resumed_through = now.revision;
                }
                now.active = active;
                now.by.clone_from(by);
                now.since_unix_nanos = row::nanos(self.clock.unix_timestamp_nanos());
                Vec::new()
            }
            Change::Set(set) => self.set(set)?,
            Change::Remove { breakpoint } => {
                if self.breakpoint(*breakpoint)?.is_none() {
                    return Ok(false);
                }
                record(BREAKPOINT, *breakpoint, None::<&Breakpoint>)
            }
            Change::Pause(paused) => match self.paused(&now, paused)? {
                Pauses::Now(records) => records,
                Pauses::Already => return Ok(true),
                Pauses::Passes => return Ok(false),
            },
            Change::Resume { journey, by } => {
                let Some(mut paused) = self.paused_journey(*journey)? else {
                    return Ok(false);
                };
                if paused.goes_on(&now) {
                    // Asked again after a lost answer, it is resumed by him.
                    return Ok(paused.resumed_by.as_ref() == Some(by));
                }
                paused.resumed_by = Some(by.clone());
                record(PAUSED_JOURNEY, *journey, Some(&paused))
            }
            Change::Release { journey } => {
                if self.paused_journey(*journey)?.is_none() {
                    return Ok(false);
                }
                record(PAUSED_JOURNEY, *journey, None::<&PausedJourney>)
            }
        };
        self.debugger_written(now, written)?;
        Ok(true)
    }

    /// The debugger as it stands, with the paused Journeys `read` asks for:
    /// `read_debugger`. What changes meanwhile moves its revision, read
    /// first, so a reader that waits on it reads again.
    pub(super) fn debugger_read(&self, read: &Read) -> Result<Standing, PersistError> {
        let activation = self.activation()?;
        let most = read.most.min(PAGE);
        let from = read.after.saturating_add(1);
        let through = activation.resumed_through;
        let mut paused = Vec::new();
        match read.which {
            Which::Paused => {
                let from = from.max(through.saturating_add(1));
                self.found(WAITING, (from, u64::MAX), most, &mut paused)?;
            }
            Which::Resumed => {
                if from <= through {
                    self.found(WAITING, (from, through), most, &mut paused)?;
                }
                self.found(RESUMED, (from, u64::MAX), most, &mut paused)?;
                paused.sort_by_key(|one| one.place);
                paused.truncate(usize::try_from(most).unwrap_or(usize::MAX));
            }
            Which::One(journey) => paused.extend(self.paused_journey(journey)?),
        }
        let mut breakpoints = Vec::new();
        for id in self.breakpoints_set()? {
            breakpoints.extend(self.breakpoint(id)?);
        }
        Ok(Standing {
            activation,
            breakpoints,
            paused,
        })
    }

    /// The activation ended, and every Journey it paused resumed, as the
    /// whole cluster has restarted: an activation is of the cluster that
    /// runs, and does not outlast it.
    pub(in crate::storage) fn end_activation(&self) -> Result<(), PersistError> {
        let by = "the restart of the cluster".to_string();
        self.debugger_changed(&Change::Deactivate { by }).map(drop)
    }

    /// How many times anything of the debugger changed: what a wait on it
    /// counts.
    pub(super) fn debugger_stands(&self) -> Result<u64, PersistError> {
        Ok(self.activation()?.revision)
    }

    /// `set` as its records, its hits counted from none.
    fn set(&self, set: &Breakpoint) -> Result<Records, PersistError> {
        set.checked().map_err(malformed)?;
        let kept = self.breakpoints_set()?;
        if kept.len() >= MOST_BREAKPOINTS && !kept.contains(&set.id) {
            return Err(malformed(format!(
                "{MOST_BREAKPOINTS} breakpoints are set, the most the cluster holds: remove one \
                 first"
            )));
        }
        let set = Breakpoint {
            hits: 0,
            ..set.clone()
        };
        Ok(record(BREAKPOINT, set.id, Some(&set)))
    }

    /// Whether `asked` pauses at its breakpoint, its hit counted, and the
    /// records that say so.
    fn paused(&self, now: &Activation, asked: &PausedJourney) -> Result<Pauses, PersistError> {
        if self.paused_journey(asked.journey)?.is_some() {
            // Asked again after a lost answer.
            return Ok(Pauses::Already);
        }
        let Some(mut at) = self.breakpoint(asked.breakpoint)? else {
            return Ok(Pauses::Passes);
        };
        if !now.active {
            return Ok(Pauses::Passes);
        }
        at.hits = at.hits.saturating_add(1);
        let occupied = !self
            .administration_columns
            .find(
                &self.administration,
                AT_BREAKPOINT,
                &[Value::Id(at.id)],
                Some((now.resumed_through.saturating_add(1), u64::MAX)),
                (1, false),
            )?
            .is_empty();
        let mut records = record(BREAKPOINT, at.id, Some(&at));
        if !at.pauses(at.hits, occupied) {
            // Counted, and nothing a node holds in memory changed.
            let tables = (&self.administration, &self.administration_columns);
            self.indexed(tables, records)?;
            return Ok(Pauses::Passes);
        }
        let paused = PausedJourney {
            place: now.revision.saturating_add(1),
            resumed_by: None,
            ..asked.clone()
        };
        records.extend(record(PAUSED_JOURNEY, paused.journey, Some(&paused)));
        Ok(Pauses::Now(records))
    }

    /// `records` written with `activation` at its next revision, in one
    /// write, and every waiter on the debugger told.
    fn debugger_written(
        &self,
        mut activation: Activation,
        mut records: Records,
    ) -> Result<(), PersistError> {
        activation.revision = activation.revision.saturating_add(1);
        records.extend(record(DEBUGGER, ONE, Some(&activation)));
        let tables = (&self.administration, &self.administration_columns);
        self.indexed(tables, records)?;
        self.watch.moved(&[watch::Change {
            watched: Watched::Debugger,
            at: Some(activation.revision),
            own: None,
        }]);
        Ok(())
    }

    /// Up to `most` paused Journeys `index` finds at the places `from`.
    fn found(
        &self,
        index: (&str, &str),
        from: (u64, u64),
        most: u32,
        paused: &mut Vec<PausedJourney>,
    ) -> Result<(), PersistError> {
        let found = self.administration_columns.find(
            &self.administration,
            index,
            &[],
            Some(from),
            (most, false),
        )?;
        for journey in found {
            paused.extend(self.paused_journey(journey)?);
        }
        Ok(())
    }

    fn breakpoints_set(&self) -> Result<Vec<u128>, PersistError> {
        self.administration_columns
            .find(&self.administration, BY_SET, &[], None, (u32::MAX, false))
    }

    fn activation(&self) -> Result<Activation, PersistError> {
        self.debugger_record(DEBUGGER, ONE)
            .map(Option::unwrap_or_default)
    }

    fn breakpoint(&self, id: u128) -> Result<Option<Breakpoint>, PersistError> {
        self.debugger_record(BREAKPOINT, id)
    }

    fn paused_journey(&self, journey: u128) -> Result<Option<PausedJourney>, PersistError> {
        self.debugger_record(PAUSED_JOURNEY, journey)
    }

    fn debugger_record<T: Form>(&self, kind: &str, id: u128) -> Result<Option<T>, PersistError> {
        self.administration
            .get(kind, &id.to_be_bytes())?
            .map(|bytes| T::from_bytes(&bytes))
            .transpose()
            .map_err(PersistError::from)
    }
}

/// What becomes of a Journey that reached a breakpoint.
enum Pauses {
    /// It pauses: the records to write.
    Now(Records),
    /// It is paused already.
    Already,
    /// It passes.
    Passes,
}
