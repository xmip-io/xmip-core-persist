//! Durable Work Process lifecycle facts, apart from detailed Instance bodies.
//! Updated by the same conditional hand-on as the Instance (problem 674).

use codec::cursor::Cursor;
use codec::form::Form;
use codec::writer::ByteWriter;

pub(crate) mod kept;
pub(crate) use kept::{read, record};

/// Nanoseconds in a UTC day; history periods have explicit UTC boundaries.
pub const DAY: u64 = 86_400_000_000_000;

/// A durable state; a suspended Instance remains active until dismissed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LifeState {
    #[default]
    Running,
    Waiting,
    Suspended,
    Completed,
    Dismissed,
}

impl LifeState {
    const fn number(self) -> u8 {
        match self {
            Self::Running => 0,
            Self::Waiting => 1,
            Self::Suspended => 2,
            Self::Completed => 3,
            Self::Dismissed => 4,
        }
    }
}

/// The compact facts of one Instance. Its identifier is its storage key.
/// Completion facts survive removal of the detailed Instance body.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InstanceLife {
    /// The configured cluster's Work Process queue, independent of its node.
    pub definition: u128,
    pub state: LifeState,
    pub started: u64,
    /// Storage's completion/dismissal stamp; supplied values are replaced.
    pub stopped: Option<u64>,
}

impl Form for InstanceLife {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.definition);
        out.byte(self.state.number());
        out.u64_be(self.started);
        codec::field::optional(out, self.stopped.as_ref(), |out, time| {
            out.u64_be(*time);
        });
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        let definition = cursor.u128_be()?;
        let state = match cursor.byte()? {
            0 => LifeState::Running,
            1 => LifeState::Waiting,
            2 => LifeState::Suspended,
            3 => LifeState::Completed,
            4 => LifeState::Dismissed,
            other => {
                return Err(codec::CodecError::new(format!(
                    "no lifecycle state {other}"
                )));
            }
        };
        Ok(Self {
            definition,
            state,
            started: cursor.u64_be()?,
            stopped: codec::field::read_optional(cursor, Cursor::u64_be)?,
        })
    }
}

/// A completion population, not a rate. Duration is elapsed time, waits included.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Completions {
    pub count: u64,
    /// Only completions with valid start and stop times enter duration statistics.
    pub timed: u64,
    pub duration_nanos: u128,
    pub shortest_nanos: u64,
    pub longest_nanos: u64,
}

impl Completions {
    pub(crate) fn completed(&mut self, life: &InstanceLife) {
        self.count = self.count.saturating_add(1);
        if let Some(duration) = life.stopped.and_then(|stop| stop.checked_sub(life.started))
            && life.started > 0
        {
            self.shortest_nanos = if self.timed == 0 {
                duration
            } else {
                self.shortest_nanos.min(duration)
            };
            self.longest_nanos = self.longest_nanos.max(duration);
            self.duration_nanos = self.duration_nanos.saturating_add(u128::from(duration));
            self.timed = self.timed.saturating_add(1);
        }
    }
}

impl Form for Completions {
    fn write(&self, out: &mut Vec<u8>) {
        out.u64_be(self.count);
        out.u64_be(self.timed);
        out.u128_be(self.duration_nanos);
        out.u64_be(self.shortest_nanos);
        out.u64_be(self.longest_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            count: cursor.u64_be()?,
            timed: cursor.u64_be()?,
            duration_nanos: cursor.u128_be()?,
            shortest_nanos: cursor.u64_be()?,
            longest_nanos: cursor.u64_be()?,
        })
    }
}

/// One definition's materialized population. A read costs one record, regardless
/// of the number of Instances. Unknown legacy coverage is never presented as zero.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProcessPopulation {
    pub complete: bool,
    /// False for stores whose older, already-cleaned-up history cannot be recovered.
    pub history_complete: bool,
    pub since: u64,
    pub running: u64,
    pub waiting: u64,
    pub suspended: u64,
    pub dismissed: u64,
    pub completed: Completions,
    /// Recent UTC-day completion buckets, attached only to a read response.
    pub days: Vec<(u64, Completions)>,
}

impl ProcessPopulation {
    fn standing(&mut self, state: LifeState) -> Option<&mut u64> {
        match state {
            LifeState::Running => Some(&mut self.running),
            LifeState::Waiting => Some(&mut self.waiting),
            LifeState::Suspended => Some(&mut self.suspended),
            LifeState::Dismissed => Some(&mut self.dismissed),
            LifeState::Completed => None,
        }
    }

    pub(crate) fn changed(&mut self, before: Option<&InstanceLife>, after: &InstanceLife) {
        if let Some(before) = before
            && let Some(count) = self.standing(before.state)
        {
            *count = count.saturating_sub(1);
        }
        if let Some(count) = self.standing(after.state) {
            *count = count.saturating_add(1);
        } else if before.is_none_or(|before| before.state != LifeState::Completed) {
            self.completed.completed(after);
        }
    }
}

impl Form for ProcessPopulation {
    fn write(&self, out: &mut Vec<u8>) {
        out.byte(u8::from(self.complete));
        out.byte(u8::from(self.history_complete));
        out.u64_be(self.since);
        for count in [self.running, self.waiting, self.suspended, self.dismissed] {
            out.u64_be(count);
        }
        self.completed.write(out);
        codec::field::many(out, &self.days, |out, (day, completed)| {
            out.u64_be(*day);
            completed.write(out);
        });
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            complete: cursor.byte()? != 0,
            history_complete: cursor.byte()? != 0,
            since: cursor.u64_be()?,
            running: cursor.u64_be()?,
            waiting: cursor.u64_be()?,
            suspended: cursor.u64_be()?,
            dismissed: cursor.u64_be()?,
            completed: Completions::read(cursor)?,
            days: codec::field::read_many(cursor, |cursor| {
                Ok((cursor.u64_be()?, Completions::read(cursor)?))
            })?,
        })
    }
}

/// A retained Instance described by a migration reader at exactly this turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifeIndex {
    pub instance: u128,
    pub over: u64,
    pub life: InstanceLife,
}

impl Form for LifeIndex {
    fn write(&self, out: &mut Vec<u8>) {
        out.u128_be(self.instance);
        out.u64_be(self.over);
        self.life.write(out);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            instance: cursor.u128_be()?,
            over: cursor.u64_be()?,
            life: InstanceLife::read(cursor)?,
        })
    }
}
