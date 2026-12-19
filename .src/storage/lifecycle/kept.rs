//! Lifecycle projections written inside the Instance's atomic, conditional turn.

use codec::form::Form;

use super::{Completions, DAY, InstanceLife, LifeState, ProcessPopulation};
use crate::storage::columns::Columns;
use crate::storage::commit::Batch;
use crate::storage::instance::InstanceWrite;
use crate::storage::record::malformed;
use crate::storage::row::Value;
use crate::storage::schema::Database;
use crate::{EncryptedStore, Engine, PersistError};

pub(crate) const LIFE: &str = "process-lifecycle";
pub(crate) const POPULATION: &str = "process-population";
pub(crate) const COMPLETIONS: &str = "process-completions";

fn daily(definition: u128, day: u64) -> u128 {
    crate::storage::named(&format!("xmip:process-history:{definition:032x}:{day}"))
}

pub(crate) fn record<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    write: &InstanceWrite,
) -> Result<(), PersistError> {
    let at = batch.timestamp();
    record_at(store, batch, write, at)
}

fn record_at<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    write: &InstanceWrite,
    at: u64,
) -> Result<(), PersistError> {
    let Some(mut facts) = write.life else {
        return Ok(());
    };
    if matches!(facts.state, LifeState::Completed | LifeState::Dismissed) {
        facts.stopped = Some(at);
    }
    let after = &facts;
    if matches!(after.state, LifeState::Completed | LifeState::Dismissed) != write.record.ended
        || (!write.record.ended && after.stopped.is_some())
    {
        return Err(malformed(
            "Instance lifecycle disagrees with its terminal state",
        ));
    }
    let before = batch
        .read(store, LIFE, &write.record.instance.to_be_bytes())?
        .map(|bytes| InstanceLife::from_bytes(&bytes))
        .transpose()?;
    if let Some(before) = &before {
        if before.definition != after.definition || before.started != after.started {
            return Err(malformed("Instance lifecycle identity changed"));
        }
        if matches!(before.state, LifeState::Completed | LifeState::Dismissed) {
            return Err(malformed("a terminal Instance cannot be turned again"));
        }
    }
    let key = after.definition.to_be_bytes();
    let mut population = if let Some(bytes) = batch.read(store, POPULATION, &key)? {
        ProcessPopulation::from_bytes(&bytes)?
    } else {
        // Once per definition, before its first captured write. An existing
        // Instance population cannot silently become an all-zero baseline.
        let existing = Columns::of(Database::Runtime).find(
            store,
            ("process_instance", "process_instance_work_process"),
            &[Value::Text(write.record.work_process.clone())],
            None,
            (1, false),
        )?;
        ProcessPopulation {
            complete: existing.is_empty() && write.over == 0,
            // An empty retained index cannot prove that older completions
            // were never cleaned up before this feature started capturing.
            history_complete: false,
            since: batch.timestamp(),
            ..ProcessPopulation::default()
        }
    };
    if before.is_none() && write.over > 0 {
        population.complete = false;
    }
    population.changed(before.as_ref(), after);
    batch.record(POPULATION, after.definition, &population);
    batch.record(LIFE, write.record.instance, after);
    if after.state == LifeState::Completed {
        let day = after.stopped.unwrap_or_default() / DAY;
        let id = daily(after.definition, day);
        let mut completed = batch
            .read(store, COMPLETIONS, &id.to_be_bytes())?
            .map(|bytes| Completions::from_bytes(&bytes))
            .transpose()?
            .unwrap_or_default();
        completed.completed(after);
        batch.record(COMPLETIONS, id, &completed);
    }
    Ok(())
}

pub(crate) fn read<R: Engine>(
    store: &EncryptedStore<R>,
    definition: u128,
    day: Option<u64>,
) -> Result<Option<ProcessPopulation>, PersistError> {
    let view = store.viewed()?;
    let Some(bytes) = view.get(POPULATION, &definition.to_be_bytes())? else {
        return Ok(None);
    };
    let mut population = ProcessPopulation::from_bytes(&bytes)?;
    if let Some(day) = day {
        for day in day.saturating_sub(29)..=day {
            if let Some(bytes) = view.get(COMPLETIONS, &daily(definition, day).to_be_bytes())? {
                population
                    .days
                    .push((day, Completions::from_bytes(&bytes)?));
            }
        }
    }
    drop(view);
    Ok(Some(population))
}

/// A migration's version-checked observations, without executing a business turn.
/// The trusted Work Process reader seals only after exhausting its retained index.
pub(crate) fn index<R: Engine>(
    store: &EncryptedStore<R>,
    batch: &mut Batch<'_>,
    records: &[super::LifeIndex],
    finish: Option<u128>,
) -> Result<bool, PersistError> {
    if records.len() > 256 {
        return Err(malformed(
            "a lifecycle backfill batch exceeds 256 Instances",
        ));
    }
    let mut found = Vec::with_capacity(records.len());
    for indexed in records {
        let current = batch
            .read(
                store,
                crate::storage::instance::INSTANCE,
                &indexed.instance.to_be_bytes(),
            )?
            .map(|bytes| crate::storage::InstanceRecord::from_bytes(&bytes))
            .transpose()?;
        if current
            .as_ref()
            .is_some_and(|record| record.turns != indexed.over)
        {
            return Ok(false);
        }
        found.push(current);
    }
    for (indexed, current) in records.iter().zip(found) {
        let Some(current) = current else { continue };
        if batch
            .read(store, LIFE, &indexed.instance.to_be_bytes())?
            .is_some()
        {
            continue;
        }
        let at = current.updated_unix_nanos;
        record_at(
            store,
            batch,
            &InstanceWrite {
                over: current.turns,
                record: current,
                life: Some(indexed.life),
            },
            at,
        )?;
    }
    if let Some(definition) = finish {
        let mut population = batch
            .read(store, POPULATION, &definition.to_be_bytes())?
            .map(|bytes| ProcessPopulation::from_bytes(&bytes))
            .transpose()?
            .unwrap_or_else(|| ProcessPopulation {
                since: batch.timestamp(),
                ..ProcessPopulation::default()
            });
        population.complete = true;
        batch.record(POPULATION, definition, &population);
    }
    Ok(true)
}
