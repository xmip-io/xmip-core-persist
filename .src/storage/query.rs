//! What Xmip Storage is asked to find (proposed 2026-10-09): one typed
//! question per searchable table, each over one of its indexes
//! (`super::schema::searchable`), answered with the identifiers of the
//! records found, which the caller reads as it reads any record.
//!
//! A name or an identifier is asked as the caller has it and found by
//! equality, as its column keeps it, in the clear; never by a pattern. A
//! time is a span, both ends included.

use super::hop::Step;
use super::record::AdministrationKind;
use super::row::Value;
use super::schema::Database;

mod form;

/// From one time to another, both included, in nanoseconds since the Unix
/// epoch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Span {
    pub from_unix_nanos: u64,
    pub to_unix_nanos: u64,
}

impl Span {
    /// All of time.
    pub const ALL: Self = Self {
        from_unix_nanos: 0,
        to_unix_nanos: u64::MAX,
    };
}

/// What is asked, of which table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ask {
    /// Messages whose Journey is in a state, by when it was last written.
    MessagesInState { state: String, updated: Span },
    /// Messages bound for a Send Port whose Journey is in a state.
    MessagesAtSendPort { send_port: String, state: String },
    /// Journeys a Journey caused.
    JourneysAfter { journey: u128 },
    /// Journeys holding a Message last.
    JourneysHolding { message: u128 },
    /// Messages by when they were written.
    MessagesCreated { created: Span },
    /// Messages from a Party, by when they were written.
    MessagesFromParty { party: String, created: Span },
    /// Messages read by a contract, by when they were written.
    MessagesOfContract { contract: String, created: Span },
    /// Messages made from a Message.
    MessagesAfter { message: u128 },
    /// What a queue holds, by when it was held.
    Held { queue: u128, held: Span },
    /// What a Dead Message Queue keeps, by when it was queued.
    DeadMessages { queue: u128, queued: Span },
    /// Audit records by when they happened.
    AuditOccurred { occurred: Span },
    /// Audit records about a Journey.
    AuditOfJourney { journey: u128 },
    /// Audit records about a Message.
    AuditOfMessage { message: u128 },
    /// Audit records about an artifact, by when they happened.
    AuditOfArtifact { artifact: String, occurred: Span },
    /// Failures, by when they happened.
    AuditFailed { occurred: Span },
    /// Audit records carrying a Stream (ADR-0070).
    AuditOfStream { stream: u128 },
    /// A writer's audit chain in its order, from the number `from` on
    /// (ADR-0070 clause 5).
    AuditChain { writer: String, from: u64 },
    /// Administration records of a kind, by when they were last written.
    AdministrationUpdated {
        kind: AdministrationKind,
        updated: Span,
    },
    /// A Work Process's Instances, by when each was last written.
    InstancesOf { work_process: String },
    /// Every step a Message took, by when (`super::hop`).
    HopsOf { message: u128 },
    /// The steps of one kind a Definition took — the Messages a Receive
    /// Location received or a Send Location sent — by when.
    HopsAt {
        step: Step,
        definition: String,
        at: Span,
    },
}

/// A question, and how many of its answers, in what order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub ask: Ask,
    pub most: u32,
    /// The index's order reversed: the newest first, where it ends in a
    /// time.
    pub newest_first: bool,
}

/// How a question is answered: which database, table and index, the
/// values its first columns equal, and the span of the next.
pub(crate) struct Plan {
    pub(crate) database: Database,
    pub(crate) table: &'static str,
    pub(crate) index: &'static str,
    pub(crate) equal: Vec<Value>,
    pub(crate) range: Option<(u64, u64)>,
}

impl Ask {
    /// How it is answered.
    pub(crate) fn plan(&self) -> Plan {
        let (database, table, index) = self.index();
        let (equal, span) = self.values();
        Plan {
            database,
            table,
            index,
            equal,
            range: span.map(|span| (span.from_unix_nanos, span.to_unix_nanos)),
        }
    }

    /// The index it reads: its database, its table and its name.
    const fn index(&self) -> (Database, &'static str, &'static str) {
        use Database::{Administration, Audit, Runtime};
        match self {
            Self::MessagesInState { .. } => (Runtime, "journey", "journey_state"),
            Self::MessagesAtSendPort { .. } => (Runtime, "journey", "journey_send_port"),
            Self::JourneysAfter { .. } => (Runtime, "journey", "journey_previous"),
            Self::JourneysHolding { .. } => (Runtime, "journey", "journey_message"),
            Self::MessagesCreated { .. } => (Runtime, "message", "message_created"),
            Self::MessagesFromParty { .. } => (Runtime, "message", "message_party"),
            Self::MessagesOfContract { .. } => (Runtime, "message", "message_contract"),
            Self::MessagesAfter { .. } => (Runtime, "message", "message_previous"),
            Self::Held { .. } => (Runtime, "held", "held_time"),
            Self::DeadMessages { .. } => (Runtime, "dead_message", "dead_message_time"),
            Self::AuditOccurred { .. } => (Audit, "audit", "audit_occurred"),
            Self::AuditOfJourney { .. } => (Audit, "audit", "audit_journey"),
            Self::AuditOfMessage { .. } => (Audit, "audit", "audit_message"),
            Self::AuditOfArtifact { .. } => (Audit, "audit", "audit_artifact"),
            Self::AuditFailed { .. } => (Audit, "audit", "audit_failed"),
            Self::AuditOfStream { .. } => (Audit, "audit_stream", "audit_stream_stream"),
            Self::AuditChain { .. } => (Audit, "audit", "audit_chain"),
            Self::AdministrationUpdated { .. } => {
                (Administration, "administration", "administration_updated")
            }
            Self::InstancesOf { .. } => {
                (Runtime, "process_instance", "process_instance_work_process")
            }
            Self::HopsOf { .. } => (Runtime, "journey_hop", "journey_hop_message"),
            Self::HopsAt { .. } => (Runtime, "journey_hop", "journey_hop_definition"),
        }
    }

    /// The values its index's first columns equal, and the span of the
    /// next where it asks one.
    fn values(&self) -> (Vec<Value>, Option<Span>) {
        let name = |text: &str| Value::Text(text.to_owned());
        match self {
            Self::MessagesInState { state, updated } => (vec![name(state)], Some(*updated)),
            Self::MessagesAtSendPort { send_port, state } => {
                (vec![name(send_port), name(state)], None)
            }
            Self::JourneysAfter { journey: id }
            | Self::JourneysHolding { message: id }
            | Self::MessagesAfter { message: id }
            | Self::AuditOfJourney { journey: id }
            | Self::AuditOfMessage { message: id }
            | Self::AuditOfStream { stream: id }
            | Self::HopsOf { message: id } => (vec![Value::Id(*id)], None),
            Self::HopsAt {
                step,
                definition,
                at,
            } => (
                vec![Value::Text(step.word().to_string()), name(definition)],
                Some(*at),
            ),
            Self::MessagesCreated { created: span } | Self::AuditOccurred { occurred: span } => {
                (Vec::new(), Some(*span))
            }
            Self::MessagesFromParty {
                party: text,
                created: span,
            }
            | Self::MessagesOfContract {
                contract: text,
                created: span,
            }
            | Self::AuditOfArtifact {
                artifact: text,
                occurred: span,
            } => (vec![name(text)], Some(*span)),
            Self::InstancesOf { work_process } => (vec![name(work_process)], None),
            Self::Held { queue, held: span }
            | Self::DeadMessages {
                queue,
                queued: span,
            } => (vec![Value::Id(*queue)], Some(*span)),
            Self::AuditFailed { occurred } => (vec![Value::Flag(true)], Some(*occurred)),
            // A span of numbers: the index's next column is the number.
            Self::AuditChain { writer, from } => {
                let numbers = Span {
                    from_unix_nanos: *from,
                    to_unix_nanos: u64::MAX,
                };
                (vec![name(writer)], Some(numbers))
            }
            Self::AdministrationUpdated { kind, updated } => {
                (vec![Value::Text(kind.word().to_string())], Some(*updated))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use codec::form::Form;

    use super::*;
    use crate::storage::columns::table;

    #[test]
    fn every_question_names_an_index_of_its_table_and_comes_back_from_its_bytes() {
        let span = Span::ALL;
        let asks = [
            Ask::MessagesInState {
                state: "Failed".to_string(),
                updated: span,
            },
            Ask::MessagesAtSendPort {
                send_port: "Billing".to_string(),
                state: "Active".to_string(),
            },
            Ask::JourneysAfter { journey: 1 },
            Ask::JourneysHolding { message: 2 },
            Ask::MessagesCreated { created: span },
            Ask::MessagesFromParty {
                party: "partner-x".to_string(),
                created: span,
            },
            Ask::MessagesOfContract {
                contract: "Order".to_string(),
                created: span,
            },
            Ask::MessagesAfter { message: 3 },
            Ask::Held {
                queue: 4,
                held: span,
            },
            Ask::DeadMessages {
                queue: 5,
                queued: span,
            },
            Ask::AuditOccurred { occurred: span },
            Ask::AuditOfJourney { journey: 6 },
            Ask::AuditOfMessage { message: 7 },
            Ask::AuditOfArtifact {
                artifact: "OrdersIn".to_string(),
                occurred: span,
            },
            Ask::AuditFailed { occurred: span },
            Ask::AuditOfStream { stream: 8 },
            Ask::AuditChain {
                writer: "xmip".to_string(),
                from: 1,
            },
            Ask::AdministrationUpdated {
                kind: AdministrationKind::Operator,
                updated: span,
            },
            Ask::InstancesOf {
                work_process: "Order in parts".to_string(),
            },
            Ask::HopsOf { message: 9 },
            Ask::HopsAt {
                step: Step::Sent,
                definition: "Billing".to_string(),
                at: span,
            },
        ];
        for ask in asks {
            let plan = ask.plan();
            let table = table(plan.database, plan.table).expect("a table");
            let index = table.indexes.iter().find(|i| i.name == plan.index);
            let index = index.expect("an index of it");
            let ranged = usize::from(plan.range.is_some());
            assert!(plan.equal.len() + ranged <= index.columns.len(), "{ask:?}");
            let query = Query {
                ask,
                most: 9,
                newest_first: true,
            };
            assert_eq!(Query::from_bytes(&query.bytes()).expect("read"), query);
        }
    }
}
