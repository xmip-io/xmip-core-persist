//! How a question is written to a Storage node and read back: each
//! [`Ask`] by its number, then its values, and a [`Query`] after it, how
//! many of its answers and in what order.

use codec::CodecError;
use codec::cursor::Cursor;
use codec::field;
use codec::form::Form;
use codec::writer::ByteWriter;

use super::super::hop::Step;
use super::super::record::AdministrationKind;
use super::{Ask, Query, Span};

impl Form for Span {
    fn write(&self, out: &mut Vec<u8>) {
        out.u64_be(self.from_unix_nanos);
        out.u64_be(self.to_unix_nanos);
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            from_unix_nanos: cursor.u64_be()?,
            to_unix_nanos: cursor.u64_be()?,
        })
    }
}

impl Form for Ask {
    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::MessagesInState { state, updated } => {
                out.byte(1);
                field::text(out, state);
                updated.write(out);
            }
            Self::MessagesAtSendPort { send_port, state } => {
                out.byte(2);
                field::text(out, send_port);
                field::text(out, state);
            }
            Self::JourneysAfter { journey: id }
            | Self::JourneysHolding { message: id }
            | Self::MessagesAfter { message: id }
            | Self::AuditOfJourney { journey: id }
            | Self::AuditOfMessage { message: id }
            | Self::AuditOfStream { stream: id }
            | Self::HopsOf { message: id } => {
                out.byte(self.number());
                out.u128_be(*id);
            }
            Self::HopsAt {
                step,
                definition,
                at,
            } => {
                out.byte(self.number());
                step.write(out);
                field::text(out, definition);
                at.write(out);
            }
            Self::MessagesCreated { created: span }
            | Self::AuditOccurred { occurred: span }
            | Self::AuditFailed { occurred: span } => {
                out.byte(self.number());
                span.write(out);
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
            } => {
                out.byte(self.number());
                field::text(out, text);
                span.write(out);
            }
            Self::Held { queue, held: span }
            | Self::DeadMessages {
                queue,
                queued: span,
            } => {
                out.byte(self.number());
                out.u128_be(*queue);
                span.write(out);
            }
            Self::AdministrationUpdated { kind, updated } => {
                out.byte(16);
                kind.write(out);
                updated.write(out);
            }
            Self::InstancesOf { work_process } => {
                out.byte(self.number());
                field::text(out, work_process);
            }
            Self::AuditChain { writer, from } => {
                out.byte(self.number());
                field::text(out, writer);
                out.u64_be(*from);
            }
        }
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(match cursor.byte()? {
            1 => Self::MessagesInState {
                state: field::read_text(cursor)?,
                updated: Span::read(cursor)?,
            },
            2 => Self::MessagesAtSendPort {
                send_port: field::read_text(cursor)?,
                state: field::read_text(cursor)?,
            },
            3 => Self::JourneysAfter {
                journey: cursor.u128_be()?,
            },
            4 => Self::JourneysHolding {
                message: cursor.u128_be()?,
            },
            5 => Self::MessagesCreated {
                created: Span::read(cursor)?,
            },
            6 => Self::MessagesFromParty {
                party: field::read_text(cursor)?,
                created: Span::read(cursor)?,
            },
            7 => Self::MessagesOfContract {
                contract: field::read_text(cursor)?,
                created: Span::read(cursor)?,
            },
            8 => Self::MessagesAfter {
                message: cursor.u128_be()?,
            },
            9 => Self::Held {
                queue: cursor.u128_be()?,
                held: Span::read(cursor)?,
            },
            10 => Self::DeadMessages {
                queue: cursor.u128_be()?,
                queued: Span::read(cursor)?,
            },
            11 => Self::AuditOccurred {
                occurred: Span::read(cursor)?,
            },
            12 => Self::AuditOfJourney {
                journey: cursor.u128_be()?,
            },
            13 => Self::AuditOfMessage {
                message: cursor.u128_be()?,
            },
            14 => Self::AuditOfArtifact {
                artifact: field::read_text(cursor)?,
                occurred: Span::read(cursor)?,
            },
            15 => Self::AuditFailed {
                occurred: Span::read(cursor)?,
            },
            16 => Self::AdministrationUpdated {
                kind: AdministrationKind::read(cursor)?,
                updated: Span::read(cursor)?,
            },
            17 => Self::AuditOfStream {
                stream: cursor.u128_be()?,
            },
            18 => Self::AuditChain {
                writer: field::read_text(cursor)?,
                from: cursor.u64_be()?,
            },
            19 => Self::InstancesOf {
                work_process: field::read_text(cursor)?,
            },
            20 => Self::HopsOf {
                message: cursor.u128_be()?,
            },
            21 => Self::HopsAt {
                step: Step::read(cursor)?,
                definition: field::read_text(cursor)?,
                at: Span::read(cursor)?,
            },
            other => return Err(CodecError::new(format!("no question is numbered {other}"))),
        })
    }
}

impl Ask {
    /// Its number on the wire.
    const fn number(&self) -> u8 {
        match self {
            Self::MessagesInState { .. } => 1,
            Self::MessagesAtSendPort { .. } => 2,
            Self::JourneysAfter { .. } => 3,
            Self::JourneysHolding { .. } => 4,
            Self::MessagesCreated { .. } => 5,
            Self::MessagesFromParty { .. } => 6,
            Self::MessagesOfContract { .. } => 7,
            Self::MessagesAfter { .. } => 8,
            Self::Held { .. } => 9,
            Self::DeadMessages { .. } => 10,
            Self::AuditOccurred { .. } => 11,
            Self::AuditOfJourney { .. } => 12,
            Self::AuditOfMessage { .. } => 13,
            Self::AuditOfArtifact { .. } => 14,
            Self::AuditFailed { .. } => 15,
            Self::AdministrationUpdated { .. } => 16,
            Self::AuditOfStream { .. } => 17,
            Self::AuditChain { .. } => 18,
            Self::InstancesOf { .. } => 19,
            Self::HopsOf { .. } => 20,
            Self::HopsAt { .. } => 21,
        }
    }
}

impl Form for Query {
    fn write(&self, out: &mut Vec<u8>) {
        self.ask.write(out);
        out.u32_be(self.most);
        out.byte(u8::from(self.newest_first));
    }

    fn read(cursor: &mut Cursor<'_>) -> codec::Result<Self> {
        Ok(Self {
            ask: Ask::read(cursor)?,
            most: cursor.u32_be()?,
            newest_first: cursor.byte()? != 0,
        })
    }
}
