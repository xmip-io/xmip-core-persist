//! What each request on the wire asks, in the words the Storage plane's
//! admission reads (`identity::authorize::plane`): whether it reads or writes, and
//! the operation it is.

use super::Request;

impl Request {
    /// Authorize every primitive in a combined request before doing any work.
    pub(crate) fn operations(&self) -> [Option<(&'static str, &'static str)>; 3] {
        match self {
            Self::ReadTurn(..) => [
                Some(("read", "read_heads")),
                Some(("read", "read_instance_for")),
                None,
            ],
            Self::HandOnRead(..) => [
                Some(("write", "hand_on")),
                Some(("read", "read_heads")),
                None,
            ],
            Self::ClaimRead(.., instance) => [
                Some(("write", "claim")),
                Some(("read", "read_claimed")),
                instance.map(|_| ("read", "read_instance_for")),
            ],
            _ => [Some(self.operation()), None, None],
        }
    }

    /// What it does — `read` or `write` — and the operation, as the
    /// Storage plane's rules name it.
    pub(crate) const fn operation(&self) -> (&'static str, &'static str) {
        match self {
            Self::WriteChunk(_) => ("write", "write_chunk"),
            Self::ReadChunk(..) => ("read", "read_chunk"),
            Self::WriteMessage(_) => ("write", "write_message"),
            Self::HasPublication(_) => ("read", "has_publication"),
            Self::ReadMessage(_) => ("read", "read_message"),
            Self::WriteJourney(_) => ("write", "write_journey"),
            Self::ReadJourney(_) => ("read", "read_journey"),
            Self::ReadJourneyStanding(_) => ("read", "read_journey_standing"),
            Self::ReadJourneyEntry(..) => ("read", "read_journey_entry"),
            // A claim asked ahead of its sync is a claim, admitted as one.
            Self::Claim(..) | Self::ClaimAhead(..) | Self::Reserve(..) => ("write", "claim"),
            Self::ClaimRead(..) => ("write", "claim_read"),
            Self::Renew(..) => ("write", "renew"),
            Self::Release(_) => ("write", "release"),
            Self::HandOn(_) | Self::HandOnRead(..) => ("write", "hand_on"),
            Self::WriteAudit(_) => ("write", "write_audit"),
            Self::KeepAudit(..) => ("write", "keep_audit"),
            Self::ReadKeptAudit(_) => ("read", "read_kept_audit"),
            Self::WriteScopePause(_) => ("write", "write_scope_pause"),
            Self::ReadScopePauses(_) => ("read", "read_scope_pauses"),
            Self::RemoveScopePause(_) => ("write", "remove_scope_pause"),
            Self::WriteSubscriptionState(_) => ("write", "write_subscription_state"),
            Self::ReadSubscriptionState(_) => ("read", "read_subscription_state"),
            Self::Publish(_) | Self::PublishSource(..) => ("write", "publish"),
            Self::StageRecord(..) => ("write", "stage-record"),
            Self::PublishInline(..) => ("write", "publish-inline"),
            Self::TurnInline(..) => ("write", "turn-inline"),
            Self::Prepare(..) => ("write", "prepare-child"),
            Self::Seal(..) => ("write", "seal-batch"),
            Self::ReceiveInput(_) => ("write", "receive-input"),
            Self::PrepareChunk(_, _) => ("write", "prepare-chunk"),
            Self::ReleaseThrough(_) => ("write", "release-through"),
            Self::ReleasePage => ("write", "release-page"),
            Self::RenewRecords(..) => ("write", "renew-records"),
            Self::DiscardRecord(..) => ("write", "discard-record"),
            Self::PublishBatch(..) | Self::PublishRecords(..) | Self::PublishInputs(_) => {
                ("write", "publish-batch")
            }
            Self::ReadHeld(..) => ("read", "read_held"),
            Self::ReadHead(..) => ("read", "read_head"),
            Self::ReadHeads(..) => ("read", "read_heads"),
            Self::ReadDead(..) => ("read", "read_dead"),
            Self::ReadDeadMessage(..) => ("read", "read_dead_message"),
            Self::Replay(_) => ("write", "replay"),
            Self::Query(_) => ("read", "query"),
            Self::WriteStream(..) => ("write", "write_stream"),
            Self::ReadStream(_) => ("read", "read_stream"),
            Self::ReadKeptAuditChunk(..) => ("read", "read_kept_audit_chunk"),
            Self::ReadKeptAuditStream(..) => ("read", "read_kept_audit_stream"),
            Self::ArchivedAudit(_) => ("read", "archived_audit"),
            Self::ReadFailed(..) => ("read", "read_failed"),
            Self::ReadDue(..) => ("read", "read_due"),
            Self::Standing => ("read", "standing"),
            Self::Follow(..) => ("read", "follow"),
            Self::Turn(_) => ("write", "turn"),
            Self::ReadInstance(_) => ("read", "read_instance"),
            Self::ReadTurn(..) => ("read", "read_turn"),
            Self::ReadInstanceFor(..) => ("read", "read_instance_for"),
            Self::ReadProcessPopulation(..) => ("read", "read_process_population"),
            Self::IndexProcessLife(..) => ("write", "index_process_life"),
            Self::ReadInstanceKey(_) => ("read", "read_instance_key"),
            Self::ReadCheckpoint(_) => ("read", "read_checkpoint"),
            Self::ReadHop(_) => ("read", "read_hop"),
            Self::WriteSecret(_) => ("write", "write_secret"),
            Self::ReadSecret(_) => ("read", "read_secret"),
            Self::ListSecrets => ("read", "list_secrets"),
            Self::Wait(..) => ("read", "wait_queues"),
            Self::EndWait(_) => ("read", "end_wait"),
            Self::ReadClaimed(..) => ("read", "read_claimed"),
            Self::AskAct(_) => ("write", "ask_act"),
            Self::DecideAct(..) => ("write", "decide_act"),
            Self::ReadActs(..) => ("read", "read_acts"),
            Self::WriteMember(_) => ("write", "write_member"),
            Self::ReadMembers => ("read", "read_members"),
            Self::ChangeDebugger(_) => ("write", "change_debugger"),
            Self::ReadDebugger(_) => ("read", "read_debugger"),
            Self::Standbys => ("read", "standbys"),
            Self::WriteCrossings(_) => ("write", "write_crossings"),
            Self::TurnSummary(..) => ("write", "turn_summary"),
            Self::ReadCrossings => ("read", "read_crossings"),
        }
    }
}
