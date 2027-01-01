//! A node reaching Xmip Storage: the Storage nodes its configuration lists,
//! round robin, over Xmip's own mutual TLS (`deployment-model.md` section 7:
//! *the node's configuration lists their addresses … and the node tries
//! them round robin*; ADR-0063, amendment 2026-10-01).
//!
//! **Round robin.** Each request goes to the next Storage node in the list,
//! so the load is spread over them, the turn taken from the cluster's one
//! rotation (`cluster::Rotation`; ADR-0056, amendment 2026-11-13), which
//! placement takes its turns from too. **More than one is the safety** (the
//! owner, 2026-10-01): a request the node it went to does not answer — it
//! refused the connection, the connection broke, nothing came back within
//! the time — is asked of the next, and so on round the list once, so a
//! Storage node that stops stops no work while another is left
//! (`deployment-model.md` section 9). One that did not answer is passed
//! over for a while — asked only after every other — so the requests after
//! it do not each wait on it again, the while counted on the monotonic
//! reading of the client's Clock (ADR-0068, amendment 2026-11-15). A
//! connection kept from before that
//! fails is opened once afresh on the same node before the next is tried,
//! since a Storage node that restarted ends every connection it had.
//!
//! **One statement, one Storage node** (the owner, 2026-10-03). A
//! statement — a receive cycle's chunks 1 to n, its Publication and its
//! Journeys — is asked of one Storage node throughout, chosen round robin
//! as it begins ([`super::XmipStorage::pinned`]). A standby refusing the
//! first Stream write can be passed over before any chunk is accepted.
//! Once started, its operations do not move on to
//! another node: the chunks are durable with the Publication's sync on the
//! node that took them, so a node that stops answering mid-statement fails
//! the statement, and the sender, never acknowledged, sends again.
//!
//! **Asking again is safe.** A request whose answer was lost may have been
//! done by the node that lost it; every operation is written to bear that.
//! A record is written under its own identifier, so writing it twice leaves
//! one; a Publication asked again writes nothing and answers as it stands,
//! by its Message, so a Message moved on since is not reset; a claim asked
//! again under the token it holds by is that claim; a hand-on asked again
//! after it was done is `true` and writes nothing, and is told from a claim
//! only given back; an audit record written twice is kept once, by its
//! identifier, by the audit keeper. And an operation that failed wrote
//! nothing of itself, so asking it again starts clean. A claim asked ahead
//! of its sync holds its connection until its second frame, the claim made
//! durable, is read (`ahead`; ADR-0018, amendment 2026-11-12).
//!
//! **A standby is passed over** (`super::standby`). Embedded Storage nodes
//! of one cluster are one primary and its standbys: a standby serves no
//! operation and says so, and is asked after every node that did not say
//! it; a new connection first asks what its Storage node is, so a standby
//! is not asked at all, nor a primary of an epoch before the latest one this
//! node met. A standby's connection is kept, and asked what its node is
//! again before it is used, so the standby succeeding a primary stopped in
//! order serves on it at once, held to its epoch, with no new handshake
//! (ADR-0056, amendment 2026-11-23). So a node asks the primary, and
//! whichever is promoted: at once from a primary stopped in order, or once
//! every one listed answers again. What it last came to with each is
//! [`StorageClient::reached`], which every surface shows; and whether each
//! follows the primary now is [`StorageClient::following`], from the
//! primary's one list, told through the waits it asks (`standbys`; open
//! problem 95), never from what a standby said when last asked.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use xcluster::Rotation;
use xcore::lock::Locked;
use xcore::{Clock, SystemClock};

use super::server::ALPN;
use super::standby::Bootstrap;
use super::wire::{self, Answer, Request};
use crate::PersistError;

mod administration;
mod ahead;
mod chunk;
mod claimed;
mod connected;
mod expected;
mod held;
mod instance;
mod node;
mod operations;
mod order;
mod records;
mod serving;
mod standbys;
mod statement;
mod taken;
mod waiting;

pub use statement::statement;

use node::Node;
use order::Order;

type Connection = tls::Guarded;

/// How a request is asked on a connection, and its answer read.
type Exchange<'a> = &'a dyn Fn(&mut Connection, &Request) -> std::io::Result<Answer>;

/// How long a Storage node that did not answer is passed over, asked only
/// when every other has failed too, before it is tried in its turn again,
/// where the node's `[tuning] storage_pass_over` does not say.
pub const PASS_OVER: Duration = Duration::from_secs(5);

/// What bounds each connect and each read, where the node's `[tuning]
/// storage_timeout` does not say.
pub const TIMEOUT: Duration = Duration::from_secs(5);

/// Why a Storage node did not answer a request.
#[derive(Debug)]
enum Asked {
    /// It is a standby, in its words.
    Standby(String),
    /// It could not be reached, or did not answer, in words.
    Failed(String),
}

impl std::fmt::Display for Asked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Standby(said) | Self::Failed(said) => f.write_str(said),
        }
    }
}

impl std::error::Error for Asked {}

/// What a node last came to with one Storage node: what every surface
/// shows of the Storage a node uses (`<node>/storage`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reached {
    /// The Storage node, as listed.
    pub address: String,
    /// Whether it answered the last request asked of it.
    pub answered: bool,
    /// Whether it said it is a standby.
    pub standby: bool,
    /// What it came to, in words.
    pub said: String,
    /// When, on the client's Clock's monotonic reading.
    pub at: i128,
}

/// Xmip Storage as a node reaches it: [`super::XmipStorage`] over the Storage
/// nodes, round robin, or over one of them for one statement.
pub struct StorageClient {
    nodes: Arc<[Node]>,
    /// Where the next round robin starts, shared by every clone.
    rotation: Arc<Rotation>,
    config: Arc<tls::ClientConfig>,
    timeout: Duration,
    pass_over: Duration,
    /// What a Storage node passed over is counted on.
    clock: Arc<dyn Clock>,
    /// The latest epoch a Storage node answered in: a primary of an earlier
    /// one is not asked (`super::standby`).
    epoch: Arc<AtomicU64>,
    /// The Storage node every operation goes to, for one statement.
    pinned: Option<statement::Pin>,
    /// Who follows the primary, as it last said, shared by every clone.
    standbys: Arc<standbys::Standbys>,
}

/// The Storage nodes as listed and how they are asked — never the client
/// configuration, which holds its identity's secret.
impl std::fmt::Debug for StorageClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let nodes: Vec<&str> = self
            .nodes
            .iter()
            .map(|node| node.address.as_str())
            .collect();
        formatter
            .debug_struct("StorageClient")
            .field("nodes", &nodes)
            .field("timeout", &self.timeout)
            .field("pass_over", &self.pass_over)
            .field("epoch", &self.epoch)
            .field("pinned", &self.pinned)
            .finish_non_exhaustive()
    }
}

impl StorageClient {
    /// A client of the Storage nodes at `nodes` — `host:port` each, as a
    /// node's `[storage] nodes` lists them — presenting `identity` and
    /// trusting its anchors, each connect and each read bounded by
    /// `timeout`, and one that did not answer passed over for `pass_over`
    /// (the node's `[tuning]`; [`TIMEOUT`] and [`PASS_OVER`] where it does
    /// not say), counted on the operating system's clock.
    ///
    /// # Errors
    ///
    /// Where `nodes` is empty, an address has no port, or `identity` does
    /// not make a client configuration.
    pub fn new(
        nodes: &[String],
        identity: &tls::Identity,
        timeout: Duration,
        pass_over: Duration,
    ) -> Result<Self, PersistError> {
        Self::with_clock(nodes, identity, timeout, pass_over, Arc::new(SystemClock))
    }

    /// [`StorageClient::new`], one that did not answer passed over for
    /// `pass_over` counted on `clock`.
    ///
    /// # Errors
    ///
    /// As [`StorageClient::new`].
    pub fn with_clock(
        nodes: &[String],
        identity: &tls::Identity,
        timeout: Duration,
        pass_over: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, PersistError> {
        if nodes.is_empty() {
            return Err(unreachable("no Storage node is listed"));
        }
        let nodes = nodes
            .iter()
            .map(String::as_str)
            .map(Node::listed)
            .collect::<Result<Arc<[Node]>, PersistError>>()?;
        let config = identity
            .client()
            .map_err(|error| unreachable(error.message))?;
        Ok(Self {
            nodes,
            rotation: Arc::new(Rotation::new()),
            config: Arc::new(tls::alpn::offering(config, &[ALPN])),
            timeout,
            pass_over,
            clock,
            epoch: Arc::new(AtomicU64::new(0)),
            pinned: None,
            standbys: Arc::default(),
        })
    }

    /// What it last came to with each Storage node listed, in the order
    /// listed; `None` for one not asked yet.
    #[must_use]
    pub fn reached(&self) -> Vec<(String, Option<Reached>)> {
        self.nodes
            .iter()
            .map(|node| {
                let last = node.last.locked();
                (node.address.clone(), last.clone())
            })
            .collect()
    }

    /// How far each Storage node listed is as a copy of the primary, and none
    /// for one that does not follow it now, in the
    /// order listed, as the primary's list said it last (`standbys`; open
    /// problem 95): none until a primary said, or where the one that said
    /// did not answer its last ask.
    #[must_use]
    pub fn following(&self) -> Option<Vec<Option<Bootstrap>>> {
        self.standbys.following(&self.nodes)
    }

    /// The Storage nodes in the order a request asks them: from the next
    /// round robin, one that said it is a standby after those that did
    /// not, and one that did not answer lately last.
    fn turn(&self) -> impl Iterator<Item = usize> {
        self.order().map(|(index, _)| index)
    }

    fn order(&self) -> Order {
        if let Some(pin) = &self.pinned {
            return Order::pinned(pin.index());
        }
        self.ranked()
    }

    fn ranked(&self) -> Order {
        let now = self.clock.monotonic_nanos();
        Order::ranked(self.rotation.turn(self.nodes.len()), |index| {
            let node = &self.nodes[index];
            match (node.passed_over(now), node.standby.load(Ordering::Relaxed)) {
                (false, false) => 0,
                (false, true) => 1,
                (true, _) => 2,
            }
        })
    }

    /// `request` asked of the next Storage node, and of each after it in
    /// turn while none answers; one that did not answer lately is asked
    /// last.
    /// For one statement, `request` is asked of its Storage node alone.
    fn ask(&self, request: &Request) -> Result<Answer, PersistError> {
        if let Some(pin) = &self.pinned
            && matches!(request, Request::WriteStream(..) | Request::WriteChunk(_))
            && let Some(answer) =
                pin.begin(self, |index| self.ask_node(&self.nodes[index], request))
        {
            return answer;
        }
        self.ask_each(|index| self.ask_node(&self.nodes[index], request))
    }

    /// What `asking` the Storage node listed at an index comes to, asked as
    /// [`StorageClient::ask`] asks a request.
    fn ask_each<T>(&self, asking: impl Fn(usize) -> Result<T, Asked>) -> Result<T, PersistError> {
        if let Some(pin) = &self.pinned {
            let index = pin.index();
            let node = &self.nodes[index];
            let asked = asking(index);
            node.answered(&asked, self.pass_over, self.clock.monotonic_nanos());
            return asked.map_err(|failure| {
                unreachable(format!(
                    "the statement's Storage node {} did not answer: {failure}",
                    node.address
                ))
            });
        }
        let mut failures = Vec::new();
        let mut order = self.order();
        while let Some((index, first)) = order.next() {
            let node = &self.nodes[index];
            let asked = asking(index);
            node.answered(&asked, self.pass_over, self.clock.monotonic_nanos());
            match asked {
                Ok(answer) => return Ok(answer),
                Err(failure) => {
                    order.again(index, first, &failure);
                    failures.push(format!("{}: {failure}", node.address));
                }
            }
        }
        Err(unreachable(format!(
            "no Storage node answered: {}",
            failures.join("; ")
        )))
    }
}

fn exchange(connection: &mut Connection, request: &Request) -> std::io::Result<Answer> {
    wire::ask(connection, request)?;
    wire::receive(connection)?
        .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::UnexpectedEof))
}

fn unreachable(reason: impl Into<String>) -> PersistError {
    PersistError::Unreachable {
        reason: reason.into(),
    }
}

#[cfg(test)]
impl StorageClient {
    /// How many connections it keeps to the Storage node listed at `place`,
    /// none of them asked anything now.
    pub(crate) fn idle_at(&self, place: usize) -> usize {
        self.nodes[place].idle.locked().len()
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;
    use std::net::TcpListener;
    use std::sync::Mutex;

    use secret::{Held, KekName};

    use crate::storage::{AuditFacts, XmipJourneyFacts, XmipMessageFacts};

    use xcore::{AuditId, XmipJourneyId, XmipMessageId, XmipStreamId};

    use super::*;
    use crate::fixture::Memory;
    use crate::storage::{
        AdministrationStorage, AuditEntry, Claim, DeadEntry, DeadQueue, Durable, Embedded,
        FailedQueue, HandOn, Head, HeldQueue, Hold, Publication, Replay, Replayed,
        ScopePauseRecord, StorageServer, SubscriptionStateRecord, XmipJourneyEntryRecord,
        XmipJourneyRecord, XmipKeptJourney, XmipMessageRecord, XmipStorage, XmipStreamChunk,
    };

    use crate::storage::authority::{Authority, nodes};

    fn storage() -> Arc<dyn XmipStorage> {
        let keys = Held::new(secret::fixture::Memory::default());
        let kek = KekName::new("storage").expect("name");
        let node = Embedded::open(
            Memory::default(),
            Memory::default(),
            Memory::default(),
            &keys,
            &kek,
        );
        Arc::new(node.expect("node"))
    }

    fn serve(storage: &Arc<dyn XmipStorage>, identity: &tls::Identity) -> StorageServer {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        StorageServer::start(Arc::clone(storage), listener, identity, &nodes()).expect("served")
    }

    /// The Xmip Journey a `round` writes: another each time, since none is
    /// written over.
    fn round_of(round: u8) -> XmipJourneyRecord {
        XmipJourneyRecord {
            journey: XmipJourneyId::new(journey(b"").journey.value() + 1 + u128::from(round)),
            ..journey(&[b'r', round])
        }
    }

    fn journey(body: &[u8]) -> XmipJourneyRecord {
        XmipJourneyRecord {
            journey: XmipJourneyId::new(0x0199_0000_0000_7000_8000_0000_0000_0011),
            body: body.to_vec(),
            facts: XmipJourneyFacts::default(),
        }
    }

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[test]
    fn a_prepared_stream_crosses_connections_and_only_its_last_chunk_completes_it() {
        use crate::storage::{XmipStreamDigest, XmipStreamRecord};
        let authority = Authority::new();
        let behind = storage();
        let server = serve(&behind, &authority.issue(&authority));
        let nodes = [server.address().to_string()];
        let connect = || {
            StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
                .expect("client")
        };
        let stream = XmipStreamId::new(700);
        let chunk = |index, bytes: &[u8]| XmipStreamChunk {
            stream,
            index,
            bytes: bytes.to_vec().into(),
        };
        connect()
            .prepare_chunk(chunk(0, b"one"), None)
            .expect("first");
        let client = connect();
        assert!(client.read_stream(stream).expect("unpublished").is_none());
        let mut digest = XmipStreamDigest::default();
        digest.update(b"onetwo");
        let record = XmipStreamRecord {
            stream,
            length: 6,
            chunks: 2,
            digest: digest.finish(),
            written_unix_nanos: 0,
        };
        client
            .prepare_chunk(chunk(1, b"two"), Some(record))
            .expect("finish");
        let read = client.read_stream(stream).expect("read").expect("complete");
        assert_eq!(read.digest, record.digest);
        for (index, bytes) in [(0, b"one"), (1, b"two")] {
            assert_eq!(
                client.read_chunk(stream, index).expect("read"),
                Some(chunk(index, bytes))
            );
        }
        server.stop();
    }

    #[test]
    fn a_node_reaches_storage_over_mutual_tls_and_round_robin_carries_on_past_a_stopped_one() {
        let authority = Authority::new();
        // Two Storage nodes in front of one database, as option A has them.
        let behind = storage();
        let first = serve(&behind, &authority.issue(&authority));
        let second = serve(&behind, &authority.issue(&authority));
        let nodes = [first.address().to_string(), second.address().to_string()];
        let client = StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");

        client.write_journey(&journey(b"written")).expect("written");
        assert_eq!(
            client
                .read_journey(journey(b"").journey)
                .expect("read")
                .map(|r| r.body),
            Some(b"written".to_vec())
        );
        let claim = client
            .claim(
                journey(b"").journey,
                &configure::fixture::test_cluster().node_scope(0),
                7,
                TIMEOUT,
            )
            .expect("claimed")
            .expect("taken");

        first.stop();
        for round in 0..4u8 {
            let written = round_of(round);
            client.write_journey(&written).expect("carried on");
            let read = client.read_journey(written.journey).expect("read");
            assert_eq!(read.map(|r| r.body), Some(written.body));
        }
        assert!(client.release(&claim).expect("released"));
        second.stop();
        let gone = client.read_journey(journey(b"").journey);
        assert_matches!(gone, Err(PersistError::Unreachable { .. }), "{gone:?}");
    }

    #[test]
    fn a_hand_on_over_the_wire_is_answered_durable_and_tells_nothing_its_batch_worked() {
        let authority = Authority::new();
        let behind = storage();
        let server = serve(&behind, &authority.issue(&authority));
        let nodes = [server.address().to_string()];
        let client = StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");
        client.write_journey(&journey(b"waiting")).expect("written");
        let holder = configure::fixture::test_cluster().node_scope(0);
        let claim = client.claim(journey(b"").journey, &holder, 7, TIMEOUT);
        let hand_on = HandOn {
            claim: claim.expect("asked").expect("taken"),
            result: crate::fixture::crowd::entry(journey(b"").journey, 1, b"completed"),
            messages: Vec::new(),
            next: Vec::new(),
            leaves: Vec::new(),
            queued: Vec::new(),
            requeued: Vec::new(),
            failed: None,
            cleared: Vec::new(),
            waits: None,
            kept_for_nanos: None,
            audit: None,
            hop: None,
        };
        let (taken, durable) = client.hand_on(hand_on).expect("handed on");
        assert!(taken);
        assert_eq!(durable.told(), Some(true), "durable once answered");
        assert_eq!(durable.worked(), Duration::ZERO, "not told over the wire");
        server.stop();
    }

    #[test]
    fn a_statement_is_asked_of_one_storage_node_throughout_and_fails_with_it() {
        let authority = Authority::new();
        // Two Storage nodes, each with a database of its own: only asking
        // one of them throughout finds what the statement wrote.
        let (one, other) = (storage(), storage());
        let first = serve(&one, &authority.issue(&authority));
        let second = serve(&other, &authority.issue(&authority));
        let nodes = [first.address().to_string(), second.address().to_string()];
        let client: Arc<dyn XmipStorage> = Arc::new(
            StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
                .expect("client"),
        );

        let statement = statement(&client);
        for round in 0..4u8 {
            statement.write_journey(&round_of(round)).expect("written");
            assert_eq!(
                statement
                    .read_journey(round_of(round).journey)
                    .expect("read")
                    .map(|r| r.body),
                Some(vec![b'r', round])
            );
        }
        let wrote_first = one
            .read_journey(round_of(0).journey)
            .expect("read")
            .is_some();
        let wrote_second = other
            .read_journey(round_of(0).journey)
            .expect("read")
            .is_some();
        assert!(wrote_first != wrote_second, "one node took every write");

        if wrote_first {
            first.stop();
        } else {
            second.stop();
        }
        let gone = statement.read_journey(journey(b"").journey);
        assert_matches!(gone, Err(PersistError::Unreachable { .. }), "{gone:?}");
        client
            .write_journey(&round_of(9))
            .expect("the next statement asks the node left");
    }

    /// What another node does while an answer is lost.
    type Meanwhile = Box<dyn FnOnce(&dyn XmipStorage) + Send>;

    /// Xmip Storage whose first Publication is written and never answered:
    /// `meanwhile` runs after the write, and the connection it came on is
    /// dropped, as a Storage node's whose answer was lost on the way back.
    struct LosesAnswer {
        beneath: Arc<dyn XmipStorage>,
        meanwhile: Mutex<Option<Meanwhile>>,
    }

    impl LosesAnswer {
        fn lose_reply(&self) {
            let meanwhile = self.meanwhile.locked().take();
            let Some(meanwhile) = meanwhile else {
                return;
            };
            meanwhile(self.beneath.as_ref());
            // The answer lost: the connection ends with it unsent.
            std::panic::resume_unwind(Box::new("the answer was lost"));
        }
    }

    impl XmipStorage for LosesAnswer {
        fn publish(&self, publication: Publication) -> Result<(Vec<Claim>, Durable), PersistError> {
            let held = self.beneath.publish(publication)?;
            self.lose_reply();
            Ok(held)
        }

        fn publish_batch(
            &self,
            parent: XmipMessageId,
            children: Vec<Publication>,
        ) -> Result<(Vec<Claim>, Durable), PersistError> {
            let held = self.beneath.publish_batch(parent, children)?;
            self.lose_reply();
            Ok(held)
        }

        fn write_chunk(&self, chunk: &XmipStreamChunk) -> Result<(), PersistError> {
            self.beneath.write_chunk(chunk)
        }

        fn read_chunk(
            &self,
            s: XmipStreamId,
            i: u32,
        ) -> Result<Option<XmipStreamChunk>, PersistError> {
            self.beneath.read_chunk(s, i)
        }

        fn write_stream(
            &self,
            l: &XmipStreamChunk,
            s: &super::super::XmipStreamRecord,
        ) -> Result<(), PersistError> {
            self.beneath.write_stream(l, s)
        }

        fn read_stream(
            &self,
            s: XmipStreamId,
        ) -> Result<Option<super::super::XmipStreamRecord>, PersistError> {
            self.beneath.read_stream(s)
        }

        fn write_message(&self, message: &XmipMessageRecord) -> Result<(), PersistError> {
            self.beneath.write_message(message)
        }

        fn read_message(
            &self,
            id: XmipMessageId,
        ) -> Result<Option<XmipMessageRecord>, PersistError> {
            self.beneath.read_message(id)
        }

        fn write_journey(&self, journey: &XmipJourneyRecord) -> Result<(), PersistError> {
            self.beneath.write_journey(journey)
        }

        fn read_journey(
            &self,
            id: XmipJourneyId,
        ) -> Result<Option<XmipJourneyRecord>, PersistError> {
            self.beneath.read_journey(id)
        }

        fn read_journey_standing(
            &self,
            id: XmipJourneyId,
        ) -> Result<Option<XmipKeptJourney>, PersistError> {
            self.beneath.read_journey_standing(id)
        }

        fn read_journey_entry(
            &self,
            id: XmipJourneyId,
            number: u32,
        ) -> Result<Option<XmipJourneyEntryRecord>, PersistError> {
            self.beneath.read_journey_entry(id, number)
        }

        fn read_held(&self, queue: u128, from: u64, most: u32) -> Result<HeldQueue, PersistError> {
            self.beneath.read_held(queue, from, most)
        }

        fn read_head(&self, queue: u128, most: u32) -> Result<Head, PersistError> {
            self.beneath.read_head(queue, most)
        }

        fn read_dead(&self, queue: u128, from: u64, most: u32) -> Result<DeadQueue, PersistError> {
            self.beneath.read_dead(queue, from, most)
        }

        fn read_failed(&self, q: u128, f: u64, m: u32) -> Result<FailedQueue, PersistError> {
            self.beneath.read_failed(q, f, m)
        }

        fn read_due(
            &self,
            q: u128,
            p: crate::storage::DuePart,
            f: (u64, u64),
            m: u32,
        ) -> Result<crate::storage::DueQueue, PersistError> {
            self.beneath.read_due(q, p, f, m)
        }

        fn read_dead_message(&self, q: u128, m: XmipMessageId) -> Result<DeadEntry, PersistError> {
            self.beneath.read_dead_message(q, m)
        }

        fn wait_queues(
            &self,
            seen: &[crate::storage::Position],
            wait: (Duration, u32),
            waiter: &Arc<crate::storage::Waiter>,
        ) -> Result<Vec<crate::storage::Moved>, PersistError> {
            self.beneath.wait_queues(seen, wait, waiter)
        }

        fn replay(&self, replay: &Replay) -> Result<Replayed, PersistError> {
            self.beneath.replay(replay)
        }

        fn claim(
            &self,
            journey: XmipJourneyId,
            holder: &str,
            token: u128,
            lease: Duration,
        ) -> Result<Option<Claim>, PersistError> {
            self.beneath.claim(journey, holder, token, lease)
        }

        fn renew(&self, claims: &[Claim], lease: Duration) -> Result<Vec<Claim>, PersistError> {
            self.beneath.renew(claims, lease)
        }

        fn release(&self, claim: &Claim) -> Result<bool, PersistError> {
            self.beneath.release(claim)
        }

        fn hand_on(&self, hand_on: HandOn) -> Result<(bool, Durable), PersistError> {
            self.beneath.hand_on(hand_on)
        }

        fn turn(&self, turn: &crate::storage::Turn) -> Result<bool, PersistError> {
            self.beneath.turn(turn)
        }

        fn read_instance(
            &self,
            instance: u128,
        ) -> Result<Option<crate::storage::InstanceRecord>, PersistError> {
            self.beneath.read_instance(instance)
        }

        fn read_instance_key(&self, correlation: u128) -> Result<Option<u128>, PersistError> {
            self.beneath.read_instance_key(correlation)
        }

        fn index_process_life(
            &self,
            records: &[crate::storage::LifeIndex],
            finish: Option<u128>,
        ) -> Result<bool, PersistError> {
            self.beneath.index_process_life(records, finish)
        }

        fn read_process_population(
            &self,
            definition: u128,
            day: Option<u64>,
        ) -> Result<Option<crate::storage::ProcessPopulation>, PersistError> {
            self.beneath.read_process_population(definition, day)
        }

        fn read_hop(&self, hop: u128) -> Result<Option<crate::storage::HopRecord>, PersistError> {
            self.beneath.read_hop(hop)
        }

        fn write_crossings(
            &self,
            crossings: &[crate::storage::CrossingRecord],
        ) -> Result<(), PersistError> {
            self.beneath.write_crossings(crossings)
        }

        fn read_crossings(&self) -> Result<Vec<crate::storage::CrossingRecord>, PersistError> {
            self.beneath.read_crossings()
        }

        fn write_audit(&self, entry: &AuditEntry) -> Result<(), PersistError> {
            self.beneath.write_audit(entry)
        }

        fn turn_summary(
            &self,
            location: &str,
            delivered: Option<u128>,
        ) -> Result<Option<Vec<u8>>, PersistError> {
            self.beneath.turn_summary(location, delivered)
        }

        fn keep_audit(&self, most: u32, chunk: usize) -> Result<u32, PersistError> {
            self.beneath.keep_audit(most, chunk)
        }

        fn read_kept_audit(
            &self,
            id: AuditId,
        ) -> Result<Option<crate::storage::KeptAudit>, PersistError> {
            self.beneath.read_kept_audit(id)
        }

        fn read_kept_audit_stream(
            &self,
            id: AuditId,
            stream: XmipStreamId,
        ) -> Result<Option<super::super::XmipStreamRecord>, PersistError> {
            self.beneath.read_kept_audit_stream(id, stream)
        }

        fn read_kept_audit_chunk(
            &self,
            id: AuditId,
            stream: Option<XmipStreamId>,
            index: u32,
        ) -> Result<Option<Vec<u8>>, PersistError> {
            self.beneath.read_kept_audit_chunk(id, stream, index)
        }

        fn archived_audit(
            &self,
            writer: &str,
        ) -> Result<Option<xcore::audit_chain::Head>, PersistError> {
            self.beneath.archived_audit(writer)
        }

        fn query(&self, query: &super::super::Query) -> Result<Vec<u128>, PersistError> {
            self.beneath.query(query)
        }
    }

    impl AdministrationStorage for LosesAnswer {
        fn write_scope_pause(&self, pause: &ScopePauseRecord) -> Result<(), PersistError> {
            self.beneath.write_scope_pause(pause)
        }

        fn read_scope_pauses(&self, node: &str) -> Result<Vec<ScopePauseRecord>, PersistError> {
            self.beneath.read_scope_pauses(node)
        }

        fn remove_scope_pause(&self, pause: u128) -> Result<(), PersistError> {
            self.beneath.remove_scope_pause(pause)
        }

        fn write_subscription_state(
            &self,
            state: &SubscriptionStateRecord,
        ) -> Result<(), PersistError> {
            self.beneath.write_subscription_state(state)
        }

        fn read_subscription_state(
            &self,
            id: u128,
        ) -> Result<Option<SubscriptionStateRecord>, PersistError> {
            self.beneath.read_subscription_state(id)
        }

        fn write_secret(&self, secret: &crate::storage::SecretRecord) -> Result<(), PersistError> {
            self.beneath.write_secret(secret)
        }

        fn read_secret(
            &self,
            name: &xcore::SecretName,
        ) -> Result<Option<crate::storage::SecretRecord>, PersistError> {
            self.beneath.read_secret(name)
        }

        fn list_secrets(&self) -> Result<Vec<crate::storage::SecretEntry>, PersistError> {
            self.beneath.list_secrets()
        }

        fn write_member(&self, member: &crate::storage::MemberRecord) -> Result<(), PersistError> {
            self.beneath.write_member(member)
        }

        fn read_members(&self) -> Result<Vec<crate::storage::MemberRecord>, PersistError> {
            self.beneath.read_members()
        }

        fn ask_act(
            &self,
            act: &crate::storage::ActRecord,
        ) -> Result<crate::storage::ActRecord, PersistError> {
            self.beneath.ask_act(act)
        }

        fn decide_act(
            &self,
            act: u128,
            decided: (crate::storage::ActOutcome, &str),
        ) -> Result<crate::storage::ActRecord, PersistError> {
            self.beneath.decide_act(act, decided)
        }

        fn read_acts(
            &self,
            node: &str,
            page: (u64, u32),
            open: bool,
        ) -> Result<Vec<crate::storage::ActRecord>, PersistError> {
            self.beneath.read_acts(node, page, open)
        }

        fn change_debugger(&self, change: &debugger::Change) -> Result<bool, PersistError> {
            self.beneath.change_debugger(change)
        }

        fn read_debugger(&self, read: &debugger::Read) -> Result<debugger::Standing, PersistError> {
            self.beneath.read_debugger(read)
        }
    }

    #[test]
    fn a_debatch_whose_answer_is_lost_is_committed_only_once_over_tls() {
        use crate::fixture::crowd::{QUEUE, publication};

        let authority = Authority::new();
        let behind = storage();
        let losing: Arc<dyn XmipStorage> = Arc::new(LosesAnswer {
            beneath: Arc::clone(&behind),
            meanwhile: Mutex::new(Some(Box::new(|_| {}))),
        });
        let first = serve(&losing, &authority.issue(&authority));
        let second = serve(&losing, &authority.issue(&authority));
        let nodes = [first.address().to_string(), second.address().to_string()];
        let client = StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");
        let children = vec![publication(1..2), publication(2..3)];
        let (_, durable) = client
            .publish_batch(XmipMessageId::new(9), children)
            .expect("retry through the other server");
        assert_eq!(durable.told(), Some(true));
        assert_eq!(behind.read_held(QUEUE, 0, 10).expect("held").count, 2);
        assert_eq!(behind.keep_audit(10, 4096).expect("audit"), 2);
    }

    #[test]
    fn a_publication_whose_answer_was_lost_is_asked_again_and_resets_nothing_done_meanwhile() {
        let authority = Authority::new();
        let behind = storage();
        let id = journey(b"").journey;
        let queue = 7;
        // Between the write and its lost answer, another node sends the
        // Message and takes it out of its queue.
        let meanwhile: Meanwhile = Box::new(move |storage| {
            let other = configure::fixture::test_cluster().node_scope(1);
            let claim = storage.claim(id, &other, 2, TIMEOUT).expect("asked");
            let hand_on = HandOn {
                claim: claim.expect("free: the Publication claimed nothing"),
                result: crate::fixture::crowd::entry(journey(b"").journey, 1, b"completed"),
                messages: Vec::new(),
                next: Vec::new(),
                leaves: vec![queue],
                queued: Vec::new(),
                requeued: Vec::new(),
                failed: None,
                cleared: Vec::new(),
                waits: None,
                kept_for_nanos: None,
                audit: None,
                hop: None,
            };
            assert!(storage.hand_on(hand_on).expect("sent").0);
        });
        let losing: Arc<dyn XmipStorage> = Arc::new(LosesAnswer {
            beneath: Arc::clone(&behind),
            meanwhile: Mutex::new(Some(meanwhile)),
        });
        // Two Storage nodes in front of one database, both losing the first
        // answer, so whichever is asked first loses it.
        let first = serve(&losing, &authority.issue(&authority));
        let second = serve(&losing, &authority.issue(&authority));
        let nodes = [first.address().to_string(), second.address().to_string()];
        let client = StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");
        let publication = Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(1),
                body: b"order".to_vec(),
                facts: XmipMessageFacts::default(),
            },
            journeys: vec![journey(b"waiting")],
            held: vec![Hold {
                queue,
                journey: id,
                body: Vec::new(),
            }],
            dead: None,
            audit: AuditEntry {
                id: AuditId::new(3),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        };

        let (answered, durable) = client.publish(publication).expect("asked again, answered");

        assert_eq!(answered, Vec::new());
        assert_eq!(
            durable.told(),
            Some(true),
            "durable once answered over the wire"
        );
        assert_eq!(
            behind
                .read_journey_entry(id, 1)
                .expect("read")
                .map(|entry| entry.body),
            Some(b"completed".to_vec()),
            "what the other node did stands"
        );
        assert_eq!(behind.read_held(queue, 0, 10).expect("read").count, 0);
        assert_eq!(
            behind.keep_audit(10, 4096).expect("kept"),
            1,
            "published once"
        );
        first.stop();
        second.stop();
    }

    /// A Publication of the Message numbered `id`, its one Journey held in
    /// `queue`.
    fn held_in(queue: u128, id: u128) -> Publication {
        let journey = XmipJourneyId::new(id);
        Publication {
            message: XmipMessageRecord {
                message: XmipMessageId::new(id),
                body: b"order".to_vec(),
                facts: XmipMessageFacts::default(),
            },
            journeys: vec![XmipJourneyRecord {
                journey,
                body: b"waiting".to_vec(),
                facts: XmipJourneyFacts::default(),
            }],
            held: vec![Hold {
                queue,
                journey,
                body: Vec::new(),
            }],
            dead: None,
            audit: AuditEntry {
                id: AuditId::new(id),
                body: b"published".to_vec(),
                audited: None,
                facts: AuditFacts::default(),
            },
            claims: Vec::new(),
            lease_nanos: 0,
            hop: None,
        }
    }

    /// Far longer than any wait here lasts: one that ends sooner was
    /// answered or ended, never timed out.
    const LONG: Duration = Duration::from_secs(60);

    /// The queue the waits here wait on.
    const QUEUE: u128 = 7;

    /// `client` waiting on [`QUEUE`], seen at `next`, as `waiter`, on a
    /// thread of its own, answered with what is due there: where each moved
    /// queue stands, and how many are due in it.
    fn waiting_on(
        client: &Arc<StorageClient>,
        next: u64,
        waiter: &Arc<crate::storage::Waiter>,
    ) -> std::thread::JoinHandle<Result<Vec<(crate::storage::Position, usize)>, PersistError>> {
        let (client, waiter) = (Arc::clone(client), Arc::clone(waiter));
        let seen = [crate::storage::Position::queue(QUEUE, next)];
        std::thread::spawn(move || {
            let moved = client.wait_queues(&seen, (LONG, 64), &waiter)?;
            let due =
                |moved: &crate::storage::Moved| moved.due.as_ref().map_or(0, |d| d.held.len());
            Ok(moved.iter().map(|one| (one.position, due(one))).collect())
        })
    }

    /// Wait, bounded, until `server` holds `held` waits.
    fn holding(server: &StorageServer, held: usize) {
        let deadline = std::time::Instant::now() + LONG;
        while server.waits_held() != held {
            assert!(std::time::Instant::now() < deadline, "never held {held}");
            std::thread::yield_now();
        }
    }

    #[test]
    fn a_wait_through_one_storage_node_is_woken_by_a_write_through_another_and_ended_there() {
        use crate::storage::{Position, Waiter};
        let authority = Authority::new();
        // Two Storage nodes in front of one database: the wait is asked of
        // the first alone, the Publication of the second alone, so the wake
        // crosses between them.
        let behind = storage();
        let first = serve(&behind, &authority.issue(&authority));
        let second = serve(&behind, &authority.issue(&authority));
        let client = |server: &StorageServer| {
            let node = [server.address().to_string()];
            StorageClient::new(&node, &authority.issue(&authority), TIMEOUT, PASS_OVER)
                .expect("client")
        };
        let (watching, publishing) = (Arc::new(client(&first)), client(&second));
        let waiter = Arc::new(Waiter::new());
        let woken = waiting_on(&watching, 0, &waiter);
        holding(&first, 1);
        publishing.publish(held_in(QUEUE, 1)).expect("published");
        let moved = woken.join().expect("woken").expect("answered");
        assert_eq!(
            moved,
            [(Position::queue(QUEUE, 1), 1)],
            "woken, what is due with it"
        );
        holding(&first, 0);

        // A waiter renewed ends the wait under way where the Storage node
        // holds it, and waits again once its caller asks anew.
        waiter.asking();
        let renewed = waiting_on(&watching, 1, &waiter);
        holding(&first, 1);
        let renewing = std::time::Instant::now();
        waiter.renew();
        assert_eq!(renewed.join().expect("ended").expect("answered"), []);
        assert!(renewing.elapsed() < LONG / 2, "not its bound");
        holding(&first, 0);
        waiter.asking();
        let again = waiting_on(&watching, 1, &waiter);
        holding(&first, 1);

        // A waiter stopped ends its wait where the Storage node holds it.
        let stopping = std::time::Instant::now();
        waiter.stop();
        assert_eq!(again.join().expect("ended").expect("answered"), []);
        assert!(stopping.elapsed() < LONG / 2, "not its bound");
        holding(&first, 0);
        first.stop();
        second.stop();
    }

    #[test]
    fn a_wait_a_stopping_storage_node_refuses_moves_to_the_next_at_once() {
        use crate::storage::{Position, Waiter};
        let authority = Authority::new();
        let behind = storage();
        let first = serve(&behind, &authority.issue(&authority));
        let second = serve(&behind, &authority.issue(&authority));
        let nodes = [first.address().to_string(), second.address().to_string()];
        let watching = Arc::new(
            StorageClient::new(&nodes, &authority.issue(&authority), TIMEOUT, PASS_OVER)
                .expect("client"),
        );
        let waiter = Arc::new(Waiter::new());
        // Round robin from the first listed.
        let woken = waiting_on(&watching, 0, &waiter);
        holding(&first, 1);
        let stopping = std::time::Instant::now();
        first.stop();
        holding(&second, 1);
        let publishing = StorageClient::new(
            &[second.address().to_string()],
            &authority.issue(&authority),
            TIMEOUT,
            PASS_OVER,
        )
        .expect("client");
        publishing.publish(held_in(QUEUE, 1)).expect("published");
        let moved = woken.join().expect("woken").expect("answered");
        assert_eq!(moved, [(Position::queue(QUEUE, 1), 1)]);
        assert!(
            stopping.elapsed() < LONG / 2,
            "moved at once, not at its bound"
        );

        // Where every Storage node refuses it, the wait is refused, never
        // answered with none: its node rests rather than ask again at once.
        let refused = waiting_on(&watching, 1, &waiter);
        holding(&second, 1);
        second.stop();
        let refused = refused.join().expect("ended");
        assert_matches!(refused, Err(_), "refused: {refused:?}");
    }

    #[test]
    fn a_node_whose_certificate_another_authority_issued_is_refused() {
        let ours = Authority::new();
        let theirs = Authority::new();
        let behind = storage();
        let server = serve(&behind, &ours.issue(&ours));
        let nodes = [server.address().to_string()];
        let stranger =
            StorageClient::new(&nodes, &theirs.issue(&ours), TIMEOUT, PASS_OVER).expect("client");
        let refused = stranger.write_journey(&journey(b"from a stranger"));
        assert_matches!(
            refused,
            Err(PersistError::Unreachable { .. }),
            "{refused:?}"
        );
        assert_eq!(
            behind.read_journey(journey(b"").journey).expect("read"),
            None
        );
        server.stop();
    }

    #[test]
    fn a_persons_certificate_under_the_anchors_asks_xmip_storage_nothing() {
        let authority = Authority::new();
        let behind = storage();
        let server = serve(&behind, &authority.issue(&authority));
        let nodes = [server.address().to_string()];
        let person = StorageClient::new(
            &nodes,
            &authority.issue_person(&authority),
            TIMEOUT,
            PASS_OVER,
        )
        .expect("client");
        let name = xcore::SecretName::new("partner-x").expect("a name");
        let refused = person.read_secret(&name).expect_err("a person is no node");
        assert!(refused.to_string().contains("may not read"), "{refused}");
        assert_matches!(person.write_journey(&journey(b"from a person")), Err(_));
        assert_eq!(
            behind.read_journey(journey(b"").journey).expect("read"),
            None
        );
        server.stop();
    }

    /// A node's certificate under the anchors, issued to a name that is
    /// none of the cluster's nodes, asks Xmip Storage nothing (ADR-0034,
    /// amendment 2026-12-06). Until 2026-12-06 it was admitted as a node,
    /// and the cluster's authority issued one to any client on the premises
    /// that proved a name.
    #[test]
    fn a_node_certificate_naming_none_of_the_cluster_s_nodes_asks_xmip_storage_nothing() {
        let authority = Authority::new();
        let behind = storage();
        let server = serve(&behind, &authority.issue(&authority));
        let at = [server.address().to_string()];
        let stranger = authority.issue_node(&authority, "thief.example");
        let stranger = StorageClient::new(&at, &stranger, TIMEOUT, PASS_OVER).expect("client");
        let name = xcore::SecretName::new("partner-x").expect("a name");
        let refused = stranger.read_secret(&name).expect_err("none of its nodes");
        assert!(refused.to_string().contains("may not read"), "{refused}");
        assert_matches!(stranger.write_journey(&journey(b"from a stranger")), Err(_));
        assert_eq!(
            behind.read_journey(journey(b"").journey).expect("read"),
            None
        );
        let node = StorageClient::new(&at, &authority.issue(&authority), TIMEOUT, PASS_OVER)
            .expect("client");
        node.write_journey(&journey(b"from a node"))
            .expect("a node of the cluster writes");
        server.stop();
    }

    #[test]
    fn no_storage_node_or_one_without_a_port_is_refused_before_anything_is_asked() {
        let authority = Authority::new();
        let identity = authority.issue(&authority);
        assert_matches!(
            StorageClient::new(&[], &identity, TIMEOUT, PASS_OVER),
            Err(_)
        );
        let portless = ["storage-1.example".to_string()];
        let refused = StorageClient::new(&portless, &identity, TIMEOUT, PASS_OVER);
        assert_matches!(refused, Err(_));
    }

    #[test]
    fn a_storage_node_that_did_not_answer_is_asked_last_until_its_pass_over_has_passed() {
        let authority = Authority::new();
        let clock = Arc::new(xcore::clock::Stepped::default());
        let nodes = ["127.0.0.1:1".to_string(), "127.0.0.1:2".to_string()];
        let identity = authority.issue(&authority);
        let counted = Arc::clone(&clock) as Arc<dyn Clock>;
        let client = StorageClient::with_clock(&nodes, &identity, TIMEOUT, PASS_OVER, counted)
            .expect("client");
        let first_refuses = |index: usize| match index {
            0 => Err(Asked::Failed("refused".to_string())),
            _ => Ok(index),
        };
        // Round robin from the first listed, which does not answer.
        assert_eq!(client.ask_each(first_refuses).expect("answered"), 1);
        let reached = client.reached();
        let at = |at: usize| reached[at].1.as_ref().map(|r| (r.answered, r.at));
        assert_eq!((at(0), at(1)), (Some((false, 0)), Some((true, 0))));
        let last = || (0..2).map(|_| client.turn().last()).collect::<Vec<_>>();
        assert_eq!(last(), [Some(0), Some(0)], "asked last, either turn");
        let nanosecond = Duration::from_nanos(1);
        clock.pass(PASS_OVER.saturating_sub(nanosecond));
        assert_eq!(last(), [Some(0), Some(0)], "a nanosecond short");
        clock.pass(nanosecond);
        let first: Vec<_> = (0..2).map(|_| client.turn().next()).collect();
        assert!(first.contains(&Some(0)), "in its turn again: {first:?}");
    }

    #[test]
    fn storage_that_answers_no_claim_ahead_answers_it_once_durable() {
        // `LosesAnswer` answers every claim through `claim`: the default.
        let only_claims = LosesAnswer {
            beneath: storage(),
            meanwhile: Mutex::new(None),
        };
        let holder = configure::fixture::test_cluster().node_scope(0);
        let id = journey(b"").journey;
        let (taken, durable) = only_claims
            .claim_ahead(id, &holder, 7, TIMEOUT)
            .expect("claimed");
        assert_matches!(taken, Some(_), "taken");
        assert_eq!(durable.told(), Some(true), "durable as answered");
    }
}
