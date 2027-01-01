# xmip-core-persist

Work Process turns also commit compact lifecycle facts and materialized population
counts atomically. Completed counts and UTC-day elapsed-duration statistics survive
cleanup of detailed Instance bodies. Reads use bounded point lookups, not a scan of
Instance bodies. Background backfill can recover retained facts at their exact
turns, without changing business state. Older populations without proven
configuration ownership remain incomplete; already-deleted history cannot be
reconstructed (problem 674; ADR-0066, amendment 2026-12-17).

Durable state: everything Xmip keeps of its own, encrypted in one layer
above every engine (ADR-0063 clause 2), and Xmip Storage, the doorway every
node reaches it through. Every record the runtime keeps — a Stream's
chunks, a Message, a Journey, a claim, what a paused Subscription holds,
operator state — is written through Xmip Storage, below; a moment in a
record is nanoseconds since the Unix epoch, the unit of `xcore::Clock`,
never text. Every error is a `PersistError`.

## What it is

- **`Engine`** — bytes under bytes: `read`, `write` (durable on return),
  `write_new` (one step, `false` when taken), `remove`, `apply` a batch whole
  — each change handed borrowed where its writer keeps it
  (`BorrowedChange`) —
  and `scan` a range of keys in their byte order or the reverse, and `view`:
  one consistent view (`Reads`) every read through which sees the records as
  they stood — a `RocksDB` snapshot, `SQLite`'s one connection held, the
  engine in memory its records held — so a queue's page reads its index
  entries and the records they find in one state, never short of what is
  held mid-write (`EncryptedStore::viewed`). An engine sees only
  a keyed hash — or an index entry's sortable key — as the key and a sealed
  record as the value.
- **`EncryptedStore<E: Engine>`** — the encryption, above every engine, once.
  Each record is AES-256-GCM under a fresh nonce with its place — its kind and
  key — as associated data, so a record copied under another key is refused.
  The key it is found by is keyed BLAKE3 of that place under a second key, so
  an engine's files hold neither what is stored nor the names it is stored
  under. Both keys are derived (HKDF-SHA-256) from one data key, created with
  the store, kept in it wrapped by the key home (`xmip-core-secret`) under a
  named key-encryption key. An index
  entry (`apply_indexed`, `scan_index`) is the one key
  not hashed, so it sorts: the caller builds it from its values in the
  clear; its value is the record's identifier, sealed with the whole key as
  associated data.
- **`fixture`**, behind the `test-support` feature — an engine in memory,
  `Hooked`, an engine a test steers through its `Hooks` (a sync held until
  let go or failed, a durable write failed, a panic once an unsynced write
  is in), and
  `conformance`, the one set of checks every engine runs against itself:
  a record back through the encryption after a reopen, index entries found
  by a value within a time, oldest or newest first, their values in the
  clear in the files, and neither key nor kind nor value anywhere in them,
  a tampered record refused with its scope, the store refused under another
  key of the same name. Its crowded node (`fixture::crowd`) tells time by
  the estate's one test clock, `xcore::clock::Stepped`, as every test here
  does.

## Xmip Storage

`storage` is Xmip Storage: the doorway to all storage, served by the nodes
declaring the Storage role and called by every other node, never a database
directly (`runtime-model.md` section 3, `deployment-model.md` sections 3, 7
and 9).

`read_instance_for` selects the first mapped correlation key, or the supplied
fallback Instance identifier, and returns that identifier and its record in one
request. Conditional turn writes still validate versions and key ownership; this
read does not reserve an Instance. The Storage client uses request opcode 51 and
answer opcode 36. Rebuild Storage servers and clients together; update Storage
servers before clients that issue this request. There is no on-disk schema change.
Operation-specific Storage policies must allow `read_instance_for` for Work
Process nodes; policies admitting all Storage reads already cover it.

`read_heads` reads independent sequence heads in request order, retaining every
head's disk barrier. The client batches them into request 52 / answer 37; the
server waits for each pending barrier before replying. This is a batch of reads,
not an atomic multi-queue snapshot. Policies naming individual read operations
must also allow `read_heads`; update servers before these clients too.

`hand_on_read` hands a Message on and answers the heads it leaves of the sequences
named, in request 93 / answer 37, or answer 5 alone where the hand-on was refused
or a head could not be read. The server admits both `hand_on` and `read_heads`
before writing; update servers before these clients too.

`claim_read` batches a durable claim, its claimed records and an optional fallback
Instance read into request 53 / answer 38. Each operation retains its own boundary;
this is not a transaction spanning the reads. The server admits every primitive
(`claim`, `read_claimed`, and, if requested, `read_instance_for`) before claiming.
A read error or panic returns the successful claim beside that outcome, so its
caller can release it or fail its Journey through the existing handling. A refused
claim performs no reads. Update Storage servers before clients using this packet.

- **Written once.** A `XmipStream`'s chunks and its end, a `XmipMessage`, a
  `XmipJourney` and each entry of one are written once and never over (the
  owner, 2026-12-31). The same write asked again, after an answer that was
  lost, writes nothing; another under the same identifier is refused, by a
  Publication and a hand-on too. A Journey does not grow: each entry is a
  record of its own under the next number (`XmipJourneyEntryRecord`), and an
  entry of another number, or of a Journey that is not written, is refused.
  Where a Journey stands (`journey_standing`) is a lookup a search is answered
  from, made here from its entries in the same write. It is the one record of
  them that changes, no writer sends it, and it is not evidence.
- **`XmipStorage`** — the operations, once: write and read a Stream chunk, a
  Message, a Journey; read where a Journey stands and any entry of it
  (`read_journey_standing`, `read_journey_entry`); `publish` a receive's Publication — its Message, the
  Journeys it created, the ones a paused Subscription holds and the rest in
  the queue of the Send Port each leads to, the claims its node takes on
  those it sends itself (`Publication::claims`, for `lease_nanos`), its
  entry in the node's Dead Message Queue where nothing matched
  (`XmipDeadMessage`: receive context, gate verdicts, promoted properties, every
  Subscription's decline) and its audit record — as one atomic write, once
  by its Message, answering the claims its node holds of those it asked
  for; read
  a queue — a Subscription's, a Send Port's — oldest first (`read_held`),
  each place marked where its Message failed there (`Held::failed`); read a
  sequence's head with when the write that last moved it is durable, where
  it is not yet (`read_head`, `Head`): the one writer knows each head a
  batch moves before the batch is readable and forgets it once synced
  (`storage/commit/moving.rs`), a Storage node answers the read over the
  wire once that write is durable there, and a node sends the next of a
  sequence only then (the owner, 2026-11-15: *Wait for the disk*; ADR-0018,
  amendment 2026-11-15); read a
  Send Port queue's index of failed Messages (`read_failed`, a page at a
  time, in the order they failed, its count one read of its places,
  `FailedQueue`; the `failed_message` and `failed_message_places` tables;
  problem 34, 2026-10-16); read a node's Dead Message Queue (`read_dead`, oldest first, a page at a
  time; `read_dead_message`, one entry) and `replay` an entry — the
  Journeys a routing against the Subscriptions of now opened, the ones held,
  its audit record and the entry taken out, as one write, done once: asked
  again after a lost answer it is `Replayed::Before` and writes nothing. Every
  kind of queue is numbered as written and kept by one set of mechanics
  (`queue.rs`), and read in its order by an index on its queue and place
  (`held_place`, `dead_message_place`, `failed_message_place`; on a server,
  the table's primary key), written and taken out with each entry: a page
  is one ordered range from its place, a gap never read, and the queue's
  first place is found by a read from its kept first, never by the writer
  walking a gap, nor by a read from past it, which says the kept first — one
  entry asked for, a sequence's head from the kept first or a Message at
  its own place, is read at that place and the range only where none is
  held there (`queue::page`; ADR-0018, amendments 2026-11-17 and
  2026-12-06) (problem 40;
  ADR-0013, amendment 2026-10-19; an
  embedded store made before it lacks the index, and nothing migrates it
  before the first release); read a Send Port's queue by when each is due
  (`read_due`, `DuePart`, `DueQueue`; `storage/due.rs`): what is due now,
  what waits for a retry, or what failed, each a part of the index
  `held_due` on queue, failed, due time and place, so a scan reads only
  what is due — with how many keep a retry's due time and when the
  earliest not yet due is, which the `held_due_places` table keeps beside
  where each part's first is; the one writer finds each first again once a
  batch is decided, by one range from where it was, so no read steps over
  what `RocksDB` keeps of entries taken out (ADR-0013, amendment
  2026-10-21) — none where the batch leaves the queue holding none — and
  keeps each queue's places as it left them, with every record it decides
  a condition on (`commit::kept`; ADR-0018, amendments 2026-11-14 and
  2026-11-15), so no batch reads or decrypts them again — each by its
  place kept inline in the map and hashed a word at a time
  (`encrypted_store::place::PlaceMap`), a batch settling each queue's
  first due from every entry's standing alone, never copying its body,
  and each record written in the room its form says (`Form::capacity`;
  ADR-0018, amendment 2026-11-17); a Message marked
  failed waits for no retry, its due time
  taken out with the mark; wait on queues (`wait_queues`, `Position`,
  `Watched`, `Moved`, `Waiter`; `storage/watch.rs`; open problem 46,
  ADR-0018, amendments 2026-11-12): each queue named with where its waiter
  last saw it stand, the place its next entry takes, answered at once where
  one stands elsewhere, else the moment a Publication, a hand-on, a turn or
  a Replay puts an entry in one, with the first of what is due in it read
  as the wait is answered; and a queue's head (how many entries were ever
  taken out of it), a Work Process Instance (its turns) and a key of the
  Instance Key table (held or not), each answered the moment a write moves
  it, the operator's acts asked of a node by the place of the last
  (`Watched::Acts`) and one act by its decision (`Watched::Act`), each told
  by the administration database's writer as it writes the act or decides
  it, and the administration database's `membership` table by its latest
  write (`Watched::Membership`, told by the write of a row, read for a wait
  by `Embedded::stands`, which reads each count from the database keeping
  it; 2026-11-13) — told by the embedded Storage node's one writer to
  every waiter on what it moved as soon as the batch is readable, but quietly,
  never woken, to the node's own (`Waiter::of`) whose claims in that write
  hold every Message it put there (`storage/watch/moved.rs`), the writer
  keeping where it left each waited on now and the latest `UNWAITED` none
  waits on (`[tuning] storage_unwaited`, 16,384 by default, on the only
  Storage node and on a primary among several alike), the longest unwaited
  let go first, so a wait reads the store only for one not kept
  (`storage/watch/known.rs`) — and with none once its bound passes,
  or the Storage node's `HOLD` (`[tuning] storage_wait`), never an error; a
  waiter renewed (`Waiter::renew`) ends the wait under way so its caller
  asks again naming more, and a
  waiter stopped ends its wait at once in process, and over the wire at
  the Storage node holding it, by the wait's token asked over another
  connection (wire operation 38), no node looking whether its waiter
  stopped; a Storage node that stops, or a primary that steps down, refuses
  every wait it holds as a standby's (`PersistError::Standby`), so the node
  waiting asks the next at once; read what a Message is acted on under its
  claim as one request (`read_claimed`, `Claimed`, `storage/claimed.rs`;
  wire operation 39, answer 27; open problem 46, 2026-11-12): its place in
  its queue, its Journey, the Message the Journey holds last and the
  record of the Stream that Message's first Section is over, each found by
  what Xmip Storage keeps of it in columns, the four reads one by one where
  nothing answers it whole; claim a
  Message by its Journey (set the holder where there is none or
  the last claim lapsed, time-limited, on the Storage node's clock) — once
  durable, or ahead of its sync (`claim_ahead`, ADR-0018, amendment
  2026-11-12): answered once decided and readable, with when it is durable
  (`Durable`), so a send under it is prepared while it syncs and lets its
  far end see nothing before, its default `claim` answered once durable so
  what cannot answer sooner stays correct — renew it, release it; hand a
  step on — its result, the Messages it made, the
  Journeys of the Messages that follow, the queues the Message leaves
  (`HandOn::leaves`)
  and the places it takes (`HandOn::queued`), the queues it moves to the
  end of keeping what its place kept (`HandOn::requeued`, an Operator's
  Resume), the queue it waits in Failed and why, entered
  in that queue's index of failed Messages (`HandOn::failed`), the queues
  whose index it leaves (`HandOn::cleared`, an Operator's Resume or
  Dismiss), the queue it waits in for a retry and how long, its due time
  kept at its place there on the Storage node's clock (`HandOn::waits`,
  `Held::due_unix_nanos`; a read answers with that clock beside the
  entries, `HeldQueue::read_unix_nanos`, and `HeldQueue::due_in` says how
  long one still waits, so no two clocks are compared; problem 43),
  and the claim released, or kept for a holder that goes on at once
  (`HandOn::kept_for_nanos`, a held Message moved to a Port its node
  sends), as one atomic write; write an
  audit record to the runtime database; `keep_audit`, the audit keeper,
  which the primary runs itself, a page of 256 to a synced write, woken by
  the write that fills it (`embedded::keeping`; ADR-0070, amendment
  2026-12-27), moving each to the audit database exactly once, by its
  identifier — a record of an act on a Message, which carries the Message
  in full (`Audited`), with the bytes of every Stream its Sections are over
  copied beside it a chunk at a time, a Stream two Sections share once, and
  each Stream's own record — its length, chunks, SHA-256 digest and when it
  was written — kept as a row of `audit_stream` in the record's own write
  (ADR-0070; `read_kept_audit_stream` reads the row, `read_kept_audit_chunk`
  the bytes, `ChunkReader::audited` holds each to both and refuses a copy
  that does not match, in words). The record's body — its record and the
  Message it carries — is kept as a Stream is, in chunks of the size the
  caller hands `keep_audit`, the runtime's Stream chunk, in
  `audit_body_chunk` beside its row (`KeptAudit`), its length, chunks and
  SHA-256 taken as they pass laid out in the row, read a chunk at a time by
  `ChunkReader::audit_body` and held to them (ADR-0070, amendment
  2026-10-10). And the keeper chains each record in its writer's audit chain
  as it keeps it, once by its identifier, in the order written (`chain`;
  ADR-0070 clause 5): its number there, the digest of the record before it
  and its own over its canonical form — the kept row but its own digest and
  the keeper's time, and its Streams' records (`chain_digest`) — the head of
  each writer's chain kept in `audit_chain_head` in the record's own write,
  so it goes on after a restart — chained by the estate's one rule,
  `xcore::audit_chain`, its SHA-256 `codec::digest` (ADR-0070, amendment
  2026-11-13); `Ask::AuditChain` finds a writer's records in their order by the
  `audit_chain` index for the walk (`xmip-core-audit`'s `audit_chain::walk`,
  called by the runtime); and
  what an operator changed, each type in a table of its own
  (`storage::operator_state`): `scope_pause`, a row for each scope paused
  on a node, gone once resumed, and `subscription_state`, a row for each
  Subscription an operator paused or resumed. And
  the cluster's membership, in a table of its own, `membership`
  (`storage::membership`; ADR-0056, amendment 2026-11-13): a row for each
  start of each node, keyed by the process it runs in, drawn new at each
  start, its every value in a column of its own — which start of its node
  it is (`start`, the number its node took above its last and never below
  its clock, kept before its first write), the node, its roles and
  its capability's evidence, its operate and sync addresses, its place
  among the Storage nodes, the save and serial of the slice it runs — and
  Xmip Storage's own: when it started and stopped in order, the table's
  write count at its last write, and whether it is its node's latest row;
  written by `write_member`, which, for a process with no row, registers
  it, making its row its node's latest and the one before it no longer so,
  in one write, and for a process with a row updates that row alone, its
  latest kept and no other row touched, so an earlier start's stop leaves
  its successor the member, and refuses a process writing its row as
  another node (ADR-0056, amendment 2026-11-19); a process registers only
  above its node's latest start, so one whose first write lands after a
  later start registered is refused, `PersistError::Superseded` carrying
  the later start's number (answer 32 over the wire), nothing written, and
  a process writing its row under another start is refused too (ADR-0056,
  amendment 2026-11-20); and stamps a stop the row
  says with Xmip Storage's time; the members now read by `read_members`, each
  node's latest row by one range of the index holding only those
  (`membership_latest`), so the rows kept, never deleted (ADR-0040,
  amendment 2026-11-13), cost a read nothing; persist reads no word of a
  row. And an operator's acts, in a table of their own, `operator_act`
  (`storage::act`; ADR-0014, amendment 2026-11-13): each by its `UUIDv7`,
  every value in a column of its own — the node it is asked of, by its
  scope and that scope's name-based identifier, what it acts on, the act,
  who asked, how proven, the certificate they presented, the role, the
  relay and the door — and Xmip
  Storage's own: its place among its node's acts, when it was asked and
  decided; asked by `ask_act`, which, asked again by its identifier after a
  lost answer, writes nothing; decided once by `decide_act`, a conditional
  write that takes effect only where it is still asked; read by
  `read_acts`, a node's acts after a place by one range of
  `operator_act_node`, or only those still asked by one range of
  `operator_act_open`; kept, never deleted (wire operations 41 to 43). And
  the secrets Locations present, in a table of their own, `secret`, each
  value sealed by Xmip under the administration database's data key, its
  name and kind bound in, before any store keeps it (`secret::sealed`): set by
  `write_secret`, which keeps the identifier of the one it replaces, read
  with its value by `read_secret` for the node that presents it
  (`StoredSecrets`, the `xcore::Secrets` a node is handed), and listed
  without values by `list_secrets` (ADR-0019, amendment 2026-10-29). And the
  debugger of the cluster, in three tables of its own (`xmip-core-debugger`):
  `debugger`, whether it is active, `breakpoint`, each one set, and
  `paused_journey`, each Journey paused at one until a node moved it on:
  changed by `change_debugger`, read by `read_debugger`, a change told to
  every node that waits (`Watched::Debugger`; wire requests 91 and 92). An
  activation ends as the cluster's first writer opens the store after every
  node stopped. And
  what each node attempted across the firewall, for the Firewall & Proxy Report (the
  owner, 2026-12-08: *Open and closed, what are Xmip banging*), in a table of
  its own, `crossing` (`storage::crossing`, `CrossingRecord`): a record to
  a node, a direction, a protocol, a place — a TCP port, or the path a
  file-based Location touches — and the peer on the other side as the node
  knew it, its identifier the first 128 bits of the SHA-256 `codec::digest`
  of those five, each length-prefixed; every value in a column of its own,
  the attempts and the refused among them counted, the first and the last
  attempt's times by the node's clock, none of them set by Xmip Storage;
  written by `write_crossings`, each over the record of its key, with no
  read, and read whole by `read_crossings`, by one range of `crossing_node`,
  in the order of the key (wire operations 49 and 50, answer 35). Every
  write but a Stream chunk and a crossing returns once it is durable: those
  two are durable with the writer's next durable write, as a node's counts
  ride the commits it makes anyway. Every operation is all or nothing: one
  that fails half-way writes nothing of itself. A request asked again after
  a lost answer does nothing twice: a Publication is kept as written by its
  Message, with the digest of what was asked — of every identifier it
  carries: its Message, Journeys, places held and their queues, Dead
  Message Queue entry's queue, audit record, claims asked with their
  holders and tokens, and its lease, never its bodies —
  so asked again it writes
  nothing — no Message another node moved on since is written back or
  queued again — and answers the claims of it still held under their
  tokens, while another Publication of that Message is refused, one built
  again drawing a new audit record and new tokens (review of
  2026-10-06; the `publication` table on a database server); and a hand-on
  asked again is `true` while one after a mere release is `false` — the
  claim keeps which of the two ended it. And `query`: the identifiers of the
  records one index of one table finds (`Query`, `Ask`, `Span`), which the
  caller reads as it reads any record.
- **Laid-out columns** (the owner, 2026-10-09: *Store it in the clear*,
  *All columns shall be laid out*) — the Journey, Journey entry, Journey standing, Message,
  held, Dead Message Queue, crossing, audit, scope pause and Subscription state tables keep every
  single value of their records in columns of their own, in the clear,
  beside the sealed body; a list — Sections, context, properties,
  declines — stays in the body alone, never a table of its own. An audit
  record holds no reference but its Journey, Message and execution: its
  artifact spelled out — kind, name, version — and its node and cluster by
  name, as its origin's location says them (the owner, 2026-10-09: *In an
  Audit you can't have references, it should be spelled out*). Each Stream
  it carries is a row of `audit_stream` — the record, the Stream, its length,
  chunks, digest and when the Ledger wrote it, in the clear, found by the
  Stream (`Ask::AuditOfStream`) — and its bytes are in `audit_stream_chunk`
  (ADR-0070; the owner, the same day: *the whole shebang goes to audit*).
  A Work Process Instance is a row of `process_instance` — its Work Process,
  its turns, whether it has ended and when Xmip Storage last wrote it, in
  the clear, its state sealed in the body — found by its Work Process, newest
  written first (`Ask::InstancesOf`, index `process_instance_work_process`;
  ADR-0066, amendment 2026-11-25), its keys in `instance_key` beside
  it. Each step a Message takes is a row of `journey_hop` (`Hop`,
  `HopRecord`): received at a Receive Location, work-processed by a Work
  Process or sent through a Send Location, the node that took it, the
  Definition, for a send its Send Port, the Message, its Journey and when,
  written in the Publication or the hand-on that takes the step and named
  from its Message or Journey and its step, so a step taken again is one
  row at its latest; found by its Message (`Ask::HopsOf`) and by its step
  and Definition, newest first (`Ask::HopsAt`; ADR-0066, amendment
  2026-12-09).
  The writer
  says the values, typed, beside the body (`XmipJourneyFacts`, `XmipJourneyEntryFacts`,
  `XmipMessageFacts`, `AuditFacts`; the runtime fills them in one place from its objects); the
  times are Xmip Storage's, on its clock. A database server keeps them as
  columns and indexes; the embedded engines, which have no columns, keep
  each index as entries of its own, their values in the clear as the
  server's, written in the record's own batch, the entries of a record it
  replaces or removes taken out with it (`storage/columns.rs`). The other tables — chunks,
  queues' places, publication, replayed, claim, the runtime database's
  audit queue and the kept audit records' body and Stream chunks — keep what
  they kept.
- **`Embedded`** — the embedded Storage node: the runtime database, the
  administration database and the audit database, each an `EncryptedStore`
  over the engine the program gives it — RocksDB for the runtime database
  and SQLite for the other two, each a store of its own, for a node;
  RocksDB on disk and SQLite in memory for a Storage node under test. The
  audit database is a data domain of its own (ADR-0070, amendment
  2026-10-10), so it may be on other storage than the other two. Every runtime write goes
  through one writer, which takes every write waiting into one batch under
  one sync: group commit, and the one place a claim's condition is decided.
  No thread of its own decides a batch: the caller that finds none being
  decided leads it on its own thread, the writes arriving meanwhile wait
  for the next, and once its own write is answered it hands the lead to
  the first still waiting (`storage::commit::Waiting`; ADR-0018,
  amendment 2026-11-01). A batch that panics before it reaches the engine
  answers its writes with an error, and the lead goes on; one that panics
  once it may be in the engine stops the Storage node, as a failed sync
  does. A Publication is handed over by value
  (`XmipStorage::publish`). **A place a batch makes new is never read**
  (ADR-0018, amendment 2026-11-14): a queue's next place, and a
  Publication's Message, its Journeys, their claims, their places in a
  queue and its Dead Message Queue entry — their identifiers drawn fresh —
  are kept as found empty (`Batch::absent`), and a record made new is
  stamped and laid out as it is made (`Batch::created`), never decoded
  again for its columns. **The writer keeps what it wrote** (ADR-0018,
  amendment 2026-11-15; `storage::commit::kept`): each record a later batch
  decides a condition on — a claim, a Journey, a queue's entry, its index
  and its places, its places by when each is due, a holder's count, the
  audit sequence, a failed Message's and a Dead Message Queue's records, a
  Work Process Instance and its keys — kept as the last batch left it,
  once that batch is in the engine, and read from there (`Batch::before`),
  neither from the engine nor decrypted again: a Message's hand-on reads
  none of what its Publication wrote. The writer's copy is trusted, not
  authenticated against the store again; every other read is. At most the
  Storage node's `[tuning] storage_writer_kept` bytes, `WRITER_KEPT`,
  each record counted as memory holds it — its place inline twice and the
  room its value was written in —
  sixteen mebibytes, by default (`Embedded::keep_written`,
  `standby::Timings::writer_kept`), the first kept let go of first; a node
  opened anew or a standby promoted keeps none, and a writer that panicked
  forgets them. A record a batch replaces is laid out once, over what the
  batch read of it (`Batch::replaced`): stamped, and only the index entries
  the two differ in written. Every place a batch writes, reads or keeps is
  found by its bytes, as the store seals it for, each value kept once. A
  batch is written, answered, then synced: every write but a Publication,
  a claim asked ahead and a hand-on is waited on until durable, and a
  Publication is answered with its claims and its durability
  (`storage::Durable`), so its sends are prepared while the log syncs
  (ADR-0018, amendment 2026-10-20), as a claim asked ahead is with its own
  (amendment 2026-11-12); a hand-on is answered once durable, with its
  durability, for what its batch worked for it, which its Message's own
  share counts (amendment 2026-11-15). The sync is a thread of
  its own (`xmip-storage-sync`), handed each batch once it is written, so
  the writer decides the next batch while the last syncs and one sync makes
  every batch written meanwhile durable together (ADR-0018, amendment
  2026-10-21).
  Each operation is decided on a stage of its own over the batch, and the
  batch takes the stage only once the whole operation has been decided —
  a batch that wrote nothing yet, a lone write's, takes its first stage's
  writes as they are, never moved one by one (ADR-0018, amendment
  2026-11-20). **Nothing a Message's batches write is copied or grown to
  be written** (the same amendment): each record in the room its form
  says, its facts' words counted (`Form::capacity`; a boxed one's the
  value's), each varint written from the stack (`codec::varint::encoded`),
  a queue's hold kept as it came and a claim written from itself, no
  index entry's key made for an index whose column the record lacks, the
  records stamped where they are in the batch, and the batch sealed into
  one buffer of engine keys and one of sealed values, each made once with
  the room the batch takes (`encrypted_store::sealed`): an engine is
  handed each change borrowed where it lies (`BorrowedChange`), and a
  standby's copy of it owned (`Change`).
  A batch that writes nothing — a Publication, a hand-on or a claim asked
  again and found written — is durable with the latest batch handed to the
  sync, never before what it found is, and says what it worked itself,
  never the latest batch's (`Durable::beside`). **A sync that fails stops the
  Storage node** (fail-stop, `EncryptedStore::sync`): the writes before it
  are in the engine, readable and perhaps answered, and may or may not
  reach the disk, so every read and write through the store is refused
  from then on, and the node holds what its log holds once it is opened
  again. A lease, a due time and every stamp the writer decides are on
  Xmip Storage's clock: the wall clock read once as the node opens its
  databases, counted on by the monotonic clock
  (`xcore::Clock::monotonic_nanos`), so a wall clock stepped while it is
  the primary moves no lease; a node promoted opens it anew, on its own
  wall clock.
- **`StorageServer`** — a Storage node serving `XmipStorage` over Xmip's
  mutual TLS (`xmip-core-library-tls`, `Identity`), the protocol agreed as
  `xmip-storage/1` by ALPN: a length and a request, a length and an answer,
  each a frame of `xmip-core-library-net`'s (`net::frame`) holding the
  record in its one binary form, `xmip-core-library-codec`'s
  `codec::form::Form`, the form either database seals it in; a thread per
  connection, synchronous. It admits as a node only a certificate that
  authenticates servers too and whose common name is one of the cluster's
  nodes, the list its node's slice carries and the server is started with
  (`StorageServer::start` and `several`, `server/admitted.rs`, compared by
  `tls::Name::one_of`; ADR-0034, amendment 2026-12-06); any other asks it
  nothing. Until 2026-12-06 any certificate of the cluster's authority that
  authenticated servers was a node's, and the authority issued one to any
  client on the premises that proved a name. Its listener is bounded as every listener of
  Xmip's own parts is (`net::accepting`, `tls::bounded`;
  `storage/server/accepting.rs`): at most `[tuning] storage_connections`
  at once (1,024), `storage_handshakes` of them in their handshake (64),
  a connection past either closed as it is accepted, each handshake done
  within `storage_handshake` in all (five seconds), however it is read,
  before a request is read, and a failed accept asked again after a pause
  that doubles, 1 ms to 100 ms (`storage::LISTENER`, the defaults;
  `StorageServer::limit`, the node's). While it closes connections past a
  count it says so (`StorageServer::refusing`), which its node publishes
  at `<node>/storage`. A stop ends every connection's reads
  (`net::reads`), one that waits at once and any other at its next, and
  joins every connection's thread: a handshake in progress and an idle
  connection end there, and the question in hand is answered, so neither a
  node that asks nothing nor one asking again as soon as it is answered
  holds the stop (ADR-0018, amendment 2026-12-28). It
  counts what each node's requests came to, from their answers — the
  Publications it wrote (a Publish, a Work Process's
  Turn) and the Journeys it took and handed on (a HandOn, a Turn), never a
  claim lost or given back, a request refused or one a standby answered —
  against the node its certificate was issued for, its common name read by
  `tls::Name`, a person's connection never; and hands the counts out
  (`StorageServer::peers`), the traffic between nodes measured where it
  passes (ADR-0052, amendment 2026-11-11). A wait on queues (wire operation
  37, by a token its node chose and for the holder its claims name,
  answered with what moved and what is due in each queue of it, answer 26)
  is held
  as a `Waiter` of its own, at most `StorageServer::hold_waits` (the Storage
  node's `[tuning] storage_wait`, `storage::HOLD`, a minute, by default),
  ended by its token (wire operation 38, an end that overtakes its wait
  kept for it) and refused as a standby's as the server stops, so a stop
  never waits one out and the node waiting asks the next Storage node. A
  claim asked ahead (wire operation 40) is the one request answered in two
  frames: the claim once readable (answer 4) and, where it was taken, once
  it is durable there or why it is not (answer 28), nothing else read on
  its connection between; the client keeps that connection out of its idle
  ones until the claim's `Durable` reads the second frame on its first wait
  (`Durable::fetching`), and one never waited on closes it with its last
  clone, so no second frame is read as another request's answer
  (`storage/client/ahead.rs`; ADR-0018, amendment 2026-11-12).
- **`StorageClient`** — a node reaching the Storage nodes its `[storage]
  nodes` lists, round robin, moving to the next when one does not answer and
  passing over one that did not for its pass-over; each connect and read is
  bounded by its timeout, both given to `StorageClient::new` from the node's
  `[tuning]` (`storage_timeout`, `storage_pass_over`; five seconds each by
  default, `storage::client::TIMEOUT` and `PASS_OVER`). The pass-over is
  counted on the monotonic reading of the client's Clock:
  `StorageClient::with_clock` takes it, `new` hands in `SystemClock`
  (ADR-0068, amendment 2026-11-15). `storage::statement` binds
  it to one Storage node for a whole statement — a receive cycle's chunks,
  Publication and Journeys — which fails with that node rather than moving
  on (the owner, 2026-10-03). A new connection first asks what its Storage
  node is (wire operation 29): a standby is passed over, and so is a primary
  of an epoch before the latest the client met; a standby asked anyway says
  it is one, and the next is asked; where every one refused, those that
  said they are standbys are asked once more, so a request asked across a
  primary's stop in order is answered by its successor, whichever it asked
  first (ADR-0056, amendment 2026-11-24). A standby's connection is kept and asked
  what its node is again before it is used (`client/connected.rs`,
  `Node::held`), and a client told who follows the primary keeps live ones
  to each, as many as it held to the primary at once, opened on a thread of
  their own (`client/waiting.rs`), so the standby that
  succeeds a primary stopped in order is asked at once by every thread, with no new
  handshake, held to its epoch (ADR-0056, amendments 2026-11-23 and
  2026-11-24).
  `StorageClient::reached` says what it
  last came to with each — what a node publishes at `<node>/storage` — and
  `StorageClient::following` whether each follows the primary now, from
  the primary's one list: every wait the client asks names, beside what its
  caller waits on, where the primary's count of who follows it stands
  (`Watched::Standbys`), and where that moved it reads the list once (wire
  operation 47), matched by the place the primary worked out for each
  standby from the certificate it proved, never by a name, so a standby stopped is shown so as soon as its primary
  knows, never as what it said when last asked (problem 95; ADR-0056,
  amendment 2026-11-22). A
  node that is itself the Storage node calls its `Embedded` in process
  instead: both are `XmipStorage`, so nothing above knows which it has.
- **`standby`** — embedded Storage nodes as a primary and its standbys
  (ADR-0056, amendments 2026-10-22, drafted, and 2026-11-08). `StorageNode`
  is one of the Storage nodes a cluster lists, over its three engines: it
  asks every one listed what it is (`Standing`), keeps its own place among
  them where one answers as its own process (`StorageNode::place`, what its
  node's membership row says), follows a primary that
  answers, and is promoted only where every one listed answered and none
  of them is a primary. Among ready nodes the latest epoch wins. Within
  that epoch a returning writer takes precedence, then the most advanced
  copy, then list order. After the candidate saves the next epoch,
  every one listed asked again holds an earlier one, so at most one is
  promoted in an epoch (amendment 2026-11-22). A primary that vanishes —
  killed, its machine lost, cut off — is waited for, never replaced:
  automatic failover returns with a witness (the owner, 2026-11-08). A
  primary stopped in order hands over (`standby/succession.rs`; the owner,
  2026-11-23; amendments 2026-11-23 and 2026-11-24): every write synced and
  handed on, each of its connections says it stopped (`Shipped::Stopped`),
  naming its successor, the first standby handed every write, where its
  stop drained — one an operation outlasted takes no write more and names
  none; that standby, ready, holding every write and of its epoch, syncs
  once, keeps the next epoch in one durable write, answers so
  (`Succeeding::Kept`), and is promoted where every other one listed
  answers, none is a primary and none other holds that epoch, the primary
  that handed over not asked once it acknowledged that epoch
  (`Shipped::Acknowledged`), and asked as every other where it did not; a
  standby told another succeeds rests a beat and follows it. The primary
  waits for that answer for as long as its successor says, each beat, that
  it is keeping the epoch still (`Succeeding::Keeping`), the silence counted
  again from each, so a slow disk lengthens the stop rather than leaving the
  cluster without a primary, and only the successor's silence ends the wait
  (problem 161; the owner, 2026-12-05; amendment 2026-12-05;
  `standby/tests/handover.rs`). An operation
  asked of the stopping primary is held until it handed over, then refused
  naming its successor, and the successor holds what it is asked from its
  answer until it serves. Only a Storage node listed follows, by the
  certificate it proves, the leaf the primary kept as that one presented
  it, its place the primary's to work out (`standby/proven.rs`). Only a
  caller that proved a node is looked for among them: a certificate of
  another authority is refused by its handshake, and a person's in words,
  neither ever having the primary ask anyone (`server/admitted.rs`). A
  node whose leaf none presented when last asked has each asked again, one
  round at a time and none within `[tuning] storage_silence` of the last,
  since a primary asks each that often anyway; a `follow` refused
  meanwhile is refused as not listed, asking none (problem 160;
  ADR-0056, amendment 2026-12-02; `standby/tests/admitted.rs`). The former primary
  keeps its positions again, so it follows its successor on from where it
  stopped, never copied whole. A standby is following
  (`StorageNode::is_following`) only once its primary has handed it a frame
  on its connection, a beat at once where it has no write to hand, and its
  node is told each change of what it is (`StorageNode::telling`). Each
  epoch is written, durable, before a role is taken in it, and a promotion
  whose epoch cannot be written fails; its positions are given up by writes
  not synced on their own, durable in order with its first sync as the
  primary.
  `Copied` numbers every write an engine takes, in
  the order taken, into `Copies`, the writes kept for a standby behind; a
  standby asks to follow (wire operation 30 or 73) and is handed them in order
  once they are synced on the primary, never before (`Copies::since`, up
  to how far each database is synced) (`Shipped`), or a snapshot of each
  database first, synced before it is said whole, where replay cannot resume,
  with its data key handed inside the mutual TLS and wrapped under its own
  key-encryption key (ADR-0063, amendment 2026-10-22) — the standby
  copying — from when it stands by the primary, where it holds no
  history's writes — then catching up on the writes taken while each was
  read, then ready, and promoted only once ready (`Bootstrap`; ADR-0056,
  amendments 2026-11-12 and 2026-11-15). `StorageServer::several`
  serves one; `StorageNode::served` refuses every operation while it is not
  the primary (`PersistError::Standby`) — a wait on queues held by no loan,
  so a primary's stop waits for none, and refused as it steps down or, once
  its stop has handed over, naming its successor, its node's own wait
  asked again at once of the new primary — and
  `StorageNode::reaching` is the
  node's own Xmip Storage, its databases while primary and the primary over
  the wire while not. A stop serves nothing more, waits for every operation
  under way, and hands on everything written before the standbys'
  connections end, at once (problem 94): it wakes the shipping that
  waits out a beat — which reads what it waits on before whether its node
  stops, so a stop between the two is never waited out a beat — and cuts a whole copy it hands on short before its next
  page, the standby copying still and never promoted. Each turn of the
  shipping hands its writes on in one write, a frame each
  (`wire::appended`). A standby's stop
  ends the read of its primary's next frame at once, on every operating
  system (`net::reads`; the read is the estate's watched connection,
  `net::watched`, its silence counted on the node's Clock); a primary's
  ends the wait for a whole copy's receipt the same way, and lets the
  receipt of its last writes arrive within the silence, so the hand-over
  is not lost; and a standby's whole copy's wipe of its
  own databases looks at the stop between pages, each scan on from the last
  key it removed. A primary knows each standby by the node its
  certificate names — read by the reading the traffic counts use, its
  address kept as evidence — and counts what it hands each: each write,
  each entry of a whole copy, and the bytes of both, added atomically as
  each frame is sent and kept across the standby's connections while the
  primary runs (`standby/followers.rs`). `StorageNode::followers` lists
  each standby following now with its counts, how many writes it is
  behind and its place among those listed — what the primary's standing
  says, what its node draws as *copies to* (ADR-0052 and ADR-0056,
  amendments 2026-11-13), and what every node shows of each standby, each
  change of who follows told to every wait on the primary (amendment
  2026-11-22). Each nonempty shipping turn ends with a beat that tells
  the standby to sync the databases it changed. A full batch also triggers
  a sync locally, including when following a primary that only sends idle
  beats. A completed whole copy syncs at its replay boundary before the
  standby reports ready. An orderly handover syncs before promotion.
  No elapsed interval triggers a write flush. Idle beats and peer silence
  detection remain separate from batch completion. What
  bounds its dealings with the others, `Timings`, and their defaults are
  `standby/timings.rs`.
- **`database`** and **`schema`** — what each data domain's database is
  kept on, `Technology` — `rocksdb`, `sqlite`, `postgresql`, `mssql` or
  `mariadb`, as each domain's own table in the configuration names it in
  `storage` (the owner, 2026-10-10: *I would do it like runtime, storage,
  connection string*), read once by `database::technology`, which refuses a
  word that names none and an embedded engine the domain's database is not
  kept on, and which `database::problems`, what a node starting is held to,
  and the runtime's `storage::keeping`, what a Quest probes a node's
  configuration by, both call (ADR-0072, amendment 2026-11-10) — and a
  database server Xmip Storage is in front of
  (option A): the one reading of a connection, in the server's own form
  (`host=… port=… dbname=… user=…` for PostgreSQL,
  `Server=…,<port>;Database=…;User Id=…` for SQL Server,
  `Server=…;Port=…;Database=…;User=…` for MariaDB), and every
  table the three databases — runtime, administration, audit — keep there,
  its searchable columns and its indexes (`schema/searchable.rs`, each
  index numbered once for the embedded engines), with the scripts IT runs
  for each server in its dialect (`schema/dialect.rs`), per data domain
  so each may be on a server of its own (`scripts`: `01-roles.sql`, then `02-<domain>-database.sql` and
  `03-<domain>-schema.sql`), which `deploy/database/<server>/` holds and
  the estate root's `cargo test --test database` holds to it. The backends themselves follow
  as technologies of this crate, `xmip-core-persist-postgresql` first.
- **`schema::version`** and **`schema::upgrade`** — the schema version
  each database holds (problem 41; ADR-0015, amendment 2026-10-20).
  Every database records it in a table of its own, `schema_version`, a
  row for each version it has held with when; it holds the highest. Every
  table, column and index says the version that added it (`since`), so
  the schema at a version is what was added at it or before, and
  `upgrade(server, from, to)` writes `04-<domain>-upgrade-<from>-<to>.sql`
  for each database, the difference between two releases: tables made,
  columns added, indexes made, and each version reached recorded — never
  a drop or a rename, which the definition cannot say. `schema::VERSION`
  is this build's, `1` until the first release, which records its
  fingerprint in `RELEASED` so a released schema cannot change again. The
  embedded Storage node brings each database to `VERSION` as it opens
  (`Embedded::versions`) and refuses one that holds a newer version, in
  words naming both (`PersistError::Schema`).

## What a failover loses

A Storage node alone loses nothing it acknowledged: a write is answered
once it is in the engine and waited on until it is synced, and a
Publication's sends let a far end see its Message only once it is durable,
as a send under a claim asked ahead does only once the claim is, so what a
killed process takes with it was never acknowledged, nor seen by a far end. A Storage
node killed between a Publication's answer and its sync leaves exactly
what was synced before (the runtime's `tests/ledger/unsynced.rs`).

Between a primary and its standbys it is otherwise. **A primary stopped in
order hands over at once** to a standby holding every write it took, which
keeps the next epoch and is promoted, so it loses nothing and stops no work
(the owner, 2026-11-23; ADR-0056, amendment 2026-11-23). **Failover waits
for a primary that vanishes to return.** There is no witness and no quorum,
so otherwise a standby is promoted only where every Storage node listed
answers and none of them is a primary (the owner, 2026-11-08; ADR-0056,
amendment 2026-11-08): a primary that is gone without handing over —
killed, its machine lost, cut off — is not replaced, nor is one stopped in
order while no standby was ready to succeed it, and until it is back the
nodes that cannot reach it store nothing, each publishing Done at
`<node>/storage`. Automatic failover returns with a witness (open problem
45).

- **Blackout with the original disks.** A crash clears the in-memory
  replication counters. The primary gave up its follower positions on
  promotion. A clean stop saves them again. A new disk has epoch zero,
  and a follower lacking a history persists its copying state before
  adopting a primary's epoch. A ready store in an established epoch
  without a history therefore identifies the returning writer. Recover
  its synced Ledger in a fresh history before rebuilding the copies.
  Record counts alone would let a lagging standby overwrite acknowledged
  Journeys. The Runtime Ledger blackout tests exercise both disk orders.
- **Permanent disk loss.** Acknowledgement waits for local durability.
  Asynchronous replication cannot recover data that existed only on a
  destroyed disk. Restoring an older backup is a separate recovery case.
- **No second primary.** A primary cut off from its standbys serves on
  alone, and they wait; none is promoted beside it, so no two epochs take
  writes at once. Nor do two in one epoch: a Storage node to be promoted
  keeps the epoch before it asks every one listed again, and is promoted
  only where none other holds it (ADR-0056, amendment 2026-11-22).
- **A Send Location may retry.** If the destination accepted a Stream
  before the sender recorded success, recovery can deliver it again.
  The destination can recognize the original deduplication key. The new
  epoch fences old claims. A recovered Send Port Group resumes unfinished
  members and keeps durable completions.
- **A Publication can be retried.** A lost reply can lead to the same
  request again. A durable decision returns its existing claims
  (`Decided::Before`).

- **Incremental recovery.** A returning standby offers operation 73.
  If the connection fails before the first frame it retries operation 30
  with the same certificate and witness settings. Initial and legacy
  copies use the full snapshot. Retained replay takes precedence in both
  protocols. After a history change or replay eviction the primary sends
  frame 9 to start comparison and frame 10 for each bounded inventory.
  Each entry carries the engine key and SHA-256 digest of the sealed value.
  The standby replies with one byte per entry, 1 for a needed value and
  0 for a match. Requested values use ordinary snapshot frames. An empty
  inventory closes the range through the last key without a reply.
  The replica verifies the requested values and deletes obsolete records,
  preserving its own standing and locally wrapped data keys. Both sides
  still scan the databases. Only different values cross the connection.
  Comparison adds no journal or extra persistence to normal writes.
- **A standby taking a snapshot is never promoted until it is ready** (ADR-0056,
  amendment 2026-11-12). The primary reads each database page by page
  while it writes on, so the pages reflect a write taken meanwhile in part
  — a batch whose keys fall on two pages, older on the one read before it
  and newer on the one read after. The standby is *copying* until the last
  page is in, then *catching up* until it has replayed, and synced, every
  write up to where the primary's read of each database ended, which the
  primary sends with each database's end, then *ready*. The state is kept,
  durable, in its runtime database, so a standby whose replication was cut
  after the last page, started again, is still catching up and not
  promoted — the write in part never becomes the Ledger — and says so in
  its standing and at `<node>/storage`. It goes on catching up only from a
  primary of the epoch it was copied in, and takes a new snapshot from
  any other (`standby/tests/interrupted.rs`, `standby/tests/bootstrap.rs`).
- **Writes during a snapshot.** Each database registers the next write
  before its first page. When the ordinary replay window evicts a write
  that the copy still needs, the primary keeps its original numbered frames
  in encrypted temporary files for that connection. Oversized writes share
  their existing file. Replay waits for every write in a segment to sync
  and releases each segment after sending it. A disconnect drops the
  remaining files. A scratch failure invalidates the copy without undoing
  a committed write. The ordinary window still uses `[tuning] storage_kept`.
  Allow temporary disk space for writes that accumulate faster than the
  standby can take them. Recovery needs replay to outpace new writes.
- **A standby waiting for its first whole copy is never promoted**
  (ADR-0056, amendment 2026-11-15). One holding no history's writes —
  started empty, or a former primary, which gave up its positions — is
  *copying* from when it stands by a primary, written before it keeps that
  primary's epoch: of that epoch and holding none of its Ledger, it is
  never taken for one holding it. A primary killed before the copy began
  is promoted again once both are back, even listed after the standby, and
  the standby takes its snapshot — never the standby promoted and the
  Ledger copied over from it (`standby/tests/uncopied.rs`).

## A record that fails its tag

`EncryptedStore::get` answers `PersistError::Refused { scope, reason }` — a
failure, never a missing record. The caller audits it as a failure with that
scope and reason (ADR-0062, ADR-0063 Consequences); persist does not audit on
its own, since a store should not choose its caller's sink.

## The engines

Each a technology mounted beside `.src` (ADR-0049, ADR-0015 amendment
2026-09-25), each storing ciphertext only:

| engine | store | crate |
| --- | --- | --- |
| `rocksdb` | the runtime database, the Ledger: Stream chunks, Messages, Journeys, claims and queues | `xmip-core-persist-rocksdb` |
| `sqlite` | the administration database and the audit database, each a store of its own; in memory for a Storage node under test | `xmip-core-persist-sqlite` |

`Engine::apply` writes a batch whole or not at all, durable on return: a
`WriteBatch` under one sync in RocksDB, a transaction in SQLite.
`Engine::apply_deferred` writes one whole and unsynced, durable with the next
synced write: RocksDB's write-ahead log without a sync — kept in RocksDB's
own buffer of the log until a sync writes it (`manual_wal_flush`), so it
never waits while another thread syncs the log, and goes with the process
until then — and SQLite's
write-ahead log committed under `synchronous = NORMAL`, synced with its next
`FULL` commit. `Engine::sync` makes everything written before it durable on
its own: RocksDB's `flush_wal`, a synced commit of SQLite's. It is how
`XmipStorage::write_chunk` writes a Stream's chunks, so
a receive cycle costs one sync, its Publication's, and how
`XmipStorage::write_crossings` writes a node's crossing counts, with their
index entries (`EncryptedStore::apply_indexed_deferred`). A chunk is its Stream and its
number in it, nothing more: a Stream ends where it has no further chunk. A
Stream is a record of its own (`XmipStreamRecord`, `write_stream` with its last
chunk, in the same unsynced write), written once and never changed: the one
home of its length, its chunks and the SHA-256 digest its writer took of its
bytes as they passed once (`XmipStreamDigest`; ADR-0070), which every Message
referring to it refers to by its identifier (the owner, 2026-10-09). A Stream
is read back a chunk at a time by `ChunkReader`, held to its length (a chunk's
bytes are shared, `xcore::SharedBytes`, so the Xmip Stream written of them keeps
the same ones): as a
reader, or a whole chunk as kept at a time (`ChunkReader::next_chunk`), and
over Xmip Storage it shares (`ChunkReader::shared`) a reader outlives the
call that made it — what the runtime lends one read of a Stream to every
departure of it through (open problem 38, 2026-10-19). A Ledger Stream's
read starts at a chunk where the reader took those before it
(`ChunkReader::shared_from`, the bytes it took given, so the length is
still held): what a departure fallen behind that one read asks for, the
chunks it missed and never one it took.

RocksDB's own encryption hook and SQLCipher are not used: each would be a
second way, for one engine (ADR-0063 clause 2). A device build leaves
`rocksdb` out and with it the C++ toolchain and libclang
(`prerequisite.toml`).

## What it is not

Not runtime orchestration, which is `xmip-core-runtime`'s. Not a range scan
by a record's key: a keyed hash does not keep the order of what it hashes, so
the chronological scans [`doc/record-identifier.md`](doc/record-identifier.md) describes for UUIDv7 keys
are the searchable columns' indexes, by a time column, not the lookup key,
and a queue's order is its index by place.
Not a pattern search: a name is found by equality alone. Not rotation: one
data key per store until the key home designs it.

## Verification

`cargo clippy --all-targets` and `cargo test`, here and in each engine: the
estate root's `.cargo/config.toml` makes every warning an error
(`[build] warnings = "deny"`). The workflow is manual-only and calls the
versioned shared workflow at `xmip-io/.github@v1`.
