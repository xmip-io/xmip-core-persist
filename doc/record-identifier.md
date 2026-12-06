# Record identifiers

**Every Xmip identifier is a UUIDv7**, per RFC 9562, minted by one
generator, `Uuid::now_v7()` behind `xmip-core`'s `id.rs`, and every record
Xmip Storage keeps is keyed by one.

**The engine does not see this key.** ADR-0063 encrypts everything Xmip
stores, and `EncryptedStore` hands an engine keyed BLAKE3 of a record's kind
and key (ADR-0063, amendment 2026-11-02), not the key itself, so a record's
name does not leak. A keyed hash does not keep order: what follows about
appending and range scans holds for the identifier, not for what RocksDB or
SQLite is keyed by. A scan by time
reads an index of its own, whose entry's key is the one engine key not
hashed, so it sorts (`EncryptedStore::apply_indexed`,
`EncryptedStore::scan_index`). That is the cost the owner's requirement
carries, and it is recorded rather than hidden.

RFC 9562 replaced RFC 4122 in May 2024 and defines versions 6, 7 and 8. The
highest number is not the answer: **v8 is deliberately vendor-defined and
experimental**, and v6 exists to reorder v1 for legacy migration. v7 is the one
designed for this job — 48 bits of Unix millisecond timestamp in the most
significant position, then random entropy.

**The timestamp leading is the point.** v7 values sort chronologically as
raw bytes, so identifiers minted in sequence sort in sequence. A Journey,
its Messages and its Streams sort into creation order without a separate
sequence column, which is what makes the execution history in section 3 of
`runtime-model.md` readable in order, and an index entry that carries an
identifier sorts by when it was made.

**The choice is the same on every target operating system.** Windows, Linux,
macOS, ARM and the industrial targets make no difference — UUID generation is
a library concern, and the Rust `uuid` crate emits RFC byte order
everywhere. What varies is not the operating system but two boundaries, and
both are worth knowing before someone meets them in production.

**Boundary one: .NET's `Guid` is not RFC byte order.** `System.Guid` inherits
the Windows COM/OLE layout, where the first three fields are little-endian. The
operator surfaces are .NET 11 (ADR-0014), so any identifier crossing into them
must use `ToByteArray(bigEndian: true)` and `new Guid(bytes, bigEndian: true)`.
Use the default overloads and the bytes come back scrambled relative to what the
store holds — the values still round-trip if you are consistent, and they stop
sorting, which is the entire reason for choosing v7. `Guid.CreateVersion7()`
exists from .NET 9, so .NET 11 has it.

**Boundary two: SQL Server sorts `uniqueidentifier` in its own order.** It
compares the last six bytes first, so a v7 written there sorts essentially at
random and behaves like a v4 — page splits, fragmentation, and inserts that get
dramatically slower at volume. RocksDB compares raw bytes and SQLite compares
BLOBs with `memcmp`, so RFC-ordered v7 sorts correctly in both. It matters
where Xmip identifiers are written into somebody else's SQL Server through
`xmip-core-transport-mssql`, an integration target, and wherever a
`uniqueidentifier` column would hold one, which Xmip Storage in front of SQL
Server, [decided, not built](../../../../doc/architecture/estate-map.md#database-server),
must keep in mind. Do not conclude from that literature that v7 is a bad
key — conclude that it is a bad key *in SQL Server*.

Two further cautions:

**v7 leaks creation time.** The millisecond is recoverable from any identifier
that leaves the estate. Inside Xmip that is a feature. On anything published to
an external party, treat the identifier as disclosing when the record was
made: Xmip's generator mints v7 alone.

**Same-millisecond ordering needs the counter.** RFC 9562 allows the `rand_a`
field to act as a monotonic counter within a millisecond. A queue that ingests
faster than 1 kHz and cares about insertion order must use it, or ordering
within a millisecond is random.
