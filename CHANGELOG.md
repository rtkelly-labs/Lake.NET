# Changelog

All notable changes to **Iceberg.NET** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). `CHANGELOG.md` is the release authority:
`.github/workflows/release.yml` publishes the version of the first cut section below `[Unreleased]`.

---

## [Unreleased]

### Changed

- The project is relicensed from MIT to the Apache License 2.0, ahead of the rename to Lake.NET (`VISION.md`). A
  `NOTICE` file credits Apache Iceberg and ships in every package. Packages already published (`0.0.1-alpha.1`)
  stay under MIT.
- **Breaking:** a commit whose outcome is not known is never sent again. After a server error, a lost response or a
  cancellation during the commit, the table is read to look for the snapshot: found means committed, not found (or
  unreadable) throws `CommitStateUnknownException`, keeps every file that was written and refuses to replay the
  producer or staged commit. `commit.status-check.*` sets the reads; `commit.retry.total-timeout-ms` now bounds
  retries (`docs/stability-and-retries.md`).
- **Breaking:** a write planned before the table's schema changed is refused instead of committed on the new schema.

### Fixed

- Cancelling, or failing to read a manifest, after the catalog applied a commit no longer reports it as failed, which
  led callers to write the same rows twice.

### Security

- Dependencies clear GHSA-mr7c-36pq-2g89 and GHSA-jhxf-6qff-p2jg: `System.Text.Json` 10.0.16, and
  `Microsoft.Bcl.Cryptography` 10.0.16, which the REST server gets through its JWT authentication.

## [0.0.1-alpha.1] - 2026-10-25

The first published build: an early alpha of `Iceberg.Net.Core`, `Avro`, `Puffin`, `IO`, `Catalog`, `Data` and `Linq`,
ahead of the first preview, `0.1.0-preview.1`. It exercises the release path and nuget.org trusted publishing from
`rtkelly-labs`; it is not a supported API release. `EntityFrameworkCore`, `Spark`, `Athena` and `Arrow` follow in a later
preview. The REST catalog server is not published until its storage-location checks land.

### Added
- Apache Iceberg table spec v1–v3 for .NET: types (including v3 `timestamp_ns`, `variant`, `geometry`, `unknown`,
  defaults), schemas, transforms, partitioning, snapshots, refs and row lineage, metadata JSON.
- Manifests and manifest lists (in-house Avro codec), Parquet data files (ParquetSharp), Avro data files, Puffin
  deletion vectors and theta sketches.
- Catalogs: in-memory, AWS Glue, Iceberg REST (OAuth2, SigV4, vended credentials, remote signing, idempotent retries,
  views, multi-table transactions) and JDBC/SQL.
- Writes: append, overwrite, insert, upsert by key, group replacement, delete by key, predicate or file, UPDATE and
  MERGE, each one atomic snapshot re-planned on conflict; copy-on-write, position deletes, deletion vectors and
  equality deletes.
- Reads: pruning by partition and column metrics, projection by field ID, streaming, time travel, metadata tables,
  change feed.
- Maintenance: snapshot expiry, orphan-file cleanup, compaction, manifest rewrite.
- `Iceberg.Net.Linq`: typed rows and a LINQ provider that pushes filters and projections into scans.
- Targets .NET 10; `Core` and `Avro` also target `netstandard2.0`.

### Security
- Expiry, purge and orphan cleanup delete only under the table's own directories, honour `gc.enabled=false`, and
  orphan cleanup needs files at least 24 hours old.
- Decoders bound every size and count a file declares (Avro blocks and records, deflate and zstd output, `fixed`,
  deletion-vector cardinality, Roaring containers).
- The REST client sends credentials only over https or to loopback, and does not send its own AWS signatures to a
  storage endpoint the server chose.
- Dependencies clear GHSA-2m69-gcr7-jv3q (SQLite) and GHSA-9cvc-h2w8-phrp (AWS SDK).
