# iceberg-dotnet — agent notes

Self-contained C# port of Apache Iceberg. Keep it that way: no references to code outside this folder.

| Task | Start here |
|---|---|
| Building, testing, landing, releasing, gotchas | [docs/development.md](docs/development.md) |
| Dependency updates (Renovate config, what merges itself) | [docs/dependencies.md](docs/dependencies.md) |
| What the spec requires and what we cover | [docs/spec-coverage.md](docs/spec-coverage.md); test ↔ section links in the generated `docs/spec-traceability.md` (CI publishes it as the `spec-traceability` artifact) |
| How correctness is verified | [docs/verification.md](docs/verification.md) (the 13 verification paths, defects found, mutation scores) |
| How commits, retries and metadata state work | [docs/state-management.md](docs/state-management.md), [docs/architecture.md](docs/architecture.md) |
| Adding or changing a catalog | [docs/catalogs.md](docs/catalogs.md) — every catalog must pass `CatalogConformanceTests` |
| Running or changing the REST catalog server | [docs/rest-server.md](docs/rest-server.md) — tests in `tests/Iceberg.Net.RestServer.Tests` |
| Running tests (spec / emulation / AWS) | [docs/regression-suite.md](docs/regression-suite.md) |
| Emulator gaps and shims | [docs/emulation.md](docs/emulation.md) |
| Insert / upsert / group replacement / delete strategies | [docs/write-modes.md](docs/write-modes.md) — behaviour changes start as a scenario in `tests/Iceberg.Net.Behaviour.Tests/Features` |
| UPDATE / MERGE | [docs/update-merge.md](docs/update-merge.md) |
| Scans, pruning, projection, time travel | [docs/read-path.md](docs/read-path.md) — `ScanRequest` / `TableScan.ReadRowsAsync` is the one read entry point |
| Branches, tags, rollback, expiry retention, metadata tables, change feed | [docs/snapshot-management.md](docs/snapshot-management.md) |
| Typed queries / LINQ / model mapping | [docs/linq.md](docs/linq.md) — translation changes need a case in `QueryTranslationTests`' predicate matrix |
| EF Core provider (`DbContext`, `SaveChanges`, concurrency) | [docs/efcore.md](docs/efcore.md) |
| Traces and metrics (OpenTelemetry) | [docs/telemetry.md](docs/telemetry.md) — instrumentation goes through `IcebergTelemetry` |
| Spark procedures, EMR Serverless / Glue jobs, Athena SQL, DuckDB oracle | [docs/spark-and-athena.md](docs/spark-and-athena.md) |
| Following Iceberg v4 | [docs/iceberg-v4.md](docs/iceberg-v4.md) |
| Deletes, deletion vectors, Puffin, statistics | [docs/puffin.md](docs/puffin.md) |
| Adopting files from other Parquet writers (Parquet.SourceGenerator) | [docs/parquet-sourcegenerator.md](docs/parquet-sourcegenerator.md) |

## Commands

| What | Command |
|---|---|
| Build | `dotnet build` (solution: `Iceberg.Net.slnx`) |
| Everything | `./run-tests.sh emulation` |
| One CI suite (`unit`, `cross-engine`, `regression`), or list its projects | `tools/test-projects.sh test <suite>` / `tools/test-projects.sh list [suite]` |
| Add a test project | `dotnet sln Iceberg.Net.slnx add <csproj>` and set `<CiSuite>` in the csproj; a test project without a suite fails CI |
| L0 spec, LINQ or EF Core tests | `dotnet test tests/Iceberg.Net.<Spec\|Linq\|EntityFrameworkCore>.Tests` |
| Ecosystem (telemetry, Spark and DuckDB oracles) | `ICEBERG_DUCKDB_PYTHON=<python with the interop duckdb group> dotnet test tests/Iceberg.Net.Ecosystem.Tests` |
| BDD specification (Reqnroll) | `ICEBERG_PYTHON=<python with interop deps> dotnet test tests/Iceberg.Net.Behaviour.Tests` |
| REST protocol (`ICEBERG_TEST_TARGET=emulation` for the cross-server contract) | `dotnet test tests/Iceberg.Net.RestProtocol.Tests` |
| REST catalog behaviour (Reqnroll; no Docker or Python) | `dotnet test tests/Iceberg.Net.RestCatalogBehaviour.Tests` |
| Start emulators | `./emulation/up.sh` (moto + REST fixture); add `--spark --trino --polaris` for more engines |
| Regression (emulation) | `ICEBERG_PYTHON=<python with interop deps> dotnet test tests/Iceberg.Net.Regression.Tests` |
| Regenerate PyIceberg, Puffin or Spark fixtures | [docs/regression-suite.md](docs/regression-suite.md#regenerating-fixtures) |
| Spec traceability matrix / upstream drift | `python3 tools/spec_trace.py matrix` / `... drift` |
| Refresh the reference REST OpenAPI (after moving the pinned ref) | [docs/rest-server.md](docs/rest-server.md) |
| Shadow-compare a table with PyIceberg | `dotnet run --project tools/ShadowCompare -- --metadata <metadata.json>` |
| Mutation tests | [docs/verification.md](docs/verification.md#mutation-testing) |
| Python lint/format | from the repo root: `uv run ruff check iceberg-dotnet && uv run ruff format iceberg-dotnet` |

## Rules

- **The spec wins.** Tag tests with the section they verify (`[Spec("Row Lineage")]`, `@spec:row-lineage`);
  CI fails on a link to a section that does not exist. Prefer the spec's
  own test vectors.
- **Resolve by field ID, never by name or position**, when reading manifests or data files.
- **Metadata files are never overwritten** (`IFileIO.WriteAsync(overwrite: false)`), and after a
  `CommitStateUnknownException` nothing written for that commit may be deleted.
- New behaviour that other engines can observe needs a cross-engine test (PyIceberg oracle, REST fixture).
- If an emulator lacks an AWS guarantee, add a shim in `emulation/moto_server.py` **and** an
  `EmulatorFidelityTests` case that runs in both modes. Never weaken a test to suit the emulator.
- **Decoders of untrusted bytes** (metadata, manifests, Puffin) follow the `Corruption` contract: bounds-check every
  length before it sizes an allocation, wrap the public entry point in `Corruption.Guard`, and add a sample to
  `CorruptionTests`.
- Never hand-edit `tests/**/fixtures/`: [regenerate them](docs/regression-suite.md#regenerating-fixtures).
- Warnings are errors (`Directory.Build.props`).


## 🛑 Repository Conventions & Workflow Policy

1. **Squash Merge Only**: All pull requests must be merged into `main` using **Squash and Merge** exclusively.
2. **Delete Branch on Merge**: Feature branches must be automatically deleted immediately upon merge into `main`.
3. **Linear History**: Maintain a strictly linear history. Rebase feature branches onto `main` before merging.
4. **Direct Push Protection**: Direct pushes to `main` are blocked; PR mechanism required (force push allowed).
5. **Local Temp & Worktree Directory**: All temporary files, databases, and worktrees go in `/temp/` (gitignored).
6. **Gitignored Local TODO File**: A root `TODO.md` file MUST exist for local task tracking and be gitignored.
7. **Auto-Merge Enabled**: PRs may enable auto-merge (squash) so they merge automatically once required checks pass.
8. **Pinned Action SHAs**: All GitHub Actions workflows MUST use 40-character commit SHAs instead of mutable tags.
9. **Script Language Policy**: Automation scripts in `scripts/` MUST use the repository's approved language stack (C# `.cs` for .NET, with Python `.py` or shell `.sh` confined to legacy emulation, interop or tools harnesses). Alien scripting runtimes (`.ps1`) are strictly prohibited and gated by CI (via `ls-lint` in staged warning mode during transition).
