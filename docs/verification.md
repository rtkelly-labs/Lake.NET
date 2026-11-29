# Verification

The 13 paths that show the library is correct and stays correct: what each one checks, the defects they have
found, mutation scores, and what needs setting up outside this repository. [regression-suite.md](regression-suite.md)
says how to run them.

## Verification paths

Status: ✅ built and running in CI · 🟡 built, the rest needs something external · ⏳ not started.

| # | Path | Status | What is built | What is left | Needs from outside this repo |
|---|---|---|---|---|---|
| 1 | **Table invariant checker ("fsck")** | ✅ | `TableValidator` (`src/Iceberg.Net.Data/TableValidator.cs`): 40+ checks on metadata, manifests, files, DVs, row-ID ranges, summaries and bounds; deep mode re-reads data. Runs after every BDD scenario, every model-based case, every fault and soak run, on Spark/Trino-written tables, and inside the shadow tool | — | Running it read-only against **production** tables happens through #4 |
| 2 | **Model-based property testing** | ✅ | `ModelBasedTests` (FsCheck): random insert / upsert / group-replace / delete / drop / expire / stats / upgrade+convert sequences vs an in-memory model, with shrinking (`ICEBERG_PBT_RUNS`, `ICEBERG_PBT_SEED`); checks time travel, fsck and v3 row-lineage invariants after every step | Concurrent interleavings are covered by #6 rather than by the model | — |
| 3 | **Spark and Trino as oracles** | ✅ | **Spark 4.0.1 + Iceberg 1.12** (`interop/spark_oracle.py`, `SparkOracle`): committed Spark-written fixtures in L0 (rows, fsck, row lineage, our writes on top), and a live run that reads every table we write: rows, snapshots, delete-file kinds and lineage. **Trino 478** (`--trino`): reads our writes, we read its MoR DELETE/UPDATE/MERGE, mixed histories agree | Trino 478 cannot read deletion vectors (pinned as a characterization test that will flag the upgrade); Spark never writes equality deletes (Flink does), so equality-delete *reading* is cross-checked by Spark and Trino reading ours, not by a third-party writer | — |
| 4 | **AWS run + read-only shadowing** | 🟡 | `.github/workflows/aws.yml` (dispatched; dormant until configured); `tools/ShadowCompare`: reads a table with this library and with PyIceberg from the **same metadata file**, compares order-independent per-column and per-row fingerprints (`TableFingerprint`), and runs fsck. Proven locally against every type and delete mechanism, and against Spark tables | Athena as a second shadow reference (aggregates only), once a workgroup exists | **An AWS OIDC role and repository variables** (`ICEBERG_AWS_ROLE_ARN`, `ICEBERG_AWS_WAREHOUSE`, `ICEBERG_ATHENA_WORKGROUP`, optional `ICEBERG_SHADOW_TABLES`); an S3 lifecycle rule on the regression prefix. See [regression-suite.md](regression-suite.md#aws-mode) |
| 5 | **Crash and fault injection** | ✅ | `FaultInjectingFileIO` + `FaultInjectionTests`: every write fault before and after it lands, ambiguous catalog swaps, unknown commit outcomes (`CommitStateUnknownException.ServerResponded`): the table is always before-or-after and fsck-clean, and nothing that may have committed is deleted. `ThrottlingTests`: `503 SlowDown` injected under the AWS SDK against moto, cleanly and after the request was applied | — | — |
| 6 | **Concurrency soak** | ✅ | `SoakTests`: 4 writers × random modes against memory v2/v3, Glue, the Java REST fixture and Polaris; per-writer models plus hot keys contended by all writers; `ICEBERG_SOAK_SECONDS` for long runs. It found that the REST fixture's SQLite returned HTTP 500 under contention, and that unknown commit outcomes were never resolved; both are fixed | Hours-long runs on a schedule | AWS soak once #4 is configured |
| 7 | **Reference files from other writers** | ✅ | Committed fixtures from PyIceberg (`fixtures/pyiceberg`) and Spark (`fixtures/spark`: v2 position deletes, v3 DVs + row lineage, a format v1 table, and a table evolved through add/rename/widen/drop/re-add columns and partition evolution), read in the network-free L0 tier, with our writes on top | — | Athena-written fixtures (the L3 test that reads one exists; it needs AWS) |
| 8 | **Decoder fuzzing** | ✅ | `CorruptionTests`: bit flips, truncation, insertion and hostile length fields against metadata JSON, manifest lists, manifests, Puffin, DVs, Roaring and Theta, plus structural JSON damage and required-field removal (`ICEBERG_FUZZ_RUNS`, `ICEBERG_FUZZ_SEED`). Contract (`Corruption`): fail with a format error, never a crash or a silent wrong answer. Found and fixed: unchecked lengths sizing allocations (Avro, Roaring), DV length overflow, negative Theta counts accepted, unchecked Avro union branches and varints, v2/v3 metadata silently defaulting required fields | — (coverage-guided fuzzing added: `tools/fuzz.sh`, SharpFuzz + libFuzzer, 8 workflow targets, manually dispatched in CI; first sweep 2026-10-23, 2 minutes per target, 0.27–2.6M inputs each: no findings) | — |
| 9 | **Mutation testing** | ✅ | Stryker.NET 5 (`dotnet-tools.json`, `mutation/`); Puffin baseline 66.2%, raised by `PuffinEdgeTests` written from the survivors: see [Mutation testing](#mutation-testing) | Extend to the metadata state machine and delete applicability (transforms and expressions: `stryker-core.json`; manually dispatched) | — |
| 10 | **Spec traceability + drift** | ✅ | `[Spec("…")]` (C#, also an xunit trait: `--filter Spec=row-lineage`) and `@spec:` (Gherkin) tags; `tools/spec_trace.py` builds `docs/spec-traceability.md` (generated, published as a CI artifact) from sections pinned at apache-iceberg-1.12.0 (CI fails on links to unknown sections); the manually dispatched `drift` job diffs upstream `main` and fails on changes nobody has reviewed yet (`drift --acknowledge` records a review in `docs/spec/acknowledged-drift.json`; the v4 changes above are acknowledged as of 2026-10-23). Today 73/88 implementable table + Puffin sections and 32/32 implemented REST operations have linked tests | The ⬜ rows of the matrix: untagged tests, or real gaps such as default values and path relativization | — |
| 11 | **More REST servers** | ✅ | **Apache Polaris 1.8** (`--polaris`) and **Apache Gravitino 1.3's Iceberg REST service** (`--gravitino`, Docker Hub) run the full catalog conformance suite, views, the soak and the PyIceberg cross-engine tests. Polaris caught a test that registered two live tables at one location, which it rightly refuses. Gravitino is the first emulated server with **server-side scan planning**: it plans tables we write under every delete mechanism (`ServerScanPlanningLiveTests`), and exposed the upstream DV-reference bug below; it does not advertise multi-table transactions, which the client now checks. **Nessie 0.109** (`--nessie`, the Maven Central runner jar on a JDK image) runs the same suites: it rejected schema-ID reuse (the client now sends the next free ID, as Java does), serves only the current snapshot (history is in Nessie commits; history assertions are gated) and has no v3 (create silently returns v2). The **JDBC catalog** runs the same suites over SQLite, shared with PyIceberg's `SqlCatalog`  **Lakekeeper 0.14.1** (`--lakekeeper`), the one server not built on Iceberg Java (Rust, Postgres-backed), passes every suite unchanged, v3 included; CI pulls its quay.io image and `emulation/lakekeeper_image.sh` builds the same release from source where quay.io is blocked | — | — |
| 12 | **BDD across engines** | ✅ | `Then Spark reads the same rows` (rows, and row lineage on v3), `Then Trino reads the same rows` (after `Given the tables live in the shared REST catalog`) and the PyIceberg steps; `CrossEngine.feature` runs upsert + delete under every mechanism past Spark, and past Trino for the ones it reads (not v3 deletion vectors in Trino 478). Also asserted in xunit (`SparkCrossEngineTests`, `TrinoCrossEngineTests`, `ViewConformanceTests`) | — | Athena step needs #4 |
| 13 | **Emulator fidelity upkeep** | ✅ | `.github/workflows/upkeep.yml` (dispatched): the whole regression suite against `:latest` moto, REST fixture, Polaris and Trino, and the spec-drift check; image tags are pinned and overridable (`MOTO_TAG`, `REST_FIXTURE_TAG`, `POLARIS_TAG`, `TRINO_TAG`) | — | Fidelity tests against real AWS on the same schedule (#4) |

### Bugs these paths found

Each of these reproduced with the tests listed, and was fixed:

| Found by | Defect |
|---|---|
| Soak (#6) | Commits with an unknown outcome (HTTP 5xx after the server may have applied them) always failed the mutation; now resolved by reloading the table when the server answered |
| Soak (#6) | The Java REST fixture's default in-memory SQLite fails concurrent commits (`SQLITE_BUSY` → 500); now file SQLite with WAL |
| Spark (#3, #7) | Copy-on-write rewrites gave surviving rows new `_row_id`s; Java and Spark preserve them |
| Shadow tool smoke test (#4) | `LocalFileIO` rejected Hadoop-style `file:/path` locations, which Java writes into manifests |
| Fuzzing (#8) | The nine decoder defects listed in row 8 |
| Polaris (#11) | A conformance test relied on registering a second live table over an existing table's location |
| Throttling tests (#5) | The AWS SDK's client-wide retry quota drains under sustained throttling and then fails requests mid-commit without retrying; now off by default (retries are still capped per request) |
| Throttling tests (#5) | A conditional `PUT` whose first attempt landed but whose response was lost fails its own retry with `412`, failing a commit that had written its file; now recognised as ours by comparing bytes |
| Pruning property test (#2) | (planted) an unsound temporal projection for `>` is caught within one run, with a replay seed |
| Mutation testing (#9) | Theta merge semantics (`min` vs `max` theta, trimming to k), estimation-mode filtering and Puffin error types were untested |
| Spark evolved fixture (#7) | Equality deletes refused tables with more than one partition spec; they are now written per (spec, partition) |
| Arrow cross-check | UUID columns needed Arrow's `arrow.uuid` extension type to match PyIceberg's output |
| Nested-field filter tests | String bounds were chosen by UTF-16 order, not Iceberg's code-point order, so files mixing U+E000–U+FFFF with supplementary characters could be pruned wrongly |
| PyIceberg fingerprints (nested types) | PyIceberg 0.12 reads a null `list<struct>` as empty (upstream; [drafted](upstream/pyiceberg-null-list-of-struct.md)) |
| Java scan-planning oracle | Iceberg Java 1.10's `PlanTableScanResponse` serializer resolves delete-file references by path, so deletion vectors sharing one Puffin file are attributed to the wrong data files (and to files with none). Fixed upstream by 1.12, whose builder derives delete files from the tasks; our client reads both forms, and the fixtures come from 1.12 |
| Mutation testing, metadata (#9) | Setting a ref to the value it already had was recorded as a change (bumping `last-updated-ms`, sending a redundant update); and with no partition-evolution API, a spec built with `PartitionSpec.BuilderFor` reused field IDs of different fields from earlier specs — now `PartitionSpecUpdate` |
| Gravitino (#11) | Its scan-planning responses (Iceberg 1.11 underneath) attribute deletion vectors that share a Puffin file to the wrong data files, so deleted rows reappear; the client now matches DVs to tasks by `referenced_data_file`, which every DV carries (`JavaMisreferencedDvTests`) |
| Gravitino (#11) | PyIceberg 0.12 sends `Authorization: Bearer None` without a token, which Gravitino rejects; the oracle uses PyIceberg's noop auth manager |
| netstandard2.0 tests | A `DateOnly` literal passed to the netstandard2.0 build (from a .NET 6+ app) was rejected; now recognised by type name |
| Glue job runs against moto | `GlueSqlJobRunner.EnsureJobAsync` repointed an existing job with an `UpdateJob` carrying six fields; `UpdateJob` overwrites the whole definition, so the job's timeout, retries, connections, security configuration, execution class and other settings were reset. It now carries every setting over (no `MaxCapacity` next to a worker type, which Glue refuses) and also updates a job whose runner arguments changed |
| Athena runner against moto | The header row was dropped from any result whose first row equalled the column names, including DDL/UTILITY results that have no header (`SHOW TABLES` listing a table named `tab_name`); now only for query results |

## Mutation testing

`cd mutation && dotnet stryker --config-file stryker-puffin.json` (about half an hour; nothing else may build the
solution while it runs, because Stryker swaps the mutated assembly into the test output). The score is the share of
injected bugs (flipped conditions, changed arithmetic and constants, removed statements) that at least one L0 test
catches.

| Project | Mutants | Killed | Survived | No coverage | Score | Date |
|---|---|---|---|---|---|---|
| Iceberg.Net.Puffin | 526 | 346 + 2 timeouts | 128 | 50 | 66.2% | 2026-10-23 (baseline) |
| Iceberg.Net.Puffin | 526 | 375 + 10 timeouts | 97 | 44 | 73.2% | 2026-10-23, after `PuffinEdgeTests` |
| Iceberg.Net.Core (transforms, expressions) | 414 | 286 + 1 timeout | 58 | 69 | 69.3% | 2026-10-23 (baseline; most survivors and uncovered mutants in `Expression.cs` and `Evaluators.cs`) |
| Iceberg.Net.Core (metadata state machine) | 246 | 130 + 3 timeouts | 54 | 59 | 54.1% | 2026-10-23 (baseline; `MetadataBuilderTests` written from its survivors since) |
| Iceberg.Net.Core (metadata state machine) | 247 | 186 | 42 | 19 | 75.3% | 2026-10-23, after `MetadataBuilderTests` (most survivors left are error-message text) |
| Iceberg.Net.Data (delete applicability, `DeleteFiles.cs`) | 97 | 67 + 16 timeouts | 3 | 11 | 85.6% | 2026-10-23 |

Runs when dispatched in `.github/workflows/mutation.yml` (Puffin, and Core's transforms and expressions via
`stryker-core.json`), uploading the reports.

## Needs action outside this repository

1. **AWS sandbox for CI** (#4, #6, #7, #13): an OIDC role trusted by this repository, with S3 on the regression
   prefix, Glue on `regr_*` databases and Athena on one workgroup; set the repository variables listed in row 4.
   Dispatch the AWS workflow after configuring it; no nightly schedule is configured.
2. **S3 lifecycle rule** on the regression prefix (expire after 3 days) as a backstop for runs that die before their
   cleanup (`DropTable(purge)` deletes every reachable file).
3. **Shadow tables**: choose the production tables to shadow-read nightly (`ICEBERG_SHADOW_TABLES`). The tool only
   reads.
4. **Upstream issues** (proposed tickets, none filed: [upstream/README.md](upstream/README.md)): Parquet.Net group field IDs ([drafted](upstream/parquet-net-group-field-ids.md), patch
   verified), PyIceberg reading a null `list<struct>` as empty ([drafted](upstream/pyiceberg-null-list-of-struct.md)), Gravitino
   misattributing deletion vectors in scan plans ([drafted](upstream/gravitino-dv-references.md))
   (the Parquet.SourceGenerator Iceberg columns, field IDs, local timestamps and INT32 dates, were merged as
   [#712](https://github.com/rtkelly-labs/Parquet.SourceGenerator/pull/712); bump the test pin from 0.0.3 once a
   release carries them; [gaps](parquet-sourcegenerator.md)).

