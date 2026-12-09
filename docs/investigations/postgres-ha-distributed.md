# PostgreSQL parity, HA and distributed transcoding

Proposed work for the 1.6.0 line, from a contributor. This is a **specification
only**: no behaviour is claimed to exist yet, and none of it is an owner decision.
Work is on `spec/postgres-ha-distributed`, based on `release/v1.6.0` (`618251d1f`).

The goal is three changes in order:

1. PostgreSQL as an equal backend next to SQLite, with a proven
   `sqlite -> postgres -> sqlite` round trip that still leaves a file Jellyfin
   reads.
2. Durable runtime state in the database (PostgreSQL only), so several replicas
   can run and a Kubernetes rolling update does not cut playback.
3. Distributed transcoding across the replicas, still PostgreSQL-only and with
   the transcode cache on a `ReadWriteMany` PVC.

Prior art was read for ideas only, not code: [grpc-ffmpeg](https://github.com/CrystalNET-org/grpc-ffmpeg)
and its [Jellyfin plugin](https://github.com/CrystalNET-org/Jellyfin.Plugin.GrpcFfmpeg)
(GPL-3.0), [scaleplex](https://github.com/Varashi/scaleplex) (GPL-3.0) and
[Jellyfin-Distributed-HEVC-Transcoding-Plugin](https://github.com/harichselvamc/Jellyfin-Distributed-HEVC-Transcoding-Plugin)
(MIT).

## Finding

Ferrofin is single-writer by construction. The database handle wraps SQLite:
many reader connections, exactly one writer, WAL, a background checkpoint
(`crates/ferrofin-db/src/database.rs`). The Helm chart says it in one line:
"Ferrofin is single-writer (SQLite); leave at 1" (`charts/ferrofin/values.yaml`),
and its README forbids two nodes on one database file. Everything that would
need to be shared for a second replica, sessions, WebSocket sinks, SyncPlay
groups, transcode jobs, the scan queue, scheduled-task runs and Live TV capture,
lives in process memory today.

At the same time the 1.6.0 line already proves the Jellyfin round trip **on
SQLite**: `ferrofin-server export-jellyfin` copies a stopped data directory with
a database snapshot (`crates/ferrofin-db/src/export/`), and `gates/roundtrip/`
boots a real Jellyfin 12.4 on what Ferrofin leaves. What is missing is the
middle of the chain, PostgreSQL, and the multi-replica behaviour.

## Baseline evidence

Read at `release/v1.6.0` unless stated.

- **Backend.** The only enabled sqlx driver is `sqlite` (workspace
  `Cargo.toml`); `sqlx-postgres` is in `Cargo.lock` but nothing builds it
  (`docs/SUPPLY_CHAIN.md`). The server builds only `sqlite://` URLs
  (`apps/ferrofin-server/src/config.rs`).
- **Schema.** `crates/ferrofin-db/migrations/` runs from `0001` to `0055` at
  `release/v1.6.0`, and its Jellyfin tables are pinned to a real Jellyfin 12.2
  database by
  `crates/ferrofin-db/tests/schema_conformance.rs`. Adoption of an existing
  Jellyfin database is one-way and snapshots the original to
  `jellyfin.db.pre-ferrofin` (`crates/ferrofin-db/src/database.rs`,
  `gates/adoption/README.md`).
- **Existing branch.** `pr1/sqlite-backend-isolation` is one commit: a naming
  seam, `DatabaseBackend`/`DbDialect` with only the SQLite variant
  (`crates/ferrofin-db/src/backend.rs`). `pr2` and `pr3` do not exist on any
  remote.
- **HA.** One replica by default; one PVC at `/data`; a plain `ClusterIP`
  Service with no session affinity (`charts/ferrofin/`). Sessions, sinks, jobs,
  locks, groups and caches are `Arc<Mutex<...>>` fields in the process
  (`crates/ferrofin-core/src/session_manager.rs`, `session_bus.rs`,
  `sync_play_manager.rs`; `crates/ferrofin-mediaencoding/src/transcoding/manager.rs`;
  `crates/ferrofin-hls/src/hls_stream_manager.rs`).
- **Transcoding.** The output identity is already deterministic, a hash of the
  request (`apps/ferrofin-server/src/planner.rs`), and segments are written by
  ffmpeg into the transcode root. Job lookup is in memory by `PlaySessionId`.
- **SQLite-specific SQL**, counted across the workspace: `rowid` 80,
  `json_each` 76, `INSERT OR IGNORE` 35, `COLLATE NOCASE` 31, `ON CONFLICT` 44,
  `PRAGMA` 131, `INSERT OR REPLACE` 8, `WITHOUT ROWID` 2, plus `strftime`,
  `sqlite_master`, `VACUUM INTO` and the `ferrofin_random()` extension. The
  worst files are `database.rs`, `intro_skipper_repository.rs`,
  `people_repository.rs`, `adoption_repairs.rs` and `item_persistence_service.rs`.

## Required rule

Three words are used strictly:

- **Parity**: the same behaviour from either backend, proven by the same tests.
- **Conformance**: the SQLite artifact still matches the Jellyfin baseline,
  proven by the existing pins and the adoption gate. PostgreSQL has no Jellyfin
  baseline: Jellyfin never opens it. Conformance is a property of the SQLite file
  at the ends of the chain, never of the PostgreSQL database in the middle.
- **Proof**: an executable check. A requirement is met only when its proof runs
  and passes, and every requirement below names one.

The round trip is a chain of **copies**, never in-place conversion, so the
one-way adoption wording stays true:

```
jellyfin.db --adopt--> ferrofin sqlite A --copy--> postgres --copy--> ferrofin sqlite B --export--> jellyfin
```

`A` and `B` must be the same database, and Jellyfin must boot on the export of
`B`.

Every requirement has an id. A traceability gate expands each id to a nextest
filter and fails if the filter matches no test, so a requirement cannot be
declared met without an executable proof.

### Backend parity (PR2)

| ID | Requirement | Proof |
|---|---|---|
| PG-01 | Configuration accepts `sqlite://` and `postgres://`; the default stays SQLite; any other scheme is a typed error. | config unit tests + server boot test |
| PG-02 | Every workspace test that needs a database passes on both backends. | CI backend matrix (`FERROFIN_TEST_DATABASE_URL` sqlite and postgres) |
| PG-03 | The PostgreSQL schema is derived from the SQLite chain by a checked translator and pinned by a golden file; `pg_schema_conformance` compares tables, columns, nullability, keys, foreign keys, uniques and indexes. | `crates/ferrofin-db/tests/pg_schema_conformance.rs` |
| PG-04 | Every SQLite-only SQL construct is either rewritten portably or given a dialect variant with a test; the inventory gate fails on an unclassified occurrence. | `scripts/sql-dialect-inventory.py` + per-construct tests |
| PG-05 | PostgreSQL applies the migrations from empty, is a no-op on restart, and records them in `_sqlx_migrations`. | PG boot test |
| PG-06 | PostgreSQL integrity checks replace the SQLite ones (`foreign_key_check`, constraint validation) and run at boot. | PG boot test |
| PG-07 | Snapshot and backup work on PostgreSQL (logical dump + restore) and a restore is a valid Ferrofin database. | restore test |
| PG-08 | Concurrent writers on PostgreSQL lose no update and deadlock nowhere that SQLite serialised. | concurrency tests (N writers, item/user-data updates) |
| PG-09 | No query depends on `rowid` under PostgreSQL; insertion order is preserved by an explicit order column. | dialect tests + roundtrip order digests |
| PG-10 | `NOCASE` comparisons keep SQLite's ASCII-only semantics on PostgreSQL for every such query. | collation tests (ASCII, accents, case) |
| PG-11 | The PostgreSQL pool has no single-writer pool, the WAL checkpoint task is disabled there, and shutdown closes every pool. | PG boot/shutdown test |
| PG-12 | The SQLite path is unchanged: `schema_conformance` and `gates/adoption` still pass. | existing gates |
| PG-13 | PostgreSQL performance is within the budget the owner sets, measured, not assumed. | bench v3, PostgreSQL mode |

### Round trip (PR2)

| ID | Requirement | Proof |
|---|---|---|
| RT-01 | `sqlite -> postgres` copies every table; row counts and per-table content digests match the source. | copy test on adoption fixtures |
| RT-02 | `postgres -> sqlite` produces a file that passes `schema_conformance`. | copy test |
| RT-03 | The produced file passes `PRAGMA integrity_check` and `foreign_key_check`. | copy test |
| RT-04 | Jellyfin 12.4 boots on the final export. | `gates/roundtrip --via-postgres` |
| RT-05 | Every supported adoption generation (10.11.8 to 12.4.0) round trips. | roundtrip matrix |
| RT-06 | `sqlite_sequence`, GUID case, datetime text, blobs, `NULL` versus `''`, unicode and presentation keys are preserved byte for byte. | edge-value fixtures + property tests |
| RT-07 | The round trip is idempotent: repeating it gives the same digests. | property test |
| RT-08 | A crash during the copy leaves a resumable state, never a target that claims success while half written. | fault-injection test |
| RT-09 | The tool refuses a non-empty or incompatible target and verifies digests before reporting success. | negative tests |
| RT-10 | A corrupted source row makes the tool fail loudly. | negative test |
| RT-11 | The copy refuses to run while a server holds the source, and the docs say the server is stopped. | lock test |

### HA (PR3)

| ID | Requirement | Proof |
|---|---|---|
| HA-01 | Live sessions are rows in the database and survive a pod restart; a stale session expires by heartbeat. | restart test |
| HA-02 | WebSocket events fan out across pods. | two-process test |
| HA-03 | SyncPlay group state crosses pods. | two-process test |
| HA-04 | Quick Connect crosses pods. | two-process test |
| HA-05 | Scheduled tasks run once per cluster. | two-process test |
| HA-06 | The scan queue is in the database and a scan is claimed once. | two-process test |
| HA-07 | A Live TV recording has exactly one owner. | two-process test |
| HA-08 | Cache invalidation crosses pods: a password change or revocation is visible on every pod within its TTL. | two-process test |
| HA-09 | Configuration writes are serialised across pods. | concurrent-write test |
| HA-10 | Readiness reflects database reachability, applied migrations and role; liveness stays process-only. | health tests |
| HA-11 | `SIGTERM` drains: no new sessions, in-flight requests finish, transcode jobs are released. | shutdown test |
| HA-12 | A rolling update does not cut an active HLS playback: segments stay continuous and the playlist monotonic across the roll. | `gates/k8s-rolling-update` (kind/k3d) |
| HA-13 | Migrations are expand/contract: the N-1 and N binaries run together on the same database. | two-version test |
| HA-14 | `kill -9` of a pod loses no durable state; another pod resumes. | fault-injection test |
| HA-15 | Lease expiry uses the database clock, not the node clock. | clock-skew test |
| HA-16 | The chart allows `replicas > 1` only with PostgreSQL, and ships a PodDisruptionBudget, anti-affinity, `maxUnavailable`, and RWX data and transcode PVCs. | `helm template` golden files + chart tests |
| HA-17 | A replica count above one without PostgreSQL is refused, so two pods never open one SQLite file. | boot refusal test |

### Distributed transcoding (PR4)

| ID | Requirement | Proof |
|---|---|---|
| DT-01 | Transcode jobs are database rows with owner, lease, heartbeat and fencing token. | schema + unit tests |
| DT-02 | Exactly one ffmpeg writes a given output: two nodes racing start one. | two-process race test |
| DT-03 | A stale owner cannot write after its lease is taken. | fencing test |
| DT-04 | Placement is capacity-aware: load, codec support and per-node job limit. | scheduler unit tests |
| DT-05 | Any pod serves the playlist, init and segments from the RWX share. | three-process test |
| DT-06 | Owner death resumes the job from the last complete segment and the client keeps playing. | failover test |
| DT-07 | A command that has started is never retried elsewhere. | unit test |
| DT-08 | Orphan segments and expired jobs are cleaned up. | cleanup test |
| DT-09 | A second identical request attaches to the existing job through the deterministic output id. | two-process test |
| DT-10 | Boot-time capability detection (QSV, codecs) is recorded per node. | capability test |
| DT-11 | Per-node metrics (jobs, queued, rejected, GPU busy) exist with a dashboard. | metrics test + dashboard |
| DT-12 | First-frame latency stays inside its budget on the three-node cluster. | latency gate |
| DT-13 | Shutdown hands a job off or finishes it within `terminationGracePeriodSeconds`. | shutdown test |
| DT-14 | The RWX share sustains the segment write/read throughput and seek latency the budget sets. | `gates/rwx-perf` (fio + real HLS) |

### Quality, security, process

| ID | Requirement | Proof |
|---|---|---|
| Q-01 | `fmt`, `clippy -D warnings`, `deny`, `vet`, `machete`, `check-workspace-deps` pass. | CI |
| Q-02 | Line coverage stays at or above 80% for each touched crate. | coverage gate per crate |
| Q-03 | No new `unsafe`. | `grep` gate |
| Q-04 | No secret reaches configuration files, logs or spans. | review + grep gate |
| Q-05 | Shared-path access is confined; a traversal attempt is refused. | path tests |
| Q-06 | Every requirement id resolves to at least one existing nextest test. | `scripts/check-requirements.sh` |
| Q-07 | `CONFIG`, `UPGRADING`, `INSTALL`, the chart README, `FEATURES` and the parity rows are updated. | review |
| Q-08 | A final validation record with evidence is added under `docs/investigations/`. | review |

## Call-site inventory

### SQLite-only SQL, by construct

| Construct | Real SQL lines | Representative files |
|---|---:|---|
| `GLOB` | 116 | `0050_datetime_text_ef_form.sql`, `export_jellyfin.rs` |
| `json_each` | 69 | `intro_skipper_repository.rs`, `adoption_repairs.rs`, `item_count_service.rs` |
| `rowid` | 68 | `adoption_repairs.rs`, `item_persistence_service.rs`, `item_repository.rs` |
| `BEGIN IMMEDIATE` | 67 | `database.rs`, repositories |
| `sqlite_master` | 60 | `database.rs`, `export_jellyfin.rs` |
| `PRAGMA` | 50 | `database.rs`, `item_persistence_service.rs` |
| `ON CONFLICT` | 34 | `item_persistence_service.rs`, `ferrofin-livetv/src/manager.rs` |
| `INSERT OR IGNORE` | 31 | `item_persistence_service.rs`, `people_repository.rs` |
| `strftime(` | 23 | `0007_jellyfin_10118_parity.sql` |
| `COLLATE NOCASE` | 17 | `people_repository.rs`, `0022_peoples_nocase_cover.sql` |
| `json_extract` | 11 | `item_persistence_service.rs` |
| `RETURNING` | 10 | repositories |
| `INSERT OR REPLACE` | 7 | `item_persistence_service.rs` |
| `sqlite_stat1` / `sqlite_sequence` | 5 / 4 | `database.rs` |
| `WITHOUT ROWID` | 2 | `0049_plugin_offered_items.sql` |
| `ferrofin_random()` / `VACUUM INTO` | 2 / 1 | `sqlite_random.rs`, `database.rs` |

`docs/investigations/postgres-ha-sql-inventory.csv` holds the 572 real SQL sites
(577 construct occurrences) with their file, line, enclosing function, purpose
and port strategy (`dialect` 340, `pg-native` 150, `portable` 82); 145 are in the
migration SQL. `ATTACH`, `REGEXP`, SQL `datetime(` and `last_insert_rowid` have
no real SQL use.

### In-memory state that blocks a second replica

| State | Today | Where |
|---|---|---|
| Live sessions | memory | `session_manager.rs` |
| WebSocket sinks | memory | `session_bus.rs` |
| SyncPlay groups | memory | `sync_play_manager.rs` |
| Transcode jobs and locks | memory | `transcoding/manager.rs`, `hls_stream_manager.rs` |
| Segments, playlists, init | disk | transcode root |
| Scheduled-task runs | memory + JSON files | `scheduled_tasks.rs` |
| Scan queue and progress | memory | `library_manager.rs` |
| Live TV active recordings, tuners | memory | `ferrofin-livetv` |
| Quick Connect | memory | `quick_connect_manager.rs` |
| Auth, directory and row caches | memory | `auth_cache.rs`, `directory_cache.rs`, `database.rs` |

## Design decisions

These are proposals for the owner to accept or reject, not settled choices.

- **Backend as an enum, not `sqlx::Any`.** `DbPool { Sqlite(SqlitePool), Postgres(PgPool) }`
  keeps the types honest; `Any` loses type information. This extends `pr1`.
- **The PostgreSQL schema is derived, not hand-written.** A translator reads the
  final SQLite schema (after the chain) and emits PostgreSQL DDL; a golden test
  pins the output. One source of truth, so a new Jellyfin migration cannot
  silently drift. SQLite stays pinned to Jellyfin; PostgreSQL is pinned to the
  translation.
- **Types: native where lossless, text where the bytes matter.** Integers,
  reals and booleans are native. GUIDs and datetimes stay `TEXT`, because
  Jellyfin's file stores uppercase hyphenated GUIDs and a fixed datetime text
  format, and the round trip must reproduce them exactly (`NULL` versus `''`
  included). A future change to native types would need its own proof.
- **Collation.** `NOCASE` queries become `lower()` comparisons or a `citext`
  column with an expression index, and a test proves the ASCII-only behaviour.
- **Ordering.** Where `ORDER BY rowid` is used, PostgreSQL carries an explicit
  identity column and the export inserts in that order, so SQLite rebuilds the
  same implicit rowids.
- **Migrations.** The SQLite chain stays the source. PostgreSQL starts at the
  translated baseline and each future migration gets a translated delta. For
  rolling updates, migrations follow the repository's expand/contract rule.
- **Copy tool.** An offline `ferrofin-server db-migrate --from --to`, table by
  table, one transaction per table with a checkpoint, values through
  `store.rs`, and digests compared before success.
- **Storage.** The transcode cache is a `ReadWriteMany` PVC mounted at the same
  path on every replica, as requested. In HA mode `/data` is RWX too (config,
  metadata, cache); the database is an external PostgreSQL and never a file on
  that share. This is a measured trade-off: RWX is slower for small segment
  writes, hence `DT-14`.
- **Job ownership.** A lease row with a fencing token, heartbeats written to the
  database, and a rule that the owner is the only process allowed to run ffmpeg
  for an output. No retry after a command started (a lesson from grpc-ffmpeg).
- **Direct RWX writes, no relay.** The owner writes segments where every pod
  reads them (a lesson from scaleplex). The relay sidecar exists there only
  because Plex calls back on loopback; Ferrofin's coordination is in the
  database.
- **Leader election.** PostgreSQL advisory locks (or a lease table) for
  scheduled tasks, scans and Live TV, rather than a separate orchestrator
  service.
- **Time.** Leases compare against the database clock, never the node clock.

## Implementation order

Each phase ends with its requirements green. Rows name the ids closed.

### PR2, PostgreSQL parity and the round trip

1. Specification and owner agreement (this document and a feature request).
2. `pr1`'s seam plus a PostgreSQL pool, configuration, the test harness and the
   CI service container (`PG-01`, `PG-02`, `PG-11`).
3. Schema translation and the conformance pin (`PG-03`, `PG-05`).
4. SQL dialect inventory and ports, file by file, worst first: `database.rs`,
   `intro_skipper_repository.rs`, `people_repository.rs`, `adoption_repairs.rs`,
   `item_persistence_service.rs`, `item_repository.rs`
   (`PG-04`, `PG-08`, `PG-09`, `PG-10`).
5. Integrity checks, snapshots and backups (`PG-06`, `PG-07`).
6. The copy tool and its negative and crash tests (`RT-01` to `RT-03`, `RT-06` to
   `RT-11`).
7. The round trip through PostgreSQL and the adoption matrix (`RT-04`,
   `RT-05`).
8. Documentation and the parity rows (`Q-07`).

### PR3, HA in the database

1. Cross-process locks and invalidation (`HA-08`, `HA-09`).
2. Sessions, bus, SyncPlay, Quick Connect (`HA-01` to `HA-04`).
3. Leader election and the claim queue (`HA-05` to `HA-07`).
4. Draining, readiness and rolling updates (`HA-10` to `HA-15`).
5. The chart: replicas, PDB, anti-affinity, RWX PVCs, the PostgreSQL-only guard
   (`HA-16`, `HA-17`).

### PR4, distributed transcoding

1. Job, lease and fencing tables (`DT-01`, `DT-03`).
2. Placement and capability (`DT-04`, `DT-10`).
3. Serving from the RWX share (`DT-05`, `DT-09`).
4. Failover, cleanup and shutdown (`DT-02`, `DT-06` to `DT-08`, `DT-13`).
5. Metrics, latency and the RWX performance gate (`DT-11`, `DT-12`, `DT-14`).

## Validation

Existing gates that must stay green: `fmt`, `clippy`, `nextest`, `deny`,
`machete`, `check-workspace-deps`, `vet`, per-crate coverage, `contract_superset`,
`schema_conformance`, `gates/adoption`, `gates/roundtrip` and, before a release,
`gates/bench`.

New gates:

| Gate | What it proves | Where it runs |
|---|---|---|
| Backend matrix | the whole suite on SQLite and PostgreSQL | CI, PostgreSQL service |
| `pg_schema_conformance` | the PostgreSQL schema equals the pinned translation | CI |
| SQL dialect inventory | no unclassified SQLite-only construct | CI |
| Requirement traceability | every id resolves to an existing nextest test | CI |
| HA two-process suite | sessions, bus, groups, locks, leader election | CI, one PostgreSQL |
| Distributed transcode suite | fencing, placement, failover, cleanup | CI, three processes |
| Rolling update | playback survives a Deployment roll | CI, kind/k3d |
| Fault injection | crash, partition, clock skew, disk full | CI, bounded |
| Round trip through PostgreSQL | Jellyfin boots on the final export | manual or nightly |
| Soak | no file, fd, segment or lease leak over hours | manual |
| RWX performance | segment throughput and seek latency | manual |
| Bench v3 in PostgreSQL mode | parity of latency | release only |

An exit criterion for each PR: all its requirement ids green, no regression in
the existing gates, and a validation record committed under
`docs/investigations/`.

## Risks and open questions

- **Owner acceptance.** This changes the deployment model the chart documents.
  The owner is away until 2026-12-11 and has not seen this.
- **Schema derivation.** Pinning PostgreSQL to a translation of the Jellyfin
  schema is a new idea here; the owner may prefer a hand-written PostgreSQL
  schema.
- **Scope of "1:1".** This spec reads it as behavioural parity plus a proven
  round trip, not a byte-identical PostgreSQL schema.
- **RWX performance.** Small HLS segment writes on NFS/CephFS can be slow. The
  gate decides, not an assumption.
- **`rowid` and collation** are the deepest semantic gaps and may force
  PostgreSQL-specific columns.
- **Effort.** This is a large, multi-PR effort; it is staged, not deferred, and
  nothing here is marked out of scope.
