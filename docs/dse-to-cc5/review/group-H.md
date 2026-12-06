<!--
Copyright IBM Corp.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Group H — preflight tool (DSE 6)

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

The four patches build one offline command line tool, `tools/bin/dsepreflight`
(`org.apache.cassandra.tools.dsepreflight.DsePreflight`), with three modes: node inspection (default), cluster aggregate
(`--aggregate <directory>`) and Paxos rollback (`--paxos-rollback`). It is built outside the server tree, like
`fqltool`: sources in `tools/dsepreflight/src`, its own jar `build/tools/lib/dsepreflight.jar`, no tool class in the
server jar; the tests stay in `test/unit/org/apache/cassandra/tools/dsepreflight`. It starts with
`DatabaseDescriptor.clientInitialization(false)` (no schema, keyspace, commit log or server loaded, which
`DsePreflightToolTest` asserts), and no server code calls it. The only files it writes are those named with `--json`
and, in the rollback mode, `--cql` (and its `<name>-local-serial.cql` sibling), through `DsePreflight.writeAtomically`
(temporary file next to the target, then an atomic rename). Findings are a code, a severity and one line with the
values found; the remedy of every code is in `PREFLIGHT.md`, not in the tool. The tests check that the node's files are
unchanged with `DseNodeFixture.fingerprint()` (size, mtime and CRC32 of every file, before and after a run).

## P22 — preflight tool, node inspection (#2759)

**Tier:** 2 — a new, explicitly invoked, read-only offline tool; outside it, one server class made public and the
build. **Without DSE:** no — `CC4NodesFileReader` becomes public with no behaviour change; `ant jar` and `build-test`
also build the tool.
**Size:** production +2284 / −3 lines (`src/java`, `tools/dsepreflight/src`), tests +2097 / −0; 22 files.
**Base:** preview branch.

**What it does**
* `DsePreflight` (options, output, exit 0 ready, 1 blocking, 2 usage or error), `NodeLayout`, `NodeInspector`,
  `NodeReport` (JSON, format 2), `Finding`, `NodesEntry`, `DseTableReader` (directory names and headers only here).
* Reads DSE's configuration files, `ds_version.txt`, `nodes/local` and `nodes/peers`, sstable names and transaction
  logs, hints file headers, the commit log and metadata directories. No sstable is opened in this patch.
* Checks releases, workloads, security classes, snitch, internode TLS and its ports, partitioner, encryption,
  DSE-only features, sstable formats (`SSTABLE_WITHOUT_TOC` blocks), hints, foreign commit log segments, the markers.
* Prints the `storage_compatibility_mode` to set (`DSE_6_8` or `DSE_6_9`). Build: `dsepreflight-build`,
  `dsepreflight-jar`, checkstyle, sonar, IDE files; the launcher passes `DSE_HOME` as `--dse-home` (explicit one wins).

**Look at first**
* `NodeInspector.inspectTableDirectory`, `sstableProblem` — `LifecycleTransaction.getFiles(..., OnTxnErr.IGNORE)` on
  directories a running DSE writes, falling back to every `Data.db`: is `getFiles` free of any write?
* `NodeInspector.guarded` — every part fails closed into a blocking `INSPECTION_ERROR`; confirm none returns early.
* `NodeInspector.dse6StorageMode` — the tool's own mapping of the DSE release to the mode; nothing on the server maps
  it, and the mode chooses the SAI version P09's selector writes.
* `NodeInspector.hintsFileParameters` — the `HintsDescriptor` header parsed by hand (its reader is not public).
* `NodesEntry.read` — reuses `CC4NodesFileReader.createCC4ObjectMapper` and `holdsNoPeer`, now public.

**Removed in the simplification**
* The live state (`--nodetool*`, `LIVE_*`, `INCOMPLETE`, exit code 3) — `RUNBOOK.md section 3a`, checks P1, P2, P4
  and P6.
* The copy of the loader's `server_encryption_options` checks and the "Upgrade path" block (settings, steps) —
  `RUNBOOK.md section 3b` step 3; HCD 2.0's loader refuses unknown keys at its first start.
* Remedies (`remedy`, "What to do:") and message tails — `PREFLIGHT.md section 3`.
* `CassandraRelevantEnv.DSE_HOME`, the server's `DseNodesFiles`/`DseNodeRecord` — the launcher; the tool's
  `NodesEntry`.
* The batchlog ERROR suffix, the `DseTlsPorts` javadoc, the `DsePaxosStateTest` repair asserts — gone (the fix
  `BatchlogManager: keep a batch that cannot be decoded and replay the others` on main; the asserts tested P15).

**Tests**
* `DsePreflightTest` (66) on `DseNodeFixture`: real DSE 6.8.65 captures (configuration, `system_schema` and
  `system_auth` sstables, nodes files) edited per test; a flush in progress is a `bb` sstable written by this software;
  hints headers are hand-built bytes. `NodesEntryTest` reads real 6.8.65 and 6.9.26 nodes files;
  `DsePreflightToolTest` runs `main` in a fresh JVM. No existing test changed.
* Not covered: the launcher's `DSE_HOME` in node mode; commit log headers (the version comes from the file name).

**Questions**
* Rule R5 (arguable): `NodeInspector.checkAuthentication` lowers schemes with a default-locale `toLowerCase()`
  against `UNSUPPORTED_SCHEMES` (no `i` there, so it matches today). `Locale.ROOT`, as in `NodeLayout`?
* `DsePreflightTest.aDse6926NodePinsSaiVersionCa` asserts `DSE_6_9`, not an SAI version: a stale name.

## P23 — preflight tool, schema inspection (#2760)

**Tier:** 2 — schema and access-control checks inside the offline tool; the one server change is a visibility
widening. **Without DSE:** no — `SchemaKeyspace.createTableParamsFromRow` becomes `public`, no behaviour change.
**Size:** production +1439 / −30 lines (`src/java`, `tools/dsepreflight/src`), tests +1177 / −39; 8 files.
**Base:** P22.

**What it does**
* `SchemaInspector` (new) reads `system_schema` and `system_auth.role_permissions` offline and builds the metadata
  with the schema load's parsers (`createTableParamsFromRow`, `CQLTypeParser`, `CompressionParams`, `CompactionParams`).
* Blocks on non-core DSE keyspaces, Search indexes, Graph, tiered storage, encrypted tables, VECTOR columns and
  materialized views (not supported, the preflight blocks), on what HCD 2.0 cannot load (keyspaces, types, tables,
  dropped columns, index classes, COMPACT STORAGE, legacy auth tables, non-Java functions), on `RESTRICT`, row-level
  access control, and a `system_auth` replication some data center cannot serve at `LOCAL_QUORUM`.
* Warns on triggers, proxy grants, delegations, lone `UPDATE`/`TRUNCATE`, DSE-only permissions and resources.
* `DseTableReader.read` opens trie sstables of committed transactions offline, unvalidated, components given, and
  merges them as a node does; a big sstable is refused before it is opened. Access controls are a separate part.

**Look at first**
* `DseTableReader.rows` — `SSTableReader.open(null, descriptor, components, forOfflineTools(...), false, true)`, then
  `selfRef().release()`: can the open or the release of a BTI reader write anything (a filter, a `TOC.txt`)?
* `DseTableReader.metadataFromHeaders` — union of the headers, first type met per column: can two DSE sstables of one
  system table disagree?
* `SchemaInspector.indexClassProblem` — the tool's own copy of `SecondaryIndexManager.createInstance`'s rules; a class
  not found is listed even where `cassandra.index.unknown_custom_class.ignore` would give the node a `NoopIndex`.
* `SchemaInspector.checkTableParams`, `build`, `column` — does `READY` imply that the DSE 6 mode loads every table?
* `SchemaInspector.replicationProblems` — the `LOCAL_QUORUM` count runs only when every node's data center is known.

**Removed in the simplification**
* `KEYSPACE_REPLICATION` and the replication warnings — `RUNBOOK.md section 1` item 7.
* The before/after look at `nodes/peers` (`peers.old`, `peers.txn`) — gone: one read, `NO_PEERS_FILE` when missing.
* Upgrade steps, remedies, the JSON key `access_controls` — `PREFLIGHT.md section 3`; the key went with P24's warning.
* Server hunks (`nonCoreKeyspaceFeature`, public `indexClassLoad`, `CassandraAuthorizer` javadoc) — private helpers
  of `SchemaInspector`. The tenant column of `ROW_LEVEL_ACCESS` — gone.

**Tests**
* `DsePreflightTest` (111): real DSE 6.8.65 `system_schema` and `system_auth` sstables plus rows written per test by
  this software, so only the base fixture is DSE-written; no DSE 6.9 schema. P22's assertions tightened
  (`TIERED_STORAGE`, encrypted tables); `wrongUsageExitsWithTwo` deleted, so `unexpected arguments` is tested nowhere.
* `DsePreflightToolTest.OPTIONAL_THREADS` grows from one to twelve patterns: a looser leftover-thread check.

**Questions**
* Rule R5 (against the rule): `SchemaInspector.column` upper-cases `kind` and `clustering_order` in the default locale
  before `valueOf` (a Turkish locale throws); `SchemaKeyspace` does the same. `Locale.ROOT` in the tool?
* Do the twelve optional threads hide one a client-mode tool should not start (`ScheduledTasks`)?

## P24 — preflight tool, cluster aggregate (#2761)

**Tier:** 3 — reads JSON reports from a directory and writes at most the `--json` file; no server class touched.
**Without DSE:** no — no server change.
**Size:** production +458 / −10 lines (`src/java`, `tools/dsepreflight/src`), tests +784 / −3; 7 files.
**Base:** P23.

**What it does**
* `--aggregate <directory> [--json <file>]` reads the `*.json` node reports leniently (a missing field not compared)
  and checks cross-node facts: every report `READY`, a report for every DSE peer listed, no node twice, one release,
  schema version, cluster name and `storage_port`; differing TLS settings warn. Exit 0, 1, 2.

**Look at first**
* `ClusterAggregate.aggregate` (a report without `schema_version` escapes `SCHEMA_DISAGREEMENT`), `checkPeers` (host
  id, else address), and the launcher's skip of `--dse-home` with `--aggregate`.

**Removed in the simplification**
* `STALE_REPORT`, `MIXED_TOOL_BUILDS` — `PREFLIGHT.md section 4`, "Collecting the reports of a large cluster".
* Six other codes, exit code 3, the strict JSON validation, `data_centers`, the refusal of `--json` to replace a
  foreign file — gone.

**Tests**
* `ClusterAggregateTest` (19): reports of real tool runs on fixtures and hand-built JSON, the launcher with `DSE_HOME`.

**Questions**
* An aggregate `--json` left in the reports directory blocks the next run (`UNREADABLE_REPORT`): intended?

## P25 — preflight tool, Paxos rollback (#2762)

**Tier:** 2 — never writes to the node, but its output protects open Paxos rounds at a rollback; a missing read lets
an old proposal replay over newer data, so review the planning methods at Tier 1 depth. **Without DSE:** no — no
server change.
**Size:** production +1703 / −27 lines (`src/java`, `tools/dsepreflight/src`), tests +1718 / −3; 7 files.
**Base:** P24.

**What it does**
* `--paxos-rollback`, on the node to roll back, after the drain of HCD 2.0 and before the restore of `system`, DSE
  not started: lists the partitions with an open Paxos round in `system.paxos` of the data directories and of the
  `pre-hcd-<timestamp>` snapshot (`--snapshot <tag>`), each sstable read on its own.
* Open: proposal ballot live and later than the commit, or the commit expires first within 24 hours.
* One serial read per partition: `SERIAL` when every replica is in this node's data center, else
  `--serial-consistency <keyspace>=<level>`; replication factor 2 needs no read, 1 cannot be protected.
* Refuses a run after a complete restore. Writes `--cql <file>` and `<file>-local-serial.cql`, and `--json`.

**Look at first**
* `PaxosRollback.openRow` — against Paxos v1 at DSE's start (`Commit.isAfter`); non-time-UUID ballots and missing
  proposals are listed; a version `DseCompat.storedDecodingVersion` refuses only leaves the empty flag unknown.
* `PaxosRollback.read`, `replication` — RF 1 `CANNOT_PROTECT`, RF 2 `SKIPPED`, unknown `READ`; SimpleStrategy is local
  only with one data center in the nodes files, its factor not capped by the node count.
* `PaxosRollback.plan`, `where`, `literal` — `CHOOSE` and `MANUAL`; keys as CQL literals (composite, UDT, reversed).
* `PaxosRollback.checkNotRestored` — refuses when every `system` `Data.db` is in the snapshot; a partial restore is
  not seen.
* `DsePreflight.paxosRollback` — `Files.deleteIfExists` on the `--cql` path and its sibling, whatever they are.

**Removed in the simplification**
* `--paxos-dir`, `--not-restored`, the restore-state guessing, the `CHECK` action and its JSON keys and cqlsh lines —
  `RUNBOOK.md section 4` step 5: one order, before the restore, with the guard.
* The aggregate's skip of rollback reports — gone (`UNREADABLE_REPORT`). Remedies — `PREFLIGHT.md section 5`.
* The server's "unknown DSE version" check — `DseCompat.storedDecodingVersion`'s `IllegalArgumentException`.

**Tests**
* `PaxosRollbackTest` (24) on a `DseNodeFixture` node, fingerprint unchanged: most `system.paxos` sstables are written
  by this software in `bb` from captured rows and a rollback dump; one real DSE 6.9.26 sstable is read as DSE wrote
  it. RF 1/2/3, DC-local, LocalStrategy and EverywhereStrategy as plan output; the restore guard.
* `DsePreflightTest`: option checks, the `--cql` help, no text of the tool citing a project document.
* Not covered: running the generated CQL on a cluster and DSE then not replaying the rounds; RF 2 end to end; a partial
  restore.

**Questions**
* Is the RF 2 `SKIPPED` rule sound for Paxos v1 on DSE 6 once the node comes back with its snapshot state?
* `openRow` uses the run's clock, not DSE's start: is the 24-hour margin the only guard?
* Should `--cql` refuse to delete a file that is not an earlier output of the tool?

## Group notes
* Strict order P22 → P23 → P24 → P25; each extends `DsePreflight`, `NodeInspector` and `DsePreflightTest`; review
  the head state of `DsePreflightTest` rather than each step.
* The read-only guarantee rests on two shared pieces: `DseTableReader` (P22, opening sstables from P23, the snapshot
  and single-sstable reads from P25, trie format only) and `DsePreflight.writeAtomically`. Every mode goes through them.
* `SchemaInspector.replicationProblems` (P23) and `PaxosRollback.replication` (P25) each derive replication from schema
  rows and the nodes files, with their own strategy handling: duplicated logic that can drift.
* The tool calls server code where it is static (`DseCompat`, `DseNonCoreTraces`, `DseAccessControlCheck`,
  `CassandraAuthorizer`, `DseUpgradeMarker`, `Dse6UpgradeNodesPersistence.IMPORT_MARKER_NAME`); the index-class test
  and the release-to-mode mapping are its own copies.
* `SSTABLE_WITHOUT_TOC` blocks until the fix `partial zero-copy sstables: rebuild the bloom filter and compact from the
  slice` is in; `RUNBOOK.md section 1` item 0 has such sstables rewritten on DSE.
* Read with `PREFLIGHT.md`: it now holds every remedy the tool no longer prints (sections 3 to 5).
