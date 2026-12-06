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

# Group J — preflight tool (DSE 5.1)

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

All three patches extend the offline `dsepreflight` tool (P22–P25) under `tools/dsepreflight/src`. None writes to a
node's files in any mode. The tool's own writes are the `--json` and `--cql` files the operator names, and the scratch
directories of `DseTableReader` (created with `Files.createTempDirectory` in the JVM temporary directory, holding copies
of the small components of a big sstable and symbolic links to its `Data.db` and `Index.db`, removed by
`deleteScratch`, which deletes the links without following them). The only server line of the group is in P37.

## P35 — preflight tool, node inspection (#2789)

**Tier:** 2 — offline, read-only inspection of a DSE 5.1.51 node, run only when invoked. **Without DSE:** no — tool
code only.
**Size:** production +587 / −124 lines (`src/java`, `tools/dsepreflight/src`), tests +981 / −3; 13 files.
**Base:** P34.

**What it does**
* `DsePreflight.isDse51Node` chooses the inspection: a `nodes/local` (or `local.old`) in the metadata directory means
  DSE 6; else a `ds_version.txt` naming a release before 6, or without one a `system.local` in big `m*` sstables and in
  no trie one, means DSE 5.1. The report says which ran (`source`: `DSE 6` or `DSE 5.1`).
* `NodeInspector` takes a `dse51` profile: identity, release and peers from `system.local` and `system.peers`
  (`NodesEntry.readSystemTable`); the other checks are shared with DSE 6.
* Big sstables are read from scratch copies (`DseTableReader.readBig`, `scratchCopy`, `deleteScratch`): opening one in
  place can delete its `Summary.db` or write its `TOC.txt`, even offline. DSE 6 nodes still refuse big sstables.
* DSE 5.1 checks: release 5.1.51 only (`isDse51551`: `3.11.3.5151` and `5.1.51`); every sstable big `me` with a numeric
  generation (`sstableProblem`, names before Cassandra 2.2 included); `THRIFT` from `start_rpc` or `jvm.options`;
  `JVM_OPTIONS` (new option `--jvm-options`, DSE 5.1 nodes only); `NATIVE_PORTS`; hints not written by DSE 5.1 and
  commit log segments other than version 6 block.
* DSE 6 output changes: the aggregate header no longer says "DSE 6", `MIXED_RELEASES` and `SCHEMA_DISAGREEMENT` no
  longer name `nodes/local`, and the JSON gains `source`. The aggregate takes DSE 5.1 reports.

**Look at first**
* `DseTableReader.java` — `scratchCopy`, `deleteScratch`, the `big` branch of `read`: the node's `Data.db` and
  `Index.db` are reached only through links. Verify no path of the big-format open (a failed open, a rebuilt
  component, the tidy of a released reader) can write, truncate or delete through a link. `deleteScratch` first waits
  for `LifecycleTransaction.waitForDeletions`, so the asynchronous tidy no longer reopens deleted copies.
* `DsePreflight.java` — `isDse51Node`: a `ds_version.txt` naming 5.x decides before the sstables are looked at. A
  DSE 6 node misrouted that way fails safe (its trie `system.local` is refused, `UNREADABLE_INPUT` and
  `SSTABLE_FORMAT`).
* `NodeInspector.java` — `inspect`, `checkLocalRelease`, `checkPeers`, `isSourceRelease`: the DSE 6 order of checks is
  unchanged (`inspectSchema` extracted, called at the same point); `isDse51551` accepts a row in which either
  `release_version` or `dse_version` is missing, but not both.
* `NodeInspector.java` — `sstableProblem(name, dse51)`, `inspectHints`, `inspectCommitLog`, `inspectJvmOptions`:
  severities that are warnings for DSE 6 block for DSE 5.1 (`NON_DSE_HINTS`, `COMMITLOG_VERSION`); `ROW_LEVEL_ACCESS`
  of `dse.yaml` is a warning for DSE 5.1, the schema check decides (P36). `NodeLayout.readJvmProperties` reads the
  lines that start with `-`, the last value of a name winning.

**Removed in the simplification**
* `Dse51NodeInspector` (a second inspector) — a `dse51` profile of `NodeInspector`.
* Remedies in the findings, the `dse51` report section, the upgrade path and steps — PREFLIGHT.md section 7.1;
  the settings to carry are in RUNBOOK-DSE51.md section 3b.
* Live state through `nodetool` (`--nodetool`, `LIVE_*`, `statusthrift`) — RUNBOOK-DSE51.md sections 1 and 3a (checked
  by hand).
* The notes `JAVA`, `TLS`, `JVM_OPTIONS_READ`, the port notes, `METADATA_DIRECTORY_ASSUMED`, and the classification
  of hints headers — gone: no decision reads them; a hints header with any parameter blocks (`HINTS_COMPRESSION`).
* Checks of DSE 6 peer records and of DSE 5.1 record files — gone: the server no longer writes them (P44b and P29 for
  the peers records, P30 for `dse51-system-columns`).
* The server refactors (shared start-check markers, public record constants) and the aggregate's refusal of DSE 5.1
  reports — gone: no server change; a DSE 5.1 report beside a DSE 6 one is `MIXED_RELEASES`.

**Tests**
* New `Dse51PreflightTest` on node 1 of the DSE 5.1.51 fixtures (`Dse51NodeFixture`: configuration, `system.local`,
  `system.peers`, schema, hints file and commit log segment written by real DSE); it fingerprints the node's files
  before and after, and checks that no scratch directory is left. Rows a test adds are written by this software.
* `DsePreflightToolTest.aDse51NodeIsInspectedAsAnOfflineClientThroughMain`: through `main`, no server class loaded.
* Changed: `ClusterAggregateTest` (the two shortened aggregate texts), `DsePreflightTest` help (whitespace-normalised
  `contains`, not weaker).
* Not covered: a write through a link by a failed big-format open.

**Questions**
* Would copying `Index.db` as well (usually small next to `Data.db`) remove the link question for the index?

## P36 — preflight tool, schema inspection and cluster aggregate (#2790)

**Tier:** 2 — schema and access-control checks of a DSE 5.1 node inside the tool. **Without DSE:** no — tool
code only.
**Size:** production +159 / −33 lines (`src/java`, `tools/dsepreflight/src`), tests +437 / −24; 6 files.
**Base:** P35.

**What it does**
* `SchemaInspector` takes a `dse51` flag (constructor); `NodeInspector.inspect` now runs the schema inspection for both
  profiles. On DSE 5.1 it reads `system_schema` and `role_permissions` through `readBig`.
* `schemaRows` leaves out `system` and `system_schema`, which DSE 5.1 lists and HCD 2.0 defines itself.
* New `COLUMN_TYPE` (`checkColumnTypes`): a column of a type DSE 5.1 does not read, by `Dse51ColumnTypes.unreadable`,
  the function the server's DSE 5.1 checks use.
* New `VIEW_TABLE_ROW` (`checkViewTableRows`): a `system_schema.tables` row with a view's name or id, left by a failed
  `UNRESTRICT ROWS`; a row with the view's name is no longer checked as a table, one with its id only still is.
* `NON_CORE_KEYSPACE` also covers `spark_system` and `solr_admin`; `GRAPH_KEYSPACE` a DSE 5.1 graph (`<g>`,
  `<g>_system`, `<g>_pvt`) and a `*_pvt` keyspace on `LocalStrategy`; no `VECTOR_COLUMN` and no graph schema tables.
* A damaged big sstable (`AssertionError`, `FSError`) is `UNREADABLE_SCHEMA` on DSE 5.1; DSE 6 rethrows as before.

**Look at first**
* `SchemaInspector.java` — the check sequence in the constructor: `checkViewTableRows` runs first and removes rows
  from `tables` (and `tableCount`); verify that the DSE 6 path (`dse51` false) runs exactly as before.
* `SchemaInspector.java` — `checkKeyspaces`: the graph rule matches names; a user keyspace named `<x>` with
  `<x>_system` and `<x>_pvt` blocks (fails safe).
* `SchemaInspector.java` — `read`, `checkPermissions` read path: the `AssertionError | FSError` catch applies to
  DSE 5.1 only.

**Removed in the simplification**
* `SchemaInspector.forDse51` — a flag on the shared inspector.
* Remedies, report `dse51` section, `keyspaces_left_out` — PREFLIGHT.md section 7.1.
* `SASI_INDEX` and the dedicated compaction and in-memory codes — they block as `UNLOADABLE_CLASS`.
* `RESTRICTED_VIEW` — every view blocks as `MATERIALIZED_VIEW` (materialized views are not supported).
* Leaving the tables of the keyspaces reported as DSE features out of the other checks — gone: they may add findings.
* DSE 5.1 replication warnings and the mixed-phase remedy texts — only the blocking `SYSTEM_AUTH_REPLICATION` stays,
  counted against `system.local` and `system.peers`; the mixed-phase rule is PREFLIGHT.md section 7.
* Aggregate `DSE_RELEASE`, `MIXED_SOURCES`, `VIEWS_NOT_KNOWN` and its lists — each node's own report blocks.
* Server changes (public helpers, a sentence in a start refusal) — gone: the tool calls the existing public
  `Dse51ColumnTypes.unreadable`, and the leftover-row check lives in the tool.

**Tests**
* `Dse51PreflightTest`: the schema DSE 5.1.51 wrote blocks (views, compact storage, row-level access, the row of a
  failed `UNRESTRICT ROWS`); column types, graph and feature keyspaces, damaged sstables, replication. Rows a test adds
  or deletes are written by this software as big `me` sstables, timestamped above DSE's cells (`Dse51NodeFixture`).
* `DsePreflightTest`: two new cases show that the DSE 5.1 checks do not run on a DSE 6 node.
* Changed on purpose: `DsePreflightToolTest` expects six blocking codes where P35 expected `THRIFT` alone; in
  `Dse51PreflightTest` the expected warnings and the `SSTABLES_ONLY` text follow the schema now being read.

**Questions**
* Rule R5 (carried from P23): `SchemaInspector.column` upper-cases `kind` and `clustering_order` in the default locale
  before `valueOf`; it now also reads DSE 5.1's rows.

## P37 — preflight tool, Paxos rollback and rollback inspection (#2791)

**Tier:** 2 — read-only checks before a rollback to DSE 5.1; a mistake gives wrong advice, it writes nothing.
**Without DSE:** no — one server constant made public.
**Size:** production +1003 / −91 lines (`src/java`, `tools/dsepreflight/src`), tests +1567 / −4; 16 files.
**Base:** P36.

**What it does**
* `--paxos-rollback` routes on `isDse51Node` (`PaxosRollback.Options.dse51`): big sstables through scratch copies
  (`DseTableReader.read(..., big)`, `readSSTable(descriptor, big, ...)`); data centers from `system.local` and
  `system.peers` of the `pre-hcd-*` snapshot (`readDse51DataCenters`); the report gains `rollback_to: DSE 5.1`.
* A proposal at messaging version 10 or 11 is DSE 5.1's, decoded through `DseCompat.storedDecodingVersion`; one below
  3.0 or at a DSE 6 version is listed undecoded with a note (`decodingVersion(stored, dse51)`). Open-round rule,
  replication grading and the guard against a run after a complete restore are the DSE 6 ones.
* New `--rollback-check` (`Dse51RollbackInspection`), on a drained HCD 2.0 node before the restore of `system` and
  `system_schema`: a node report of kind `rollback_check` with `inputs.to_remove` and `inputs.kept`. It refuses a node
  routed as DSE 6, and takes only its own options (`ROLLBACK_CHECK_OPTIONS`); `--saved-caches-dir` is new.
* Blocks on: sstables not big `me` (`NodeInspector.scanDataDirectories`, shared), `*_txn_*.log` files, commit log
  entries the restore does not replace (`COMMITLOG_UNFLUSHED`), hints not of version 1, a missing or ambiguous snapshot,
  a missing `dse-upgrade-in-progress` marker. DSE 5.1's own `CommitLog-6` segments, version-1 hints, the marker and
  `dse51-resource-index-fill-owed` are kept.

**Look at first**
* `Dse51RollbackInspection.java` — `EntryCounter`, `replacedByTheRestore`, `countEntries`: a `CommitLogReader`
  subclass counts entries without decoding; a one-table mutation of `REPLACED_BY_THE_RESTORE` (writes of a refused
  start to `system.local`, `peers`, the `_v2` tables, `compaction_history`, ...) is not counted, `system.paxos` and
  `system.batches` are. Verify the first vint is the table count and the table id follows.
* `Dse51RollbackInspection.java` — `checkSnapshot`: the default is the only `pre-hcd-*` tag, complete or not; its
  javadoc still says "the only complete" one.
* `Dse51RollbackInspection.java` — `checkHints`, `listHints`, `targets`: version by name and by descriptor;
  targets not recorded at `3.11.3.x` are `HINTS_FOR_HCD` (warning); unreadable `system.local`/`peers` give only a
  warning (`HINTS_TARGETS_UNKNOWN`).
* `PaxosRollback.java` — `openRow`, `decodingVersion`: the tool runs as a client in storage mode `NONE`, so
  `DseCompat.isDse6()` is false and 10/11 decode at `VERSION_40`.
* `CassandraAuthorizer.java` — `RESOURCE_INDEX_FILL_OWED` made public (the patch description says no server change).
* `isDse51Node` on an HCD 2.0 node in the DSE 5.1 mode: the server's `nodes` package writes no `nodes/local` (it moves
  existing DSE files and writes an import marker only), and the mode writes `system.local` as big `me`.

**Removed in the simplification**
* Remedies, with `MARKER_NOT_FOUND`'s log lines — PREFLIGHT.md section 7.4 and RUNBOOK-DSE51.md section 4.
* Paxos `--paxos-dir`, `--not-restored` and the guess of the restore state — gone: one order (after the drain, before
  the restore), with the DSE 6 guard of P25.
* Reading the record files (`dse51-system-columns`, its copies, the peers record) and inferring a start from the commit
  log — gone: the server no longer writes them (P44b and P29 for the peers records, P30 for `dse51-system-columns`); one
  marker, `dse-upgrade-in-progress`.
* Its own report shape (top-level `to_remove`, `may_remove`, `kept`, `hints_by_target`, `peers`, file lists on screen)
  — a node report; the lists are in `inputs` and the `ROLLBACK_REMOVES` / `ROLLBACK_KEEPS` notes.
* Per-candidate snapshot diagnostics; `ROLLBACK_CHECK_REPORT_SKIPPED` — the aggregate refuses such a report as
  `UNREADABLE_REPORT`.
* Server changes (log texts from constants in `StartupChecks`, `DseUpgradeMarker`; a reworded rollback instruction in a
  start refusal) — gone: the tool matches no log text and handles no record.

**Tests**
* `Dse51RollbackInspectionTest`: node 1 of the DSE 5.1.51 fixtures laid out as HCD 2.0 leaves it after a drain; each
  refusal from one change. Snapshot, marker, an empty HCD segment and other files are generated here.
* `Dse51PaxosRollbackTest`: DSE 5.1.51's captured `system.paxos` sstable holds committed rounds only; the open
  proposals at 10, 11 and `VERSION_40` are written by this software, one carrying the captured commit's bytes.
* `Dse51RollbackCommitLogTest` (CQLTester): real segments; writes of a refused start not counted; none left after
  flush + `forceRecycleAllSegments` + `shutdownBlocking`, a model of a drain, not `StorageService.drain`.
* Changed: `DsePreflightTest` follows `hintsFileParameters` → `hintsFileHeader(...).parameters` (same assertions).
* Not covered: compressed commit log segments; a real HCD 2.0 metadata directory after a start in the mode.

**Questions**
* Does `countEntries` read a compressed segment (`commitlog_compression` set) to its end without the node's
  configuration loaded in the tool?

## Group notes
* Read in order P35, P36, P37, and `DseTableReader.readBig`, `scratchCopy` and `deleteScratch` first: every DSE 5.1
  read of the group, the rollback modes included, goes through them.
* `isDse51Node` (P35) routes the node inspection and both rollback modes (P37); a DSE 6 node misrouted fails safe on
  its trie sstables.
* Rules shared with the server by the same code: column types (`Dse51ColumnTypes.unreadable`, P34), workloads
  (`DseNonCoreTraces.nonCore`), DSE 5.1 feature keyspaces (`DseNonCoreTraces.DSE51_NON_CORE_KEYSPACES`, P33), the
  marker name (`DseUpgradeMarker.FILE_NAME`, P29), the stored version mapping (`DseCompat.storedDecodingVersion`, P31).
  The graph keyspace pattern and the view-row check exist in the tool only.
* `SSTABLE_WITHOUT_TOC` blocks in both inspections and in the rollback check (shared scan); until the standalone fix
  `partial zero-copy sstables: rebuild the bloom filter and compact from the slice` is in, the runbooks rewrite such
  sstables on DSE.
* P38 (group I) makes the node write version-1 hints in the DSE 5.1 mode and extends the rollback check to read each
  version-1 file to its end; read P37's `checkHints` with it.
* What the rollback check lists as removed and kept must match RUNBOOK-DSE51.md section 4.
