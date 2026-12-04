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

# Group I — DSE 5.1 server side

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P27 — test fixtures written by DSE 5.1.51 (#2781)

**Rebuilt:** after the P08 review: the javadoc of `Dse51Fixtures.hintsFile` says the captured hints are past their gc
grace seconds (864000) ten days after DSE wrote them, so a reader that skips such hints reads them at a time of its own;
no other change. After the P09 review: the intro of the fixtures README and the first sentence of its DSE 5.1.51 section
name the modes by their storage mode values (`DSE_6_8`, `DSE_6_9` and `DSE_5_1`); no other change. After the P19 review:
no change of its own. After the end of the upgrade moved to `UPGRADING`: no change of its own. After materialized views
were dropped from the upgrade (P07, P20 and P26 removed): no change of its own.

**Tier:** 3 — test data and test helpers only; no production path changed.

**Size and shape:** 0 production files. 3 test files (`Dse51Fixtures` new, ~490 lines; `DseFixturesTest` +597 lines,
purely additive; `DseFixtures` +9 lines, a `dse51()` accessor). 312 fixture files under `test/data/dse-compat/` (~10,100
text lines plus binaries): big `me` sstables of `system_schema`, `system_auth`, `system.local`/`system.peers` (flushed
and compacted, Cassandra-only node and Search/Graph node) and a user keyspace; commit log segments; a hints file;
transaction logs; gossip, handshake and message captures; `cassandra.yaml`/`dse.yaml`/`jvm.options` (installed and
running); `sstablemetadata`/`cqlsh` dumps. `test/data/dse-compat/README.md` gains a ~300-line DSE 5.1.51 section (the 4
lines of the existing intro rewritten as 6, and one row added to its table of DSE versions). `.build/build-rat.xml`
excludes `test/data/dse-compat/**/*_txn_*.log` from RAT. Everything can be skimmed; binaries reviewed with `--stat`
only.

**Gating:** none needed: nothing outside `test/` changes except the RAT exclusion. Nothing changes for a cluster that
never had DSE.

**Test integrity**
* Existing tests changed: none (`DseFixturesTest` only gains new `dse51*` test methods).
* New tests: `DseFixturesTest.dse51*` (e.g. `dse51SSTablesAreCompleteBigMeSetsWithNumericGenerations`,
  `dse51CommitLogSegmentsAreAtVersion6`, `dse51HintsFileIsAtVersion1`, `dse51TransactionLogsAreWhatTheReadmeSays`)
  check that the files are what the README says; they test the fixtures, not product code.
* Not covered by any test in the patch: nothing found (Tier 3).

**Suggested reviewer questions**
* The README states that every file was written by real DSE 5.1.51 nodes "except where a paragraph below names an
  edit" (the `running/` configuration files have directory paths cut; `system_auth.roles` is left out because it holds
  password hashes). Are the named edits the only ones, and is any edited file used as input of a production read path
  test later in the series?
* The captures come from three local loopback clusters on Java 8, not from the lab. Is that provenance adequate for
  the fixtures that later patches treat as ground truth (handshakes, commit log segment headers, transaction logs with
  millisecond times)?

## P28 — the DSE_5_1 mode and the 5.1 peer identity (#2782)

**Rebuilt:** after the P06 review: the rename `AuthConfig.validateAgainstDseSystemAuth` is applied; no other change.
After the P15 review: the class comment of `Dse6StartupChecksTest` no longer names the lost-node silence. After the P09
review: the mode is the new value `DSE_5_1` of `storage_compatibility_mode` (major 4, the formats of `HCD_1`) instead of
a value of the removed `internode_compatibility_mode`; `InternodeCompatibilityMode.of` derives it, the refusal "DSE_5_1
requires storage_compatibility_mode HCD_1" is gone, the client property `cassandra.client.storage_compatibility_mode`
accepts `DSE_5_1`, the texts name the storage mode, and `Dse51ModeConfigTest`, `Dse51ModeToolTest`,
`Dse51ModeClientTest`, `AuthConfigDse6Test`, `CompatStatusTest` (which loses its "SAI version pinned" line),
`InternodeCompatibilityModeTest` and `Dse6StartupChecksTest` are reworked accordingly; `StorageCompatibilityMode` gains
`DSE_5_1(4)` (with the switch cases of three tests); the `StartupChecks` change is now javadoc and comment only;
`Config` and `MessagingServiceMBean` are no longer touched. After the P19 review: no change of its own. After the end of
the upgrade moved to `UPGRADING`: its yaml bullet of `DSE_5_1` says to switch to `UPGRADING` at the end of the upgrade
(its commit resolved so on replay); no other change. After materialized views were dropped from the upgrade (P07, P20
and P26 removed): no change of its own (its start check of the compressors still walks the views; from P33 a view
refuses the start before that check runs).

**Tier:** 2 — a new `DSE_5_1` value of `storage_compatibility_mode` (major 4, the formats of `HCD_1`, until P34) whose
effects are refused starts and refused settings; the shared DSE 6 code it refactors must keep its DSE 6 behaviour byte
for byte.

**Size and shape:** 10 production files and both `conf/*.yaml`, ~610 added lines (new `schema/Dse51Compressors` ~140;
`DatabaseDescriptor` +175/−65; `DseCompat` +98; `AuthConfig` +68/−18; `InternodeCompatibilityMode` +55; small edits to
`StorageCompatibilityMode`, `StartupChecks`, `StorageProxy`, `CassandraDaemon`, `CassandraRelevantProperties`). 15 test
files, ~1,410 lines (new `Dse51ModeConfigTest`, `Dse51ModeToolTest`, `Dse51ModeClientTest`, `Dse51CompressorsTest`,
in-JVM `Dse51CompressorsStartupTest`; additions to `DseCompatTest`, `AuthConfigDse6Test`, `CompatStatusTest`,
`Dse6StartupChecksTest`, `InternodeCompatibilityModeTest` and the switches of `StorageCompatibilityModeTest`,
`CommitLogDescriptorTest`, `HintsDescriptorTest`, and `Dse51Fixtures`; the in-JVM `Instance` mirrors the daemon hook).
Six commits, five titled as the patch and one "the peer rule on the DSE 5.1.51 fixtures". The yaml and javadoc text can
be skimmed.

**Gating:** `storage_compatibility_mode: DSE_5_1` (clients: `-Dcassandra.client.storage_compatibility_mode=DSE_5_1`).
New gates: `StorageCompatibilityMode.isDse51()`, `InternodeCompatibilityMode.of`, `isDse51()`, `isDse()`,
`DatabaseDescriptor.isDse51CompatibilityMode()`, `isDseCompatibilityMode()`, `DseCompat.isDse51()`.
`DseCompat.enabled()` stays false in the DSE 5.1 mode, so no pre-4.0 code path opens. For a cluster that never had
DSE: no behaviour change; the refusal of the client property now reads "expected DSE_6_8, DSE_6_9 or DSE_5_1".

**Where to look**
* `src/java/org/apache/cassandra/config/DatabaseDescriptor.java` — `applyInternodeCompatibilityMode` /
  `applyDse51SSTableOutput`: the mode is derived from the storage mode (`InternodeCompatibilityMode.of`); it requires
  `paxos_variant: v1`, refuses a `selected_format` other than `big` (forces it for a client), forces numeric
  generations. Does the tool path (the configured storage mode `DSE_5_1`, the effective one `NONE`) run exactly the
  checks the yaml comment promises?
* same file — `checkDseFlushAndCompactionCompressors`, `forceNumericSSTableGenerations`: extracted from
  `applyDse6SSTableOutput` and parameterised by mode. Confirm the messages of the DSE 6 mode (which name the storage
  mode since P09) and the client/daemon log-level split are unchanged.
* `src/java/org/apache/cassandra/schema/Dse51Compressors.java` — `verifyAtStartup` / `tables`: refuses the start while
  any table or view uses a compressor other than LZ4/Snappy/Deflate, or is encrypted
  (`getSstableCompressor().encryptionOnly() != null`). Is a table with compression disabled really readable by DSE 5.1
  (`if (!compression.isEnabled()) continue`), and are system/virtual keyspaces meant to be included?
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: the compressor check runs after the schema is
  loaded and before `setupVirtualKeyspaces`. Is that before any keyspace is opened and before anything is flushed, as
  the class javadoc claims?
* `src/java/org/apache/cassandra/net/DseCompat.java` — `isDse51Peer`, `isDse51ReleaseVersion`, `dse51Patch`: a known
  messaging version 10 or 11 decides alone, so any pre-4.0 peer is a DSE 5.1 peer; otherwise release `3.11.3.x` or
  `dse_version` `5.1.<n>`. No production caller in P28–P30; check the rule where it is first used.
* `src/java/org/apache/cassandra/auth/AuthConfig.java` — `checkDse51CompatibilityMode`,
  `validateAgainstDseSystemAuth(mode, …)`: the same three refusals as DSE 6. Is the text of the DSE 6 mode unchanged
  (the network authorizer branch keeps `DseSystemKeyspaces.DEFERRED` and "until then")?
* `src/java/org/apache/cassandra/service/StorageProxy.java` — `setPaxosVariant`: in the DSE 5.1 mode a non-v1 variant is
  "refused" here, but `DseUpgradeGuards.refuseWhileUpgrading` returns early because `upgradeInProgress()` is false
  (`DseCompat.enabled()` is false), so the actual refusal comes from `Paxos.setPaxosVariant` →
  `checkPaxosVariantAllowed` and is not counted. Is that the intended behaviour?

**Modified or deleted existing code**
* `DatabaseDescriptor.applyInternodeCompatibilityMode`, `applyDse6SSTableOutput`, `isDse6PaxosVariant`,
  `checkPaxosVariantAllowed` — generalised to the DSE 5.1 mode — History: added by this series (P02, reworked by
  P09; the Paxos check by the DSE 6 operational guards patch, P15).
* `AuthConfig.validateAgainstDseSystemAuth`, `dse6Refusal` → `dseRefusal`, `storage50Tables` — History: added by this
  series (DSE 6 schema exchange patch, P14).
* `StartupChecks.checkDsePeersWithoutFlag` — javadoc and comment only: the DSE 5.1 mode is outside the DSE 6 mode
  for this check — History: added by this series (P05, 2026); its message names the storage mode since P09.
* `StorageProxy.setPaxosVariant` — gate widened from `isDse6CompatibilityMode` to `isDseCompatibilityMode` —
  History: added by this series (P15).
* `InternodeCompatibilityMode` — enum gains a `source` field, `DSE_5_1` and `of(StorageCompatibilityMode)` — History:
  added by this series (P02), derived from the storage mode since P09.
* `StorageCompatibilityMode` — gains `DSE_5_1(4)` and `isDse51()`, and the case in `storageMessagingVersion` —
  History: stock enum, `DSE_6_8` and `DSE_6_9` added by P09.

**Failure and rollback risks**
* Rollback: the patch states the node still writes big `nb` sstables (tools `oa`), which DSE 5.1 does not read, so
  after this code runs a node can return to DSE 5.1 only from its pre-upgrade snapshot. The mode does not connect to
  DSE 5.1 nodes at this patch.
* The upgrade guards (`DseUpgradeGuards.upgradeInProgress`) stay inactive in the DSE 5.1 mode at this patch, so the
  operations they refuse in the DSE 6 mode (topology changes, repair, schema changes) are not refused here.
* `Dse51Compressors` notes that what the node wrote for a table created or altered with an unsupported compressor while
  in the mode stays on disk until rewritten; the start refusal only fires at the next start.
* Concurrency: none.

**Test integrity**
* Existing tests changed: `InternodeCompatibilityModeTest` (the client property test accepts `DSE_5_1` and its expected
  message lists it; the derivation test also covers `DSE_5_1`, with `sstable.selected_format: big`, which the mode
  requires, and expects `InternodeCompatibilityMode.DSE_5_1`); `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` now
  filters out every path for which `Dse51Fixtures.isDse51Fixture` is true (narrowed scope, needed because the new
  fixtures hold version-6 segments); `Dse6StartupChecksTest` gains `dse51IsRefusedWhileTheMarkerExists`;
  `AuthConfigDse6Test`, `DseCompatTest`, `CompatStatusTest` additions only.
* New tests: real configuration loading (`Dse51ModeConfigTest`, `Dse51ModeToolTest`, `Dse51ModeClientTest`); in-JVM
  `Dse51CompressorsStartupTest` (real start refused); `DseCompatTest.theRuleRecognisesTheCapturedDse51NodesBy…` runs
  the peer rule on the captured gossip and handshakes of P27. `AuthConfigDse6Test` mocks
  `MutualTlsWithPasswordFallbackAuthenticator`.
* Not covered by any test in the patch: the runtime `setPaxosVariant` path in the DSE 5.1 mode through `StorageProxy`
  (counted vs. not counted).

**Suggested reviewer questions**
* `isDse51Peer` treats every peer at messaging version 10/11 as DSE 5.1. What prevents an Apache Cassandra 3.11 node
  (or a DSE 5.1 node started with `force_3_0_protocol_version`) from being misclassified when the rule is wired in?
* Should a table with compression disabled, or a system keyspace table, be subject to `Dse51Compressors`?
* Is it acceptable that the DSE 5.1 mode, unlike the DSE 6 mode, does not activate the upgrade guards at this patch,
  given the yaml text tells operators to set it on every node of a cluster being upgraded?

## P29 — startup checks, upgrade marker, commit log, hints and transaction logs (#2783)

**Rebuilt:** after the P08 review: in `DSE_5_1` a DSE 5.1 segment (version 6) read by the startup replay without failed
mutations is deleted after the replay's flush, with the INFO line of P08 naming DataStax Enterprise 5.1, instead of
being renamed `.replayed`; the yaml text says so. The javadoc of DSE 5.1's hints files is on
`DseHintsConverter.dseHintsFiles`, where P08 now lists DSE's hints files. In the commit on the fixtures,
`DseHintsContentTest` reads the captured hints with the clock set to the file's timestamp (they are past their gc grace
ten days after DSE wrote them, so at the current time the test read none), and the new
`theHintsDse51WroteAreNoLongerLive` asserts that none is read at the current time. `DseReplayedSegmentTest` checks the
DSE 5.1 selection by file name only, and `Dse51ModeSmokeTest` no longer lists the commit log directory; its class
comment says the node replays its own segments "not as DSE 5.1's". After the P09 review: the start refusals name the
storage mode ("storage_compatibility_mode is HCD_1 but … Set storage_compatibility_mode: DSE_5_1, or …", "cannot enter
storage_compatibility_mode DSE_5_1: …"), the marker says "before restarting with storage_compatibility_mode: HCD_1 (or a
later mode)", the remedy of `Dse51Compressors` says to start the node with `storage_compatibility_mode: HCD_1` and then
with `DSE_5_1` again, and the patch no longer touches `Dse6SaiVersionPin` and its test (removed by P09) or `Config`.
After the P19 review: no change of its own. After the end of the upgrade moved to `UPGRADING`: one more commit: the DSE
5.1 paragraph of the yaml ends "then to NONE with another rolling restart", the DSE 5.1 marker says "before restarting
with storage_compatibility_mode: UPGRADING", the DSE 5.1 WARN of `HintsDispatcher` names `UPGRADING` (two of its commits
resolved so on replay); `Dse51StartupChecksTest` (outside the mode in `UPGRADING`), `Dse6StartupChecksTest`,
`DseHintsAcknowledgementTest` follow. No logic change. After materialized views were dropped from the upgrade (P07, P20
and P26 removed): one more commit, test only: the DSE hints-file writers of `DseFixtures` that came with P26's tests are
here, and the duplicate `writeDseHintsFile` is removed (a DSE 6 file of given hints is written by the DSE 5.1 writer,
with DSE 6's file name).

**Tier:** 1 — changes the on-disk transaction log records, the commit log segment handling and the sstable statistics
written in the DSE 5.1 mode, adds start refusals for nodes outside the modes, and changes one hints read path in every
mode.

**Size and shape:** 16 production files, ~640 added / ~215 removed (`StartupChecks` +232/−97; `DseTransactionLogs`
+87; `DsePeersRecord` +80; `DseUpgradeMarker` +60; `HintsDispatcher` +39; `DatabaseDescriptor` +34; `CommitLog` +13;
`LogRecord`, `LogFile`, `HintsDescriptor`, `DseHintsConverter`, `MetadataCollector`, `Dse51Compressors`,
`InternodeCompatibilityMode`, both `conf/*.yaml`). 19 test files, ~2,180 lines (new
`Dse51StartupChecksTest` 508, `LogTransactionDse51Test`, in-JVM `Dse51ModeSmokeTest`; large additions to
`DseTransactionLogsTest` +546, `DseHintsFileTest` +205, `DseCommitLogReplayTest` +153, `DseHintsContentTest` +186).
Four commits. Javadoc/yaml/log-text changes can be skimmed; the lifecycle and hints hunks cannot.

**Gating:** `DSE_5_1` via `isDse51CompatibilityMode()` (node only), and the new `isDseSSTableOutput()` /
`isDse51SSTableOutput()` (node, offline tools that read the yaml, and clients with the client property). Always-on
changes for a cluster that never had DSE:
* `StartupChecks.checkDsePeersWithoutFlag` outside the modes now also checks
  `<metadata_directory>/dse51-upgrade-in-progress` and `dse51-peers-seen` (only when no DSE 6 file is found) and refuses
  the start if either exists.
* `HintsDescriptor.loadStatsComponent` catches `NoSuchFileException` as well as `FileNotFoundException`: a hints file
  without its `-Statistics.hints` companion is loaded with a WARN instead of an ERROR with stack trace (the commit
  message states that this case was expected).
* `LogRecord.makeForSSTable` now always passes through `DseTransactionLogs.recordPath` (identity outside the DSE 5.1
  mode).

**Where to look**
* `src/java/org/apache/cassandra/db/lifecycle/LogRecord.java` — `makeForSSTable`: in the DSE 5.1 mode every sstable
  record names the absolute path without the trailing `-`, and REMOVE records take millisecond times including the stats
  file. Do the in-memory records (`makeAddRecord`, `contains`) and the on-disk ones always agree within one process,
  including a tool that runs in the mode?
* `src/java/org/apache/cassandra/db/lifecycle/LogFile.java` — `verify`: in the DSE 5.1 mode a record missing from
  `recordFiles` is looked up again by `DseTransactionLogs.uriOfRecordPath(key)`. The javadoc of `DseTransactionLogs`
  states that once the node has left the mode such records no longer match their files and the log completes without the
  update-time check. Is skipping the check safe for a committed REMOVE whose files were restored?
* `src/java/org/apache/cassandra/db/lifecycle/LogRecord.java` — `getExistingFiles(Set)`: the `floor` prefix match now
  also sees prefixes ending in the format (`nb-11-big`) rather than `-`. Check against mixed URI/path prefixes in one
  directory.
* `src/java/org/apache/cassandra/db/lifecycle/DseTransactionLogs.java` — `recordPath`, `DSE_51_OPERATION_TYPES`: the
  patch states DSE 5.1.51 writes the canonical path. If a data directory is reached through a symlink, will
  `uriOfRecordPath` of DSE's canonical path find the files this software lists under the configured path?
* `src/java/org/apache/cassandra/service/StartupChecks.java` — `checkDse6Artefacts` (DSE 5.1 branch:
  `isSSTableWrittenWithoutDse51Mode`, `isCommitLogSegmentWrittenWithoutDse51Mode`) and `refuseWhileDsePeersMayRemain`:
  the big version is compared as a string with `"oa"`; any commit log version above `VERSION_40` is refused. Do these
  rules match every file the node and its tools write in the mode?
* `src/java/org/apache/cassandra/db/commitlog/CommitLog.java` — `isReplayedDseSegmentToDelete`: in the DSE 5.1 mode
  every version-6 segment read by the startup replay without failed mutations is deleted after the replay's flush. Any
  version-6 segment (Apache 3.x too) is treated as DSE 5.1's; is that the intent?
* `src/java/org/apache/cassandra/hints/HintsDescriptor.java` — `loadStatsComponent`: always-on catch change. Confirm
  nothing downstream relied on the old ERROR path.
* `src/java/org/apache/cassandra/io/sstable/metadata/MetadataCollector.java` —
  `defaultCellPerPartitionCountHistogram`: 114 buckets now also in the DSE 5.1 mode and for tools reading such a yaml.

**Modified or deleted existing code**
* `LogRecord.makeForSSTable`, `LogFile.verify`/`toString`/`fileName`, `DseTransactionLogs.isDse6RemoveRecord` →
  `isDseRemoveRecord`, `dseOperationType`; `DseTransactionLogs.removeRecordTime` deleted — History: added by this
  series (P02). The surrounding code comparing update times truncated to seconds dates from the
  JDK 8/11 resolution fix noted inline; the stats-file exclusion is CASSANDRA-18119 (cited in the javadoc).
* `LogRecord.getExistingFiles(Set)` — only a comment changed; the prefix rule ("prefixes always end with '-'")
  comes from CASSANDRA-12261 (cited in `LogFile`); the new record form no longer ends with `-`, so that invariant is
  replaced by the "ends with the format" argument in the comment.
* `HintsDescriptor.loadStatsComponent` — catch widened — History: `c5bbd0838fc`, 2024, CNDB-9185 (hints-on-disk
  metrics) added the statistics component and its `FileNotFoundException` fallback; statistics feed metrics only.
* `CommitLog.isReplayedDseSegmentToDelete`, `HintsDispatcher.warnUnacknowledgedByDse6` → `warnUnacknowledgedByDse` —
  History: added by this series (DSE 6 commit log and hints patch, P08).
* `StartupChecks.checkDse6Artefacts`, `checkDsePeersWithoutFlag` (body moved to `refuseWhileDsePeersMayRemain`),
  `writeUpgradeMarker`, `checkDse6Ec2NamingScheme`, `loadDsePeersRecord`; `DseUpgradeMarker`, `DsePeersRecord`
  (constant `TEMPORARY_FILE_NAME` replaced) — History: added by this series (P05, 2026).
* `MetadataCollector.defaultCellPerPartitionCountHistogram`, `DatabaseDescriptor.dse6SSTableOutput` (replaced by
  `sstableOutputMode`) — History: added by this series (P02).

**Failure and rollback risks**
* Rollback: the patch's own javadoc states that a DSE 5.1.51 on a Java 8 build without the JDK-8177809 fix reads whole
  seconds and would refuse the millisecond REMOVE records; it relies on the rollback procedure draining the node so no
  transaction log is left.
* Rollback: the start check accepts big `nb` and `oa` sstables and version-7 commit log segments, none of which DSE 5.1
  reads (stated by the patch); "every file listed is one DSE 5.1 could not read" does not mean every file kept is
  readable.
* Switch to `HCD_1`: a DSE 5.1-style log left on disk is checked without its files (see `LogFile` above); the javadoc
  says a corrupt last record then refuses it.
* The DSE 5.1 peers record is never maintained at this patch (`DseCompat.enabled()` is false in the DSE 5.1 mode); only
  the marker can refuse a later start outside the modes. With the override property set and a DSE 6 file present, the
  DSE 5.1 files are not even reported (intentional per the javadoc).
* Marker write failure is logged, not thrown (`writeUpgradeMarker`), as in DSE 6: a node can leave the mode without the
  refusal of a start outside the modes if the marker could not be created.
* Any node outside the modes whose metadata directory holds a stray `dse51-upgrade-in-progress` is refused at start.
* Commit log: in the DSE 5.1 mode a version-6 segment is deleted after the replay's flush whatever `hasInvalidMutations`
  says; its writes to DSE 5.1-only tables that DSE 5.1 had not flushed are lost with it.

**Test integrity**
* Existing tests changed: `Dse6StartupChecksTest` (marker content assertion strengthened from `contains` to exact
  `startsWith`/`endsWith`); `Dse51ModeConfigTest` (the P28 assertion "no DSE 6 transaction logs or histograms" replaced
  by `isDseSSTableOutput()`/`isDse51SSTableOutput()` true); `Dse51CompressorsTest` (expected refusal text updated);
  `DseHintsFileTest` gains the DSE 5.1 hints files (the generated one and the captured one, loaded in every mode) and a
  file of this software without its statistics companion, outside the modes; other existing files only gain cases.
* New tests: real files and real startup checks in `Dse51StartupChecksTest`, `LogTransactionDse51Test` (runs every
  `LogTransactionTest` case in the DSE 5.1 mode), in-JVM `Dse51ModeSmokeTest`. `DseTransactionLogsTest` checks the
  record builder line by line against both captured logs; its three tests on a committed log use the captured log
  rewritten into a test directory with paths changed and checksums recomputed (input not byte-identical to DSE's).
  `DseCommitLogReplayTest` replay cases keep a generated version-6 segment (the captured ones stop replay on DSE columns
  until P30); the header is compared with the captured one.
* Not covered by any test in the patch: rollback to a real DSE 5.1 node reading the transaction logs this mode writes
  (no DSE process in the tests); the symlinked data directory case.

**Suggested reviewer questions**
* Is it safe that, after the switch to `HCD_1`, a DSE 5.1-style REMOVE record is completed without its update-time
  check? Would it be safer to keep the path-to-URI lookup in every mode?
* The always-on `NoSuchFileException` catch in `HintsDescriptor`: is there any case where a missing statistics
  component should still be an ERROR (e.g. a corrupted hints directory), and should it be a separate change?
* Should `checkDse6Artefacts` in the DSE 5.1 mode reject `nb`/`oa` sstables once a later patch makes the node write a
  format DSE 5.1 reads, and is the `"oa"` string comparison robust for future versions?
* Does treating every version-6 commit log segment as DSE 5.1's (deleted after the replay's flush) risk losing the
  skipped mutations of a segment that is not DSE 5.1's? A segment with failed mutations is kept.

## P30 — system.local and system.peers written by DSE 5.1 (#2784)

**Rebuilt:** after the P08 review: the replay tests in `DSE_5_1` assert that each DSE 5.1 segment is deleted, with one
INFO line of `CommitLog` per segment that ends with the deletion sentence (`assertDse51SegmentsDeletedLines`), where
they asserted the WARN of the rename; the class comment of `Dse51ModeSmokeTest` says the node replays its own segments
"not as DSE 5.1's"; no change of production code. After the P09 review: the texts of the marker and the record name the
storage mode, and the tests run the DSE 5.1 mode with `storage_compatibility_mode: DSE_5_1` (no longer `HCD_1` with a
separate internode setting); no change in behaviour. After the P19 review: no change of its own. After the end of the
upgrade moved to `UPGRADING`: no change of its own. After materialized views were dropped from the upgrade (P07, P20 and
P26 removed): `Columns.Serializer.deserialize` takes `storedByDse51` alone (no view parameters), and the patch adds the
overload `SerializationHeader.Serializer.deserializeForMessaging(..., version)` that P20 used to add, with its caller
`UnfilteredRowIteratorSerializer.deserializeHeader`; same behaviour.

**Tier:** 1 — changes the definitions of `system.local` and `system.peers` in every mode (five recorded dropped
columns) and touches the row deserialization path (`Columns.deserialize`, `SerializationHeader`) and startup order.

**Size and shape:** 9 production files, ~840 added (new `db/Dse51SystemTables` 739; `CommitLogReader` +32; `Columns`
+13; `StartupChecks` +16; `SerializationHeader` +15/−2; `CassandraDaemon` +13; `TableMetadata` +11; `SystemKeyspace` +4;
`UnfilteredRowIteratorSerializer` one line). 6 test files, ~2,450 lines (new `Dse51SystemTablesTest` 1,519;
`DseCommitLogReplayTest` +591/−19; `SerializationHeaderTest` +148; in-JVM `Dse51ModeSmokeTest` +128;
`Dse51StartupChecksTest` +54; `Instance` +12). Two commits. The logging and record format code in `Dse51SystemTables`
can be skimmed after the read path.

**Gating:** the read and record of the values, the commit-log replay of mutations naming the five columns, and the
INFO counter are gated by `isDse51CompatibilityMode()` (and messaging version 10 for the replay). Always-on changes
for a cluster that never had DSE:
* `SystemKeyspace` — `system.local` and `system.peers` record `workload`, `workloads`, `graph`, `dse_version`,
  `server_id` as deprecated system columns (dropped at `Long.MAX_VALUE`), so their `TableMetadata` (equals, `DESCRIBE …
  WITH INTERNALS`) changes and the commit message states ten more rows are written to `system_schema.dropped_columns`
  at every start; `system.peers`, which had no dropped column, now takes the dropped-column path.
* sstables of those tables naming the five columns are read in every mode with the cells skipped.
* `Columns.deserialize` now nulls a found dropped column if it is one of the five and not `storedByDse51`, i.e. such a
  name in a mutation is still refused outside DSE_5_1.
* `UnfilteredRowIteratorSerializer.deserializeHeader` passes the messaging version to `deserializeForMessaging`, which
  gives the same result outside `DSE_5_1`.

**Where to look**
* `src/java/org/apache/cassandra/db/SystemKeyspace.java` — `Local` / `LegacyPeers` builders with
  `recordDeprecatedSystemColumns(Dse51SystemTables.COLUMNS)`: what reads the saved local keyspace definitions
  (`SchemaKeyspace.saveSystemKeyspacesSchema`), and does a downgrade to HCD 1.x, or a mixed HCD 2 cluster with nodes
  without this patch, care about the extra `dropped_columns` rows? (`calculateSchemaDigest` skips system keyspace
  partitions, so the schema version is not affected.)
* `src/java/org/apache/cassandra/db/Columns.java` — `Serializer.deserialize(…, storedByDse51)`: the new nulling only
  applies when the dropped column is one of the five on these two tables. Confirm no other caller of the dropped-column
  fallback on `system.local`/`system.peers` (e.g. `thrift_version`) changes.
* `src/java/org/apache/cassandra/db/SerializationHeader.java` — `deserializeForMessaging` (the new overload with the
  messaging version, which `UnfilteredRowIteratorSerializer.deserializeHeader` now calls; the old signature passes
  `current_version`): `Dse51SystemTables.readsStoredDse51Columns(metadata, version)` is evaluated for every update
  decoded; it is true only in DSE_5_1, at version 10, for these two tables. The patch argues no peer sends these local
  tables; is that true for every verb, including streaming and repair?
* `src/java/org/apache/cassandra/db/Dse51SystemTables.java` — `loadOrReadAtStart`, `read(ColumnFamilyStore, …)`,
  `partitions`: reads every live big sstable of both tables fully into memory with a widened `TableMetadata`
  (`withDse51Columns`) through `SSTableSimpleIterator`, before `persistLocalMetadata` and before commit log replay. Are
  compactions of `system.local`/`system.peers` impossible at that point, and is the `selectAndReference` view enough?
* same file — `deleteRecordOfAnEarlierUpgrade` / static `earlierRecordNotDeleted` and
  `StartupChecks.checkDse6Artefacts.postAction`: the record is deleted only when the DSE 5.1 marker is absent. If a
  rolled-back node keeps its marker and is upgraded again, the old record is reused; is the procedure guaranteed to
  delete both?
* `src/java/org/apache/cassandra/db/commitlog/CommitLogReader.java` — `readMutation` / `countDse51Columns`: per-segment
  counter fields reset in `readCommitLogSegment`; only logging. Is the reader ever shared across concurrent segment
  reads?
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: new call before
  `SystemKeyspace.persistLocalMetadata()` (the "first write to SystemKeyspace" ordering of CASSANDRA-11742). Is any
  other write to `system.local` possible before it?

**Modified or deleted existing code**
* `SystemKeyspace` local/peers definitions — History: the `recordDeprecatedSystemColumn("thrift_version", …)` pattern
  comes from `4881d9c308c`, 2016, CASSANDRA-11115 (Thrift removal); `TableMetadata.Builder.recordDeprecatedSystemColumn`
  from `af3fe39dcab`, 2016 (immutable TableMetadata), which asserts the keyspace is a local system keyspace because it
  "plays fast and loose with the removal timestamp".
* `Columns.Serializer.deserialize` dropped-column fallback — History: `a991b64811f`, 2014, CASSANDRA-8099; invariant:
  data for dropped columns must deserialize; the patch adds a refusal on top of it for five names.
* `SerializationHeader.Component.toHeader` (comment only) and `deserializeForMessaging` (an overload with the messaging
  version) — History of the dropped-column lookup: `af3fe39dcab`, 2016.
* `UnfilteredRowIteratorSerializer.deserializeHeader` — passes its `version` to `deserializeForMessaging`. History:
  `fe388d40c0b`, 2015, CASSANDRA-9894 (the header of a response encodes the requested columns). The version reaches
  only the DSE 5.1 test, which is false outside `DSE_5_1`.
* `CassandraDaemon.setup` ordering — History: `360541f16a1`, 2016, CASSANDRA-11742 (persist local metadata as the first
  write).
* `StartupChecks.checkDse6Artefacts.postAction`, `writeUpgradeMarker` — History: added by this series (P05, P29).

**Failure and rollback risks**
* Values that only the commit log holds (DSE 5.1 stopped without drain) are not read: replay runs after
  `loadOrReadAtStart` and drops those cells (stated by the patch).
* If an sstable cannot be read, no record is written and the start continues; a compaction before the next start can
  rewrite the rows without the values (the WARN says to restart now). With the default `disk_failure_policy: stop`, a
  corrupt sstable stops the start (stated in the javadoc).
* The values are consumed by later patches only (`Dse51SystemTables.stored()` has no production caller in P30), so a
  wrong or missing record has no effect until then.
* Rollback to DSE 5.1: the system tables this node rewrites drop the five columns' values; the patch states DSE 5.1
  re-adds the columns at every start, and its persister rewrites them; not established from this repository.
* The record (`dse51-system-columns`) is written atomically (temp, sync, move, dir sync); an unreadable record is
  renamed aside; a rename failure logs an ERROR and every later start re-reads from sstables.

**Test integrity**
* Existing tests changed: `DseCommitLogReplayTest` — the P29 test `dse51ModeReplaysADse51SegmentAndDeletesIt` now
  replays the captured segment instead of a generated one (with stronger counts); `noneModeKeepsADse51Segment…` is kept,
  and new tests show the captured segments stop the replay outside the modes and in the DSE 6 mode;
  `Dse51StartupChecksTest` updates one expected ERROR text; `Dse51ModeSmokeTest` javadoc changed.
* New tests: `Dse51SystemTablesTest` reads the captured flushed and compacted sstables of both nodes (real DSE files)
  plus generated ones for deleted/expired/merged values; in-JVM `Dse51ModeSmokeTest` starts on captured sstables and
  checks the record and its reload; `SerializationHeaderTest` uses generated headers (tests the rule).
  `DseCommitLogReplayTest` removes a `system.peers` truncation record left by earlier tests before replaying.
* Not covered by any test in the patch: a downgrade or mixed-version read of the new `system_schema.dropped_columns`
  rows; concurrent compaction of `system.local` during `loadOrReadAtStart`; streaming/repair of these tables (local, so
  presumably impossible).

**Suggested reviewer questions**
* Is changing the definition of `system.local` and `system.peers` in every mode (rather than only in the DSE 5.1 mode)
  the right trade-off, given `DESCRIBE … WITH INTERNALS` and `system_schema.dropped_columns` change for all HCD 2 users?
* `recordDeprecatedSystemColumn` uses `Long.MAX_VALUE` as the drop time: any future need to add a real column with one
  of these names (`workload`, `graph`, `server_id`…) to `system.local` would be silently dropped. Is that acceptable?
* Why record the values in a side file rather than reading them once into a table of this software, and who deletes
  `dse51-system-columns` and its `.unreadable-*` copies after the upgrade?
* Should the replay without the mode, which stops on the unknown column `dse_version`, give an actionable error naming
  `DSE_5_1`?
* Rule R3 (arguable): the `system.local` and `system.peers` rows this node rewrites in the mode lose the values of
  DSE 5.1's five columns, which a node rolled back to DSE 5.1 reads. The patch states that DSE 5.1 adds the columns
  again at every start and rewrites them; can the node keep the values in the rows it writes instead, as DSE 5.1 stores
  them?
* Rule R1 (arguable, a file kept on disk): the `.unreadable-<time>` copies of a record that cannot be read
  (`Dse51SystemTables.renameAside`) are never loaded, `deleteRecordOfAnEarlierUpgrade` keeps them, and they are deleted
  by hand at the switch to `HCD_1` (the WARN of P31 in `DsePeers` says so; P37's rollback check reports them as kept).
  Is the WARN that names the unreadable record enough, with the record deleted by the node instead of kept?

## Group notes (P27 to P30)
* The four patches build on the DSE 6 series (P02's mode, derived from the storage mode since P09, P05 startup checks
  and marker, the DSE 6 commit log/hints and guards commits): most modified lines in P28–P30 were added by this series,
  and each patch generalises a DSE 6 helper to a `mode` argument. The DSE 6 behaviour and texts should be checked for
  byte-identity in every such refactor (`AuthConfig`, `DatabaseDescriptor`,
  `StartupChecks.refuseWhileDsePeersMayRemain`, `DsePeersRecord`, `DseUpgradeMarker`).
* P27's fixtures drive P28 (gossip/handshake rule), P29 (transaction logs, hints, segment headers) and P30 (system table
  sstables, captured segments); P29 and P30 each carry a "on the DSE 5.1.51 fixtures" follow-up commit replacing
  generated inputs where captures exist, so the original commit of each patch alone was tested on generated artefacts.
* Two checks are duplicated between `CassandraDaemon.setup` and the in-JVM `Instance`
  (`Dse51Compressors.verifyAtStartup` in P28, `Dse51SystemTables.loadOrReadAtStart` in P30); the in-JVM tests cover
  the copy, not the daemon.
* In P28–P30, the DSE 5.1 mode keeps `DseCompat.enabled()` false: no pre-4.0 dialect, no upgrade guards, the DSE 5.1
  peers record never maintained, `isDse51Peer` and `Dse51SystemTables.stored()` without production callers. Their
  consumers are outside this group and should be reviewed against these definitions.
* Startup ordering to keep in mind across P29 and P30: startup checks (P29 artefact refusal, then the post action that
  deletes the old record and writes the marker) → `Dse51SystemTables.loadOrReadAtStart` (P30) →
  `persistLocalMetadata` → commit log replay (P29 deletion of version-6 segments after the replay's flush, P30 replay
  of the five columns).

## P31 — messaging, peers, guards and schema with DSE 5.1 nodes (#2785)

**Rebuilt:** after the P06 review: javadocs of `CassandraAuthorizer` and `CompatStatus`, and the `compatstatus` help
text, no longer mention the manual rebuild of the reverse index or the lone DSE grants; no change in behaviour. After
the P15 review: the lost-node silence is gone with P15, so its DSE 5.1 texts and tests are gone too; the remedy of a
removal refused without the mode names `DSE_5_1` too, and the bulk-load refusal names DSE 5.1 in the mode. After the P08
review: the yaml text says DSE 5.1's replayed commit log segments are deleted after the replay's flush, and the class
comment of `Dse51ModeSmokeTest` says the node replays its own segments "not as DSE 5.1's"; no change in behaviour. After
the P09 review: the texts name the storage mode; a new `DseCompat.textStorageModes()` gives the values to set
(`DSE_5_1`, or `DSE_6_8 or DSE_6_9`) for the texts and remedies that name the mode of the upgrade; the WARN of
`DsePeers` and the texts of the deferred tables say "storage_compatibility_mode HCD_1 (or a later mode)"; `compatstatus`
decides between DSE 6 and DSE 5.1 from the storage mode; `Config` is no longer touched; no change in behaviour. After
the P19 review: no change of its own. After the end of the upgrade moved to `UPGRADING`: one more commit: the WARNs of
`InboundMessageHandler` for a repair message of a DSE 5.1 node say "once storage_compatibility_mode is UPGRADING (or a
later mode) on every node", and the texts this patch rewords in `DsePeers`, `DseUpgradeGuards`, `DseSystemKeyspaces`,
`DseReadGuard` and `StorageService` name `UPGRADING` (its first commit resolved so on replay); `Dse51PeersTest`,
`Dse51UpgradeGuardsTest` (outside the mode in `UPGRADING`), `Dse6SchemaFreezeTest`, `DseSystemKeyspacesTest`,
`Dse6ReadGuardTest`, `PartitionDenylistTest`, `StorageServiceDse6SystemKeyspacesTest` and in-JVM `Dse51ModeSmokeTest`,
`Dse6GuardsTest` follow. No logic change. After materialized views were dropped from the upgrade (P07, P20 and P26
removed): `DseViewWireFormat` is no longer touched (its gate went with P20); one more commit: the javadocs of
`DatabaseDescriptor`, `DseCompat`, `AlterSchemaStatement.Dse51CompressorsCheck` and
`Dse51Compressors.refusedStatementChanges` no longer name the views' wire format or a created view, and
`Dse51CompressorsTest` expects `CREATE MATERIALIZED VIEW` in `DSE_5_1` to be refused by P15's view refusal, before its
compression is checked (`ALTER MATERIALIZED VIEW` of a view created before the mode is still checked).

**Tier:** 1 — it opens the pre-4.0 wire path (codec, connections, inbound framing) to the DSE 5.1 mode, changes how
stored batches and Paxos rows at messaging versions 10 and 11 are decoded outside the modes and in the DSE 5.1 mode (not
in the DSE 6 mode), adds a new refusal to starts in the DSE 6 mode, and touches the hot inbound message path
(`InboundMessageHandler`).

**Size and shape:** 69 production and config files (67 under `src/`, both yaml files), roughly +1,525 / −500 lines, most
of them one-line gate swaps (`DseCompat.enabled()` to `DseCompat.isDse6()` or the reverse) and text changes that make
messages name "DSE 5.1" (`DseCompat.source()` / `textMode()`). The new logic sits in about ten files:
`InboundMessageHandler`, `Message`, `DataLimits`, `ReadCommand`, `RowFilter`, `DsePeers`, `Dse51Compressors`,
`AlterSchemaStatement`, `DefaultSchemaUpdateHandler`, `StartupChecks`, `DseCompat`. 32 test files (+3,300 lines: 5 new
unit classes, 27 modified). The comment-only edits in `HandshakeProtocol`, `InboundConnectionInitiator`,
`OutboundConnection*`, `ForwardingInfo`, `FrameDecoder`, `LegacyFlag`, `ParamType`, `RequestCallbacks`, `PagingState`,
`ColumnFilter`, `Mutation`, `CounterMutation`, `PrepareMessage`, `StreamDeserializingTask` and the yaml files can be
skimmed.

**Gating:** `DseCompat.enabled()` now means `DatabaseDescriptor.isDseCompatibilityMode()` (the DSE 6 or the DSE 5.1
mode). Before this patch it meant the DSE 6 mode only, so every pre-4.0 path, operational guard and schema freeze of the
DSE 6 work now also runs in `DSE_5_1`, P15's refusal of `CREATE MATERIALIZED VIEW` included. The gossip, TLS,
access-control and dialect-seeding sites are pinned to `DseCompat.isDse6()` (P32 and P33 reopen several of them). New
`DSE_5_1`-only branches use `DseCompat.isDse51()`. These changes reach nodes that are not in the DSE 5.1 mode:
* Outside the modes: `DseCompat.storedDecodingVersion` now maps stored versions 10 and 11 (`VERSION_30`, `VERSION_3014`)
  to `VERSION_40` for `system.batches` and `system.paxos` rows (and the preflight `PaxosRollback`). Before, they were
  returned unchanged. `DsePaxosRowsTest` changes its assertion outside the modes to match.
* In the DSE 6 mode: `StartupChecks.checkDsePeersWithoutFlag` now refuses a start while `dse51-upgrade-in-progress`
  exists, or while `dse51-peers-seen` exists and lists a peer or cannot be read.
* In every mode: `InboundMessageHandler` has a new `catch (DseRefusedMessageException)`.
  `DefaultSchemaUpdateHandler` calls `refusesDse51Compressors` on every schema push and pull answer, a no-op
  outside `DSE_5_1`. `SchemaAnnouncementEvent` takes its statement through `AlterSchemaStatement.statementOf`, which
  is equivalent outside `DSE_5_1`.

**Where to look**
* `src/java/org/apache/cassandra/net/InboundMessageHandler.java` — `processOneContainedMessage`,
  `processFirstFrameOfLargeMessage`, `SkippedRepairMessage`: in `DSE_5_1`, a pre-4.0 message with verb id 32 is
  sniffed before `extractHeader`, counted, optionally answered, and its bytes are skipped. For a large message,
  `SkippedRepairMessage` swallows the remaining frames, and it is built with `isExpired = true` and
  `expiresAtNanos = Long.MAX_VALUE`. Is the byte and capacity accounting right when the frames are skipped, and is
  `largeMessage` always cleared?
* `src/java/org/apache/cassandra/net/Message.java` — `Serializer.pre40RepairMessage`, `pre40FailureResponse`: the
  repair message is parsed by hand (address length, verb, params, payload size). Can a truncated first frame make
  `extractParams` or `buf.getInt(index)` read past `limit`, or throw something other than the
  `InvalidPre40MessageException` the caller expects? Is a failure response with `RequestFailureReason.UNKNOWN` and no
  `REQUEST_VERB_NAME` what a DSE 5.1 coordinator reads as a failure?
* `src/java/org/apache/cassandra/net/DseCompat.java` — `storedDecodingVersion`: the `pre40 && !isDse6()` branch is
  the one change on persistent-state decoding that runs outside the modes. Confirm that decoding a 10/11 row at
  `VERSION_40` is byte-compatible for mutations and partition updates (the javadoc says it is the 3.0 layout).
  Confirm also that a node that never had DSE cannot meet such a row in a way that used to fail safely and now
  decodes wrongly.
* `src/java/org/apache/cassandra/db/filter/DataLimits.java` — `Serializer.serialize/deserialize`: in `DSE_5_1` the
  pre-4.0 layout writes and reads the enum ordinals (GROUP BY at 4 and 5) instead of the DSE 6 shifted ordinals, and
  ordinals 2 and 3 (Thrift kinds) are refused. A wrong ordinal here silently changes paging or grouping of a read.
* `src/java/org/apache/cassandra/schema/DefaultSchemaUpdateHandler.java` — `refusesDse51Compressors`,
  `applyMutationsFromCoordinator`, the schema push handler: one refused table drops the whole batch of mutations
  received. Is the schema disagreement and repeated pull loop this leaves acceptable, and is it ever reached outside a
  misconfiguration?
* `src/java/org/apache/cassandra/schema/Dse51Compressors.java` — `refusedSchemaMutations`, `refusal`,
  `refusedStatementChanges`: the compression is read back from raw `system_schema.tables`/`views` rows. A class this
  node cannot load counts as unreadable, and encryption is detected by `Encryptor.class.isAssignableFrom` without
  initialising the class.
* `src/java/org/apache/cassandra/cql3/statements/schema/AlterSchemaStatement.java` — `execute`,
  `Dse51CompressorsCheck`: a second wrapper around the transformation, applied under the same lock. Check that it
  composes correctly with `FrozenSchemaStatement` (wrapper order) and with `fixedTimestampMicros`.
* `src/java/org/apache/cassandra/service/StartupChecks.java` — `checkDsePeersWithoutFlag`,
  `refuseWhileDsePeersMayRemain`: the new refusal in the DSE 6 mode uses `Files.exists` (false when the directory
  cannot be searched), while the path outside the modes fails closed. Is that asymmetry intended?

**Modified or deleted existing code**
* `src/java/org/apache/cassandra/net/InboundMessageHandler.java` — `processOneContainedMessage`,
  `processFirstFrameOfLargeMessage`: a sniff before `extractHeader`, and a new catch beside the
  `IncompatibleSchemaException` one. — History: 310a48efcfd, 2019, CASSANDRA-15066 (rewrite of internode messaging).
  The invariant is that every received frame is either dispatched or reported through `callbacks` with exact
  received counts. The skipped repair message bypasses `callbacks.onHeaderArrived` and similar calls by design.
* `src/java/org/apache/cassandra/db/ReadCommand.java` — `Serializer.deserialize`: the Thrift-flag
  `IllegalStateException` now becomes a counted `DseRefusedMessageException` in `DSE_5_1` at pre-4.0 versions.
  — History: 4881d9c308c, 2016, CASSANDRA-11115 (Thrift removal), whose loud failure assumed no Thrift peer in a 4.0
  cluster. Unchanged outside `DSE_5_1`.
* `src/java/org/apache/cassandra/db/filter/RowFilter.java` — `Expression.Serializer.deserialize`: kind 2 (`UNUSED1`)
  is refused before its bytes are read. — History: the `Kind.fromVal(in.readByte())` line was last touched by
  b73199b7fd3, 2023 (GEO_DISTANCE); the kind numbering comes from Apache Cassandra 3.x.
* `src/java/org/apache/cassandra/db/ColumnFamilyStore.java` — `setCompressionParameters`: a JMX compression change is
  refused in `DSE_5_1`. — History: b59b832eba0, 2023 (removal of `crc_check_chance` from `CompressionParams`); a
  local override that the schema and the start check do not see.
* `src/java/org/apache/cassandra/schema/SchemaAnnouncementEvent.java` — constructor: `instanceof CQLStatement` is
  replaced by `AlterSchemaStatement.statementOf`. — History: 2846b22a70d, 2017, CASSANDRA-13457 (diagnostic events).
* `src/java/org/apache/cassandra/schema/DefaultSchemaUpdateHandler.java` — `applyMutationsFromCoordinator` becomes
  `@VisibleForTesting` package-private, and the push handler gains a guard. — History: 2b2c6decfaf, 2021,
  CASSANDRA-17044 (pluggable schema management); the pull/push reset invariant under `synchronized`.
* `src/java/org/apache/cassandra/net/DseCompat.java` (`enabled`, `storedDecodingVersion`), `DsePeers`,
  `DseDialectVersions`, `DseTlsPorts`, `DseGossipStates`, `EndpointState`, `Gossiper`, `GossipDigestAck*`,
  `VersionedValue.networkVersion`, `MessagingService.seedDseDialectPeers`, `DseUpgradeGuards`, `DseReadGuard`,
  `Dse6AccessControlCheck`, `CassandraAuthorizer.maintainsResourceIndex`, `PartitionDenylist`, `DseSystemKeyspaces`,
  `BatchlogManager` — added by this series (P02, P05, P06, P10, P11, P12, P14, P15, P16, P18, P19, P28).
* `src/java/org/apache/cassandra/service/StartupChecks.java` — `checkDsePeersWithoutFlag`: added by this series (P05,
  extended in P29).

**Failure and rollback risks**
* Hot path: every pre-4.0 message received in `DSE_5_1` is parsed twice (`pre40RepairMessage`, then
  `extractHeader`). This costs nothing outside the modes or in the DSE 6 mode, where `isDse51()` is false.
* Partial schema refusal: a node of this software not in the mode that alters one table's compression makes
  `DSE_5_1` nodes reject all its later schema pushes and pull answers until that change is reverted. Unrelated DDL
  from that node is lost meanwhile, and only a NoSpam WARN every 10 minutes and a counter show it.
* Rollback and state: outside the modes, a stored batch or Paxos row at 10/11 is now decoded as `VERSION_40`. If that is
  wrong for some layout, the failure is a decoding error on replay (`UndecodableBatchException` path), not a refusal
  at start. A batch at versions 1 to 9 is kept and never replayed (`BatchlogManager`). The ERROR names it, but the
  row stays until removed.
* Behaviour change in the DSE 6 mode: a node of a DSE 6 upgrade that kept DSE 5.1 files from an older upgrade now
  refuses to start. The override `cassandra.storage_compatibility_mode.ignore_dse_peers` lets it through, but then
  writes the DSE 6 marker, which refuses `DSE_5_1` later.
* Interim state of the stack: in this patch alone, `DSE_5_1` talks to DSE 5.1 nodes, but gossip still sends all states
  every round (`sendsAllOwnStates` returns true outside the DSE 6 mode) and publishes no DSE state. TLS ports and the
  plain-text fallback guard are off (DSE 6 only), and the access-control and non-core checks do not run. P32 and P33
  close these gaps.

**Test integrity**
* Existing tests changed:
  * `Dse51ModeConfigTest` and `DseCompatTest`: the assertions that `DseCompat.enabled()` and `isPre40Layout` are
    false in `DSE_5_1` are inverted. `Dse51ModeConfigTest` now expects `UnsupportedOperationException` (a guard)
    instead of `IllegalArgumentException` for the MBean operation.
  * `Dse51StartupChecksTest`: `dse6DoesNotReadTheFilesOfTheUpgradeFromDse51` is replaced by
    `dse6IsRefusedWhileTheDse51MarkerExists`, a reversed expectation. The `DSE_5_1` record remedy text changes from
    "delete it by hand" to "empties itself".
  * `DsePaxosRowsTest`: the identity assertion on `storedDecodingVersion` outside the modes is changed for 10/11.
  * `DsePeersRecordTest`: "nothing records a peer in `DSE_5_1`" is replaced by recording assertions.
  * `CompatStatusTest`: "not tracked / not maintained" in `DSE_5_1` is replaced by counts.
  * `V11SerializationAuditTest`, `DseBatchlogReplayTest`: expected texts are parameterised by mode.
  * `Dse6UpgradeGuardsTest`, `Dse6LostDseNodeTest`: the expected remedy of a removal refused without the mode names
    `DSE_5_1` too.
  * `Dse51CompressorsTest` (P28's, in the last commit): `CREATE MATERIALIZED VIEW ... WITH compression` Zstd is no
    longer among the refused compressions (one fewer compressor refusal counted); it is asserted refused with the whole
    text of the view refusal, counted as a schema change, and absent from the schema.
  * The others only add cases.
* New tests:
  * Real DSE 5.1.51 captures (fixtures of P27): `Dse51RepairMessageTest` feeds captured repair messages through
    `EmbeddedChannel` into the real inbound handler, `Dse51GossipDigestAckTest` decodes a captured ack, and
    `Dse51CompressorsTest` and `DseBatchlogReplayTest` read fixture rows.
  * Hand-modified bytes made from captures: the `CLEANUP` type, type 9, the empty payload, the multi-frame split and
    the Thrift-flagged read in `Dse51RepairMessageTest`.
  * `Dse51PeersTest`, `Dse51UpgradeGuardsTest` and `Dse51SchemaExchangeTest` (`CQLTester`) drive gossip states and
    versions set by the test. `Dse51UpgradeGuardsTest` asserts the bulk-load refusal in `DSE_5_1` and, outside the
    modes (`HCD_1`) while a DSE 5.1 peer is recorded at 11, the refusal of the three removals and of a bulk load;
    outside the modes those texts name DSE 6, as every text of a node without the mode does.
  * In-JVM: `Dse51ModeSmokeTest`, `Dse51CompressorsStartupTest` and `Dse6GuardsTest` run only nodes of this
    software. No DSE 5.1 process takes part.
* Not covered by any test in the patch: whether a real DSE 5.1 coordinator accepts `pre40FailureResponse` and stops the
  repair (only the bytes written are asserted). Also the replay outside the modes of a real batch stored at 10/11 by a
  non-DSE node.

**Suggested reviewer questions**
* Is mapping stored versions 10/11 to `VERSION_40` outside the modes safe for every `system.batches` / `system.paxos`
  layout Apache Cassandra 3.0/3.11 wrote, or should it be limited to nodes that ran `DSE_5_1`?
* In `pre40RepairMessage`, what happens when the first frame of a large message ends inside the params block?
  `inferMessageSizePre40` returning a size does not guarantee that the params are in the buffer.
* Should a refused schema change from a peer drop the whole mutation batch, or only the offending tables, given the
  pull loop it creates?
* Rule R9 (arguable): the refusal on DSE 5.1 files in the DSE 6 mode is an exception to "the DSE 6 mode is
  unchanged". Is `Files.exists` (fail open on an unreadable directory) the right choice here when the path outside the
  modes fails closed?

## P32 — handshake, gossip and TLS ports with DSE 5.1 nodes (#2786)

**Rebuilt:** after the P08 review: its sentence in the class comment of `Dse51ModeSmokeTest` is rewrapped; no other
change. After the P09 review: the yaml texts name the DSE 5.1 compatibility mode and
`cassandra.storage_compatibility_mode.dse_version`; the javadocs, the refusal of a `dse_version` other than `5.1.51`
(`DseCompat.gossipedDse51DseVersion`), the refusal of a peer started with `force_3_0_protocol_version`, the WARN of
`InboundConnectionInitiator` on a DSE 6 first message and `OutboundConnection.incompatiblePeerMessage` name the storage
mode, the property constant is `STORAGE_COMPATIBILITY_MODE_DSE_VERSION`, and the tests follow; no change in behaviour.
After the P19 review: no change of its own. After the end of the upgrade moved to `UPGRADING`: no change of its own.
After materialized views were dropped from the upgrade (P07, P20 and P26 removed): the `DseCompat` javadoc it edits no
longer names the views; no change of its own.

**Tier:** 1 — it changes the wire for `DSE_5_1`: handshake version choice and refusals, gossip state selection and
content (a new published DSE state, ordinal filtering), the internode TLS port choice, and refusal of the plain-text
fallback for messaging and streaming.

**Size and shape:** 23 production and config files, about +540 / -110 lines. `Dse51GossipStates` (151 lines) is new;
the rest edits `DseCompat`, `DseDialectVersions`, `DseTlsPorts`, `EndpointState`, `DseGossipStates`,
`OutboundConnectionInitiator`, `InboundConnectionInitiator`, `OutboundConnection`, `StorageService.addDseState`.
11 test files, about +1,180 lines (one helper, `Dse51SystemTablesRecords`). The comment-only changes in
`GossipDigestAckVerbHandler`, `Gossiper`, `NettyStreamingConnectionFactory` and the yaml files can be skimmed.

**Gating:** each new branch is behind `DseCompat.isDse51()`, or behind `DseCompat.enabled()` where a rule of the DSE 6
mode is widened to the DSE 5.1 mode (`EndpointState` unknown-ordinal drop, `Gossiper` echo retries,
`MessagingService.seedDseDialectPeers`, `DseTlsPorts.listensOnSslStoragePortForDse`, `sslFallback`,
`plainFallbackRefusal`, `OutboundConnectionSettings.withLegacyPortIfNecessary`).
`StartupChecks.checkDse6GossipedDseVersion` now runs with `isDseCompatibilityMode()`. For a cluster that never had
DSE nothing changes: every gate is false outside the modes.
`OutboundConnectionInitiator`'s constructor now always calls `dse51RequestedVersion`, which returns its argument
outside `DSE_5_1`.

**Where to look**
* `src/java/org/apache/cassandra/gms/DseGossipStates.java` — `sendsAllOwnStates`: in `DSE_5_1` a peer identified as
  DSE 5.1, or whose stored `NET_VERSION` is 10/11, gets only the states above its digest version. The commit
  message attributes this to DSE 5.1.51 firing listeners on every state (no CASSANDRA-15097). Is a peer that is not
  yet identified, on its first exchange, still sent everything, and is that harmful?
* `src/java/org/apache/cassandra/gms/EndpointState.java` — `EndpointStateSerializer.filterOutgoingStates`: drops
  states with ordinal > 24 at every pre-4.0 version in `DSE_5_1`. The receive side now drops unknown ordinals in
  both DSE modes. Is relaying another node's states (not only this node's) covered by the same filter?
* `src/java/org/apache/cassandra/gms/Dse51GossipStates.java` — `publishedState`: the JSON gossiped at
  `X_11_PADDING` (`server_id` null, no `health`, `active` as a string). The patch states that DSE 5.1.51 accepts
  this. Only a captured-state comparison can confirm it.
* `src/java/org/apache/cassandra/net/OutboundConnectionInitiator.java` — constructor (`dse51RequestedVersion`) and
  the pre-4.0 reply handling: a request below 11 is raised to 11, and a DSE 6 version answer is now `incompatible`
  in `DSE_5_1`. Is the retry behaviour of `OutboundConnection` on `INCOMPATIBLE` (keep trying) acceptable for a node
  that will never be compatible?
* `src/java/org/apache/cassandra/net/InboundConnectionInitiator.java` — `decodePre40Initiate` (the DSE-flagged and
  12-requesting refusal) and `confirmPre40`: inbound refusals, before the second handshake message is sent.
* `src/java/org/apache/cassandra/net/DseTlsPorts.java` — `dialsSslStoragePort` (always true in `DSE_5_1`),
  `listensOnSslStoragePortForDse`, `sslFallback`: an encrypted pre-4.0 connection always dials `ssl_storage_port`
  and never falls back to plain. Before a peer's version is known, the 4.0-style attempt goes to `storage_port` and
  fails without fallback until gossip records 11. Is the time this takes bounded on a cluster with
  `internode_encryption: all`?
* `src/java/org/apache/cassandra/net/DseDialectVersions.java` — `seedDse51`: seeds saved peers at 11 from
  `RELEASE_VERSION`, or from the DSE 5.1 `dse_version` read once at the first start (`Dse51SystemTables.stored()`)
  when no release is stored. Can a peer already upgraded to this software but stored without a release be seeded at
  11 indefinitely?
* `src/java/org/apache/cassandra/net/DseCompat.java` — `gossipedDse51DseVersion`: any value but `5.1.51`, `none`
  included, refuses the start; unset defaults to `5.1.51`.

**Modified or deleted existing code**
* `src/java/org/apache/cassandra/net/OutboundConnectionInitiator.java` — constructor: `requestMessagingVersion` is now
  filtered. — History: 310a48efcfd, 2019, CASSANDRA-15066. The pre-4.0 branch of the reply handling was added by this
  series (P11).
* `src/java/org/apache/cassandra/net/OutboundConnection.java` — the `INCOMPATIBLE` case now uses
  `incompatiblePeerMessage`, the same text plus a suffix in `DSE_5_1`. — History: 310a48efcfd, 2019,
  CASSANDRA-15066.
* `src/java/org/apache/cassandra/gms/EndpointState.java`, `DseGossipStates.java`, `Gossiper.java` (echo retries),
  `GossipDigestAckVerbHandler.java` — added by this series (P12).
* `src/java/org/apache/cassandra/net/DseTlsPorts.java`, `InboundSockets.java` (extra socket),
  `OutboundConnectionSettings.withLegacyPortIfNecessary`, `NettyStreamingConnectionFactory` — added by this series
  (P18).
* `src/java/org/apache/cassandra/net/DseDialectVersions.java`, `InboundConnectionInitiator.java` pre-4.0 branches,
  `EndpointMessagingVersions.assume` — added by this series (P11).
* `src/java/org/apache/cassandra/service/StorageService.java` — `addDseState`;
  `StartupChecks.checkDse6GossipedDseVersion` — added by this series (P12, P05).

**Failure and rollback risks**
* Encrypted clusters: until a DSE 5.1 peer's version is known (seeded, gossiped, or from its inbound connection),
  outbound attempts on `storage_port` fail with no plain-text retry. This is by design and fails safe, but a slow
  start of connectivity can stall gossip-dependent startup steps (`waitToSettle`, the access check of P33).
* A DSE 5.1 node started with `-Dcassandra.force_3_0_protocol_version=true` is refused in both directions and keeps
  being retried. This is visible only through WARNs and failed connections.
* The published DSE state carries `dse_version 5.1.51`. After rollback this node is DSE 5.1 again, so no residue.
* Concurrency: `sendsAllOwnStates` reads `Gossiper.instance.getEndpointStateForEndpoint(peer)` from the gossip
  stage, which is the same stage that writes it. No new lock.

**Test integrity**
* Existing tests changed: none weakened. The deleted lines in `DseGossipTest`, `DsePeerGossipTest`, `DseTlsPortsTest`
  and `DseDialectVersionsTest` are reworded javadoc. `DseHandshakeTest`'s test server, when
  `mayCloseBeforeTheThirdMessage` is set, accepts a client that closes before the third message (the `DSE_5_1` refusal
  of a DSE 6 version) instead of failing on the EOF. `DseEchoRetryTest.asksForAFailureResponse` checks the pre-4.0
  param in both DSE modes (`isDseCompatibilityMode()`, was `isDse6CompatibilityMode()`). `Dse51StartupChecksTest`
  replaces 5 lines in a helper. `Dse51ModeSmokeTest` gains assertions on STATUS,
  RPC_ADDRESS, RPC_READY and the DSE state.
* New tests:
  * Captured DSE 5.1.51 handshakes and acks (fixtures of P27): `DseHandshakeTest`
    (`theCapturedDse51HandshakesCompleteAt11`, `weConnectToADse51NodeAsDse51NodesDo`) and `Dse51GossipDigestAckTest`.
  * Unit-level, with settings and versions set by the test: `DseTlsPortsTest` (no real TLS peer on the other end) and
    `DseDialectVersionsTest`.
  * `Dse51SystemTablesRecords` writes the P30 record through its own writer, so the seeding test reads data produced
    by the code under test.
* Not covered by any test in the patch: a TLS connection between this software and a DSE 5.1 process, the 4.0-style
  attempt on `storage_port` failing and then switching to `ssl_storage_port`, and a DSE 5.1 node parsing the
  published JSON state (only its bytes are asserted).

**Suggested reviewer questions**
* Should `INCOMPATIBLE` towards a DSE 5.1 node at 10, or towards a DSE 6 node, stop reconnection attempts, rather
  than retry with backoff indefinitely?
* Does sending only the delta states to an unidentified peer that stores `NET_VERSION` 10/11 risk a DSE 5.1 node
  never learning `STATUS`/`TOKENS` after it restarts with a new generation?
* Is the ordinal-24 cap applied to third-party states relayed in `GossipDigestAck2`, or only to this node's own
  states?
* Is refusing `dse_version` `none` in `DSE_5_1` (the commit message says DSE 5.1 then counts the node as DSE 4.8.0)
  backed by DSE 5.1 source, or by observation?

## P33 — grants, access controls, non-core features and indexes (#2787)

**Rebuilt:** after the P06 review: no no-op index in `DSE_5_1` (SASI and any other unknown class are refused as without
the mode), the startup check refuses index classes this software cannot load in `DSE_5_1` too, the authorizer's DSE
rules (`readByDse`) cover both modes, the scans for lone DSE 6 write grants are off in `DSE_5_1`, and a new commit
records in `DSE_5_1` that the node owes the fill of the reverse permissions index. After the P15 review: no change of
its own. After the P09 review and P06's commit after its approval: the grant refusals and warnings name the values to
set through `DseCompat.textStorageModes()` (P31), in place of `DseCompat.textMode()`, the javadocs of `grant` and of the
fill follow P06's (`GRANT ALL` and a creator's permissions leave DSE's pair in both modes, no drain check in the fill),
the refusal prefixes name the storage mode, and the properties are `cassandra.storage_compatibility_mode.*`; no other
change in behaviour. After the P19 review: no change of its own. After the end of the upgrade moved to `UPGRADING`: one
more commit: the INFO of the fill owed after DSE 5.1 (`CassandraAuthorizer`), the SAI refusal of `CreateIndexStatement`
and the DSE 5.1 text of `Dse6NonCoreTraces` name `UPGRADING`; their tests follow. No logic change. After materialized
views were dropped from the upgrade (P07, P20 and P26 removed): `DseViewWireFormat`, its test and `Dse6ViewStartupTest`
are no longer touched; one more commit: in `DSE_5_1` the check of the schema rows refuses every materialized view
(`Dse6NonCoreTraces.verifyDse51BeforeSchemaLoad`, after the check of the table row a failed `UNRESTRICT ROWS` leaves
beside a view, whose repair now ends with the drop of the view), the access-control check no longer handles views
restricted to rows, the compaction traces and the remedies name tables only, and the texts that named
`ALTER MATERIALIZED VIEW` or restricted views are trimmed; `Dse6NonCoreTracesTest`, `Dse6AccessControlCheckTest`,
`Dse51CompressorsTest` and `Dse51StartupChecksTest` follow.

**Tier:** 1 — it adds startup refusals that read `system_schema` and `system.local`/`system.peers` before the schema
is loaded and that run after the node has joined the ring. It changes the deserialization of a row filter (wire), the
`GRANT`/`REVOKE` path of `CassandraAuthorizer` and `SchemaKeyspace.fetchKeyspace` behind `DSE_5_1`, and it writes a
durable row in `system."IndexInfo"` in `DSE_5_1` that decides, after the switch to `HCD_1`, whether the node fills the
reverse permissions index and how a dropped resource finds its grants.

**Size and shape:** 21 production and config files, about +1,065 / −170 lines. Most of it is in `Dse6NonCoreTraces`
(+560) and `Dse6AccessControlCheck` (+257). The smaller edits are `CassandraAuthorizer` (+86: the DSE rules in both
modes and the record of the fill owed), `SchemaKeyspace`, `RowFilter`, `CreateIndexStatement`, `CassandraDaemon`,
`DseUpgradeGuards`, `StorageService` (4 lines in `doAuthSetup`), `SecondaryIndexManager` (one gate), `DseCompat` (a new
constant), `MessagingServiceMBeanImpl` (a gate) and `CompatStatus` (gates). The remaining production files
(`InternodeCompatibilityMode`, `CassandraRelevantProperties`, `MessagingServiceMBean`, `DseCompatRefusals`,
`Dse51Compressors`, `Dse51GossipStates`, the yaml files) change only javadoc or text. 18 test files, about +2,700
lines, including the test harness `distributed/impl/Instance.java`. Seven commits: the checks, three follow-ups of its
review, the fill owed, the switch to `UPGRADING` in the texts, and the refusal of materialized views.

**Gating:** new branches check `DatabaseDescriptor.isDse51CompatibilityMode()` / `DseCompat.isDse51()`. The sites of the
DSE 6 mode that move to a "DSE mode" gate (`DseCompat.enabled()`, `isDseCompatibilityMode()`) are the
`Dse6AccessControlCheck` passes and `recheck`, the DSE Search refusal in `SecondaryIndexManager.createInstance`,
`getDseNonCoreTraces`, the `compatstatus` lines for the non-core traces and the access controls (`CompatStatus`),
`CassandraAuthorizer.readByDse` (data resources: only the permissions DSE has are written, `GRANT MODIFY` written as
`MODIFY`, `GRANT ALL` leaving DSE's pair as it is, `REVOKE MODIFY` removing every DSE name) and
`CassandraAuthorizer.fillsResourceIndex` (no fill in either mode). `IndexMetadata`, `NoopIndex` and the custom-class
handling of `CreateIndexStatement` are not touched: an unknown index class is refused in `DSE_5_1` as without the mode,
unless `cassandra.index.unknown_custom_class.ignore` is set. The two calls added to `CassandraDaemon.setup`
(`verifyDse51BeforeSchemaLoad`, which runs `verifyDse51SchemaRowsAtStartup` then `verifyDse51AtStartup`, and
`verifyDse51GossipedWorkloads`) return at once outside `DSE_5_1`; `DseUpgradeGuards.logStatus` calls
`recheckDse51GossipedWorkloads` on every run in the DSE modes. The texts of the DSE 6 mode are meant to be unchanged
byte for byte. For a cluster that never had DSE the only change is a cost:
`CassandraAuthorizer.resourceIndexFillPending`, called by `setup` and by every `revokeAllOn` (a dropped keyspace, table,
function or role), now makes one local read of `system."IndexInfo"` when `role_permissions` has no `grantables` column,
finds no record and gives the same answer as before.

**Where to look**
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java` — `recordResourceIndexFillOwed`,
  `resourceIndexFillPending`, `fillsResourceIndex` (last commit). Points to check:
  * Where it is written: `StorageService.doAuthSetup`, in `DSE_5_1` only, whatever authorizer is configured, after
    `system_auth` is set up (when `doAuthSetup` sets up the schema) and before the role manager's setup; on a node with
    a `role_permissions` table and no record yet. It writes the row
    `(system_auth, resource_role_permissons_index_fill_owed)` with `SystemKeyspace.setIndexBuilt`
    (`INSERT … IF NOT EXISTS`, then a blocking flush of `IndexInfo`), so it survives every restart, and it is never
    deleted, not even once the fill is recorded.
  * The trigger outside the mode: the fill is pending when `role_permissions` has DSE 6's `grantables` column or this
    record exists, and the fill itself is not recorded. The fill is scheduled by `CassandraAuthorizer.setup` only, and
    in no DSE mode (P06's executor and retries; the scheduler stops once the node is shut down). Until then
    `revokeAllOn` filters `role_permissions`, in `DSE_5_1` too even when DSE 5.1's `system_auth` has the index table,
    which the patch does not trust because DSE 5.1 is not known to maintain it.
  * Two limits: the patch states that a node added after the upgrade records nothing, trusts the index and relies on
    the fill of the nodes that ran in the mode, the index being one replicated table. Not stated by the patch: a DSE
    5.1 node started without the mode writes no record either (P29's start check refuses a start without the mode once
    the DSE 5.1 marker or peers record exists, which such a node does not have; whether anything else refuses that
    first start is not established). The operator runbook requires every node to start in the mode.
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: two checks (one call) run before
  `SystemKeyspace.persistLocalMetadata` and `Schema.instance.loadFromDisk` (reading `system_schema` with
  `executeInternal`), and one runs after `StorageService.initServer` and `Gossiper.waitToSettle`. A refusal there
  exits a node that has already joined and announced itself. Is that acceptable, and what does it leave in the
  peers' gossip state?
* `src/java/org/apache/cassandra/service/Dse6AccessControlCheck.java` — `verifyAfterJoin` and the retry loop
  (`failedOnTheRequest`, `dse51Fallback`, `isDse51PermissionsTable`): in `DSE_5_1`, when the cluster-wide read still
  fails on the request at the end of the wait, the node checks its own replica and starts with a WARN, which is less
  strict than the DSE 6 mode. The safety argument is in the class javadoc: DSE 5.1 has no RESTRICT or delegation, and
  `rows/` grants matter only with the schema key. Is that argument sound, given that `rows/` grants on other replicas
  are then unchecked until the 10-minute recheck? `tracksLoneWriteGrants` is false in `DSE_5_1`: the patch states that
  DSE 5.1 has neither `UPDATE` nor `TRUNCATE`.
* `src/java/org/apache/cassandra/service/Dse6AccessControlCheck.java` — `verifyDse51SchemaRowsAtStartup` and
  `src/java/org/apache/cassandra/schema/SchemaKeyspace.java` — `fetchKeyspace`, `refuseDse51TableRowsOfViews`: they
  detect a `system_schema.tables` row sharing a view's name or id. The second one throws `ConfigurationException`
  from inside every schema read in `DSE_5_1`, including reads at runtime. Can it fire after start, for example on a
  schema pull? The check runs before the refusal of the views, since the drop of the view that refusal asks for fails
  on DSE 5.1 beside such a row; `DSE51_TABLE_ROW_REPAIR` deletes the row, then drops the view.
  `Dse6AccessControlCheck` checks tables restricted to rows only; a view, restricted or not, is refused as a view.
* `src/java/org/apache/cassandra/db/filter/RowFilter.java` — `Expression.Serializer`: a USER expression (kind 4) from
  a pre-4.0 peer in `DSE_5_1` is refused before its bytes are read, and serializing one towards such a peer throws
  `IllegalStateException`. Is the coordinator-side `DseReadGuard` guaranteed to reject it first, so that the
  serialize-side throw is unreachable?
* `src/java/org/apache/cassandra/service/Dse6NonCoreTraces.java` — `verifyDse51AtStartup`, `addDse51KeyspaceTraces`
  (graph detection by three keyspace names, `_pvt` with `LocalStrategy`), the view rows of `system_schema.views`
  (`keyspace_name`, `view_name`, `base_table_name`; system keyspaces skipped, a missing base table printed `?`, named by
  P17's `viewTrace`), `addCompactionTrace` (DTCS, tiered storage, in-memory; tables only), `unloadable` (the custom
  index classes, aliases expanded, with P17's `indexClassLoad`), `verifyDse51GossipedWorkloads`,
  `recheckDse51GossipedWorkloads`. Are there false positives on user keyspaces, and do these checks read the stored rows
  correctly when columns are missing (`row.has(...)`)?
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java` — `grant`, `revoke`, `readByDse`: in `DSE_5_1`, as in
  the DSE 6 mode, `GRANT MODIFY` writes `MODIFY`, `GRANT ALL` leaves a pair the row holds, and `UNMASK`/`SELECT_MASKED`
  are refused or left out; the patch states that DSE 5.1 has neither `UPDATE` nor `TRUNCATE`, so `MODIFY` is its only
  form. The refusal texts name the values to set through `DseCompat.textStorageModes()`.
* `src/java/org/apache/cassandra/cql3/statements/schema/CreateIndexStatement.java` — `apply`: SAI is refused in
  `DSE_5_1` even with `cassandra.storage_compatibility_mode.allow_ddl`, and counted. The check compares `className` to
  `StorageAttachedIndex`, so check that the default `sai` alias and `USING 'sai'` both resolve to that name before the
  comparison.
* `src/java/org/apache/cassandra/service/DseUpgradeGuards.java` — `schedulePeriodicTasks`, `logStatus`: the
  access-control recheck is scheduled in `DSE_5_1` again (P31 had excluded it), and the gossiped-workload recheck
  runs on the status executor.

**Modified or deleted existing code**
* `src/java/org/apache/cassandra/service/StorageService.java` — `doAuthSetup`: one call before the role manager's
  setup. — History: 879b694d346, 2015, CASSANDRA-7653 (role-based access control) introduced the auth setup; the
  invariant is that nothing writes before the replicated `system_auth` is set up, which the call keeps.
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: new steps around the first write to
  `system.local`. — History: 360541f16a1, 2016, CASSANDRA-11742 (persist local metadata before anything else
  writes to `SystemKeyspace`). The new steps only read, so the "first write" invariant holds if `executeInternal` on
  `system_schema` causes no write.
* `src/java/org/apache/cassandra/schema/SchemaKeyspace.java` — `fetchKeyspace`: a refusal between `fetchViews` and
  `KeyspaceMetadata.create`. — History: the surrounding fetch code dates back to 340df43fb74, 2015 (CQL type names in
  schema tables); the invariant is that schema reads throw only on corruption.
* `src/java/org/apache/cassandra/db/filter/RowFilter.java` — `Expression.Serializer.serialize/deserialize` (USER
  kind). — History: the USER kind is Apache Cassandra 3.x's; the deserialize lines were last touched by b73199b7fd3,
  2023.
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java`, `index/SecondaryIndexManager.java` (Search branch),
  `CreateIndexStatement` (one new refusal) — added by this series (P06, P17). `system."IndexInfo"` gains a row whose
  name is no index: the table was meant for built secondary indexes (P06 already records the fill there).
* `src/java/org/apache/cassandra/service/Dse6AccessControlCheck.java` — added by this series (P16).
  `Dse6NonCoreTraces.java` — added by this series (P17). `DseUpgradeGuards` periodic tasks — added by this series
  (P15, P31). `Dse51Compressors` (javadoc) — added by this series (P28). `Dse51GossipStates` — added by this series
  (P32).
* `test/distributed/org/apache/cassandra/distributed/impl/Instance.java` — the in-JVM harness copies the new
  `CassandraDaemon` steps by hand, so drift between the two orderings goes unnoticed.

**Failure and rollback risks**
* Refusal after join: `verifyDse51GossipedWorkloads` can exit the process after `initServer`. The node has then
  gossiped NORMAL and persisted its tokens. A rerun with the same state refuses again, and the peers see it as down.
* The `DSE_5_1` fallback to the local replica starts the node with a WARN while cluster-wide `rows/` grants are
  unverified. During that window, until the 10-minute recheck, this software serves reads that a DSE 5.1 node would
  restrict, if such grants exist only on other replicas.
* `refuseDse51TableRowsOfViews` in `fetchKeyspace` turns a DSE 5.1 schema anomaly into a `ConfigurationException` on
  any later schema read. The startup check runs first, so this is reachable only if the row appears later. DSE schema
  changes do not reach this node, so it is probably unreachable, but this is not established.
* The fill owed: until a node that ran in the mode has recorded the fill, each drop of a resource on it filters
  `role_permissions` at the auth read consistency level (in the mode as after it). A node added after the upgrade, or a
  DSE 5.1 node started without the mode, trusts the index; if it drops a resource before any node has completed the
  fill, the grants on that resource stay and reattach to a resource created again with the same name. The runbooks (P39)
  forbid any `DROP` until every node has logged the fill and the full repair has run; no code enforces it.
* Rollback to DSE 5.1: the patch states that a rolled-back node gets the `system` tables of its snapshot back, which
  removes the row, and that DSE reads no row of `IndexInfo` it has no index of. Neither is established from this
  repository; the first rests on the rollback procedure.
* Rollback, other checks: none of them writes data. The refusal texts direct operators to roll back to DSE 5.1 and
  change schema or grants there only "if no other node runs this software".

**Test integrity**
* Existing tests changed:
  * `Dse6GuardsTest`: the assertion that the `DSE_5_1` status line has no access-control recheck (`grep(...).isEmpty()`)
    is replaced by assertions that the recheck is scheduled, plus `compatstatus` lines. This reverses P31's
    expectation, as intended by this patch.
  * `CompatStatusTest`: changed lines for the `DSE_5_1` non-core line and the source of the local fallback.
  * `Dse6ResourceIndexFillTest` (P06, P15): a third in-JVM case for DSE 5.1, below. The DSE 6 cases are unchanged.
  * The others only add cases.
* New tests:
  * Captured DSE 5.1.51 RLAC reads (`rlac-read`, fixtures of P27) go through the real inbound handler on an
    `EmbeddedChannel` in `Dse51RlacExpressionTest`. Its version-1 expression is hand-modified from a capture.
  * `Dse51SchemaRows` loads P27's real `system_schema` sstables for `Dse6AccessControlCheckTest` and
    `DseLocalKeyspacesTest`.
  * `Dse6AccessControlCheckTest` and `Dse6NonCoreTracesTest` pass the scans and the stored columns in as functions or
    lists. They mock the cluster-wide read failure rather than exercise it.
  * `CassandraAuthorizerDse6Test`: the record written once in `DSE_5_1` on a `system_auth` without the index and with
    it, kept after the fill, never in the DSE 6 mode; no fill in either mode; filtering, then the index; a cluster that
    never ran DSE records and schedules nothing and trusts the index.
  * `Dse6ResourceIndexFillTest.indexIsFilledAtTheFirstStartWithoutTheModeAfterAnUpgradeFromDse51`: three nodes of this
    software whose `AuthKeyspace.metadata()` is intercepted to give DSE 5.1.51's `system_auth`; restarted in `DSE_5_1`,
    node 3 with `AllowAllAuthorizer`; then without the mode, all on `CassandraAuthorizer`, where every node fills once
    and a dropped table finds its grants through the index. No DSE 5.1 node and no `system_auth` sstable written by DSE
    5.1 are involved; it extends `TestBaseImpl`, so it runs in the regular in-JVM split (P34 adapts it to its storage
    mode).
  * In-JVM: `Dse51ModeSmokeTest` and `Dse6GuardsTest` run only nodes of this software. The smoke test covers the
    fallback WARN with a 6 s wait.
  * Views (last commit): `Dse6NonCoreTracesTest.dse51AMaterializedViewIsRefusedFromTheRowsOfTheSchema` (a view of a
    system keyspace is skipped) and `dse51AViewRowWithoutItsBaseTableIsRefused` assert the whole refusal;
    `dse51TablesOnACompactionStrategyThisSoftwareNoLongerHasAndViewsAreRefused` (renamed) puts both in one refusal.
    `Dse6AccessControlCheckTest.dse51RestrictedTablesAndRowGrantsRefuseTheStart` (renamed) no longer has a restricted
    view; `dse51TheRowUnrestrictRowsLeavesBesideAViewRefusesTheSchema` asserts through `verifyDse51BeforeSchemaLoad`
    that the table row is refused before the views, then, without that row, that the two views of P27's DSE 5.1.51
    schema rows (`Dse51SchemaRows`, one restricted to rows) are refused and that their schema still loads. The view
    rows of `Dse6NonCoreTracesTest` are written by this software.
* Not covered by any test in the patch: the post-join refusal on gossiped non-core workloads in a real multi-node
  cluster with a DSE 5.1 peer (unit-level only), the `SchemaKeyspace.fetchKeyspace` refusal at runtime, the
  serialize-side `IllegalStateException` for a USER expression, a rollback to DSE 5.1 with the record present, and a
  node added after the upgrade dropping a resource before the fill.

**Suggested reviewer questions**
* Should `verifyDse51GossipedWorkloads` run before `initServer` (on shadow-round state), so that the node never joins
  a ring it will leave?
* Rule R9 (arguable): is the `DSE_5_1` local-replica fallback consistent with "fail closed" elsewhere in the series, and
  should it require the explicit property `cassandra.storage_compatibility_mode.dse_restrictions_local_check_only`, as
  the DSE 6 mode does? The node starts on what its own replica shows when it could not read the cluster-wide table.
* Can `refuseDse51TableRowsOfViews` in `fetchKeyspace` break `nodetool` or the driver's schema reads at runtime on a
  node that started cleanly?
* Does the graph detection in `Dse6NonCoreTraces` (three keyspaces `<g>`, `<g>_system`, `<g>_pvt`) match how DSE 5.1
  names them, and are short and long compaction class names enough for DSE's tiered-storage and in-memory classes?
* The fill owed: should a node that owes nothing also filter `role_permissions` until some node has recorded the fill
  (for example while any peer still owes it), so that a node added after the upgrade cannot trust an index not yet
  filled?
* Should the record be removed once the fill is recorded, so that `system."IndexInfo"` holds no permanent row that
  names no index?
* Rule R2 (arguable): with `cassandra.index.unknown_custom_class.ignore` set, `Dse6NonCoreTraces.verifyDse51AtStartup`
  lets a SASI index (a class not found here) through, and `SecondaryIndexManager` loads it as a `NoopIndex` in
  `DSE_5_1`, a case the preflight tool blocks (`SASI_INDEX`). Such a node writes no SASI component. What DSE 5.1 does
  after a rollback with sstables that lack one (index them, or answer SASI queries without their rows) is not
  established (rule R3 too). Should the mode refuse it whatever the property?
* Rule R2 (arguable): the DSE Search branch of `SecondaryIndexManager.createInstance` now applies in `DSE_5_1` too,
  after the startup check refuses the same indexes; and `SchemaKeyspace.refuseDse51TableRowsOfViews` repeats
  `verifyDse51SchemaRowsAtStartup` on every schema read. With no schema exchange with DSE 5.1 nodes and DDL frozen,
  are these paths reachable, and if not, can they go?
* Rule R1 (arguable): in `DSE_5_1` the `compatstatus` lines "Non-core DSE traces" and "DSE access controls ignored"
  (MBean attributes `DseNonCoreTraces`, `DseAccessControlCheck`) report what the startup checks found, which on a
  running node is mostly "none", since a trace or a control refuses the start; the non-core line can also show what the
  periodic check of the gossiped workloads found. The operator documents (P39) quote both lines as checks for DSE 6
  only; the DSE 5.1 runbook quotes neither. In `DSE_5_1`, is each worth its reporting surface?

## Group notes (P31 to P33)
* P31, P32 and P33 only make sense merged together. P31 alone lets a `DSE_5_1` node exchange messages with DSE 5.1
  nodes, but in that state:
  * it sends all gossip states every round, gossips no DSE state and dials `storage_port` for TLS;
  * it does not refuse the plain-text fallback;
  * it runs no access-control or non-core check, so a DSE 5.1 RLAC read (kind 4) is deserialized as a
    `UserExpression` rather than refused.

  P32 closes the gossip and TLS gaps and P33 the access-control ones. The P33 commit message says so explicitly
  ("P31 and P32 ... left the access controls ... so a DSE_5_1 node checked none of them").
* Gate churn: P31 swaps many `DseCompat.enabled()` calls to `isDse6()`, and P32/P33 swap several back to `enabled()`
  (`EndpointState`, `Gossiper` echo retries, `DseTlsPorts`, `seedDseDialectPeers`, `Dse6AccessControlCheck`). Read
  the final state at P33 rather than each step. The access-control recheck in `DseUpgradeGuards.schedulePeriodicTasks`
  is excluded in P31 and restored in P33, and `Dse6GuardsTest` flips its assertion accordingly.
* The changes that reach a node outside the modes are P31's (`storedDecodingVersion` for 10/11) and P33's fill of the
  reverse permissions index on a node that ran in `DSE_5_1`, with its local read of `system."IndexInfo"` on every node
  (the only cost on a cluster that never ran DSE). The changes that reach the DSE 6 mode are P31's start refusal on DSE
  5.1 files and P33's gates moved to "any DSE mode", which keep its behaviour. All other behaviour is `DSE_5_1`-only.
* The "DSE 5.1 peer" identity (`DseCompat.isDse51Peer`, version 10 or 11) comes from P28, `Dse51SystemTables.stored()`
  from P30, and the captured messages and schema sstables used as test inputs from P27. P32 refuses version 10 that
  P28 and P31 still accept as identifying a DSE 5.1 peer.
* No test in the three patches runs a DSE 5.1 process. All the DSE 5.1 interoperability evidence is captured bytes
  replayed into this software. The response direction (failure responses, the published gossip JSON, TLS ports) is
  asserted only on what this software writes.

## P34 — the writer of big `me` sstables and the `DSE_5_1` storage compatibility mode (#2788)

**Rebuilt:** after the P06 review: its first commit also runs the in-JVM DSE 5.1 fill test of P33 in the `DSE_5_1`
storage mode. After the P15 review: the yaml comments and javadocs say the guards of the mode refuse every import,
refresh and bulk load; the javadoc of `CassandraEntireSSTableStreamReader.dse51Refusal` says the streams that reach a
node in the mode during the upgrade are those of the removal of a lost node; the commit message no longer leaves
`sstableloader` open. After the P08 review: the yaml text says DSE 5.1's replayed commit log segments are deleted after
the replay's flush, and the class comment of `Dse51ModeSmokeTest` says the node replays its own segments "not as DSE
5.1's"; no change in behaviour. After the P09 review: `StorageCompatibilityMode.DSE_5_1` comes from P28 and this patch
moves it from major 4 to major 3; the refusals between the storage mode and the removed internode setting (each required
with the other) and their tests are gone, as are the texts saying `DSE_5_1` requires `HCD_1`; the transient-replication
and checksum refusals and the check of the big format stay; the remedy of `StartupChecks` reads "Set
storage_compatibility_mode: DSE_5_1 with sstable.selected_format: big"; `Config` and `AuthConfig` are no longer touched.
After the P19 review: no change of its own. After the end of the upgrade moved to `UPGRADING`: one more commit: the
incremental repair refusal of `RepairMessageVerbHandler` and the start refusal of `Dse51ColumnTypes` ("From a run of
this node outside the mode: once no node runs DSE 5.1, end the mode on this node again … and start it with
storage_compatibility_mode UPGRADING") name `UPGRADING`; `cassandra_latest.yaml`; `Dse51ModeSmokeTest` asserts big `oa`
sstables after the switch (`nb` with `HCD_1`); new in-JVM `Dse51ModeToUpgradingTest` (as P17's, from `DSE_5_1`, the
record of DSE 5.1's system columns deleted too). The start refusal still offers a way back to the mode after a run
outside it, as does the rewrite at `me` that `checkDse6Artefacts` names, which the operator documents no longer offer:
after a start in `UPGRADING` the refusal also lists commit log segments of version 110, which no rewrite covers. Should
these branches go? After materialized views were dropped from the upgrade (P07, P20 and P26 removed): the edits of
`Dse6ViewStartupTest` went with P07; one more commit: the start checks of the mode (`Dse51ColumnTypes`, the compressors
and the sstables on disk in `Dse51Compressors`) walk the tables only, a view being refused before the schema load (P33),
while the statement checks keep the views, which only a node outside the mode can create; the compressor remedies name
`ALTER TABLE` only; `BigMeWriterTest` no longer rewrites the view's sstable of P27's fixtures; `Dse51CompressorsTest`
and `Dse51ColumnTypesTest` follow.

**Tier:** 1 — it changes the sstable write path (version selection, Data/CompressionInfo/Filter/Statistics layouts,
row encoding of LIVE deletion times), makes the `DSE_5_1` storage mode (P28) the writer of big `me` (major 3), and
changes one always-on behaviour: the serialization of bloom filters in the old layout.

**Size and shape:** 33 production files (~1,740 added / 190 removed lines), 2 yaml files (+32/−23 lines of comments
each), 25 test files (~3,730 added / 240 removed lines). One new production file, `schema/Dse51ColumnTypes.java` (~430
lines). `schema/Dse51Compressors.java` grows by ~400 lines; it was added by this series (P28). About a third of the
production diff is javadoc, yaml comments and refusal texts (`InternodeCompatibilityMode`,
`CassandraRelevantProperties`, `DseSystemKeyspaces`, `MemtableParams`, `DseUpgradeGuards`, `LogRecord`). These can be
skimmed. The Tier 1 files are `BigFormat`, `Version`, `SerializationHeader`, `CompressedSequentialWriter`,
`CompressionMetadata`, `DataComponent`, `SSTableWriter`, `BloomFilterSerializer`, `OffHeapBitSet`/`IBitSet`,
`TombstoneHistogram`, `Upgrader`, `UnfilteredSerializer`, `CellData`, `StorageCompatibilityMode` and
`DatabaseDescriptor`.

**Gating:** `storage_compatibility_mode: DSE_5_1`, now major 3; it alone turns the DSE 5.1 mode on (P28). Offline tools
take the output from their configured storage mode, clients from
`-Dcassandra.client.storage_compatibility_mode=DSE_5_1`, through `DatabaseDescriptor.isDse51SSTableOutput()`, their
effective storage mode staying `NONE`. The version-gated paths fire only for `Version.hasPre40Encoding()` (big `m*`).
Outside the mode, nothing writes those versions. For a cluster that never had DSE, these changes are always on:
* `BloomFilterSerializer.serialize`: the assertion `!oldFormat` is removed and the old-format serializer now writes
  the old layout (`IBitSet.serializeOldBfFormat`). In every mode, a bloom filter rebuilt for a legacy big `m*` or trie
  `a*` sstable (missing `Filter.db`, or a changed fp chance) is saved in the layout its version reads. Before this
  patch that path hit the assertion with `-ea`, or wrote the new layout into an old-format file without it.
* `OffHeapBitSet.serializeOldBfFormat` is rewritten from byte-by-byte assembly to `bytes.getLong(i)`. `Memory.getLong`
  is explicitly little-endian (`LittleEndianMemoryUtil`), so the bytes should be the same. The method was
  `@VisibleForTesting` and is now production code.
* `StorageCompatibilityMode.DSE_5_1` (P28) moves from major 4 to major 3. Every `isBefore(5)` rule in the code base
  (system/auth/schema table layouts, `PartitionerDefinedOrder`, `CassandraIndex`, `CellData`) already applied to it at
  major 4; the only `isBefore(4)` rule is the new one in `BigFormat`. `validateSstableFormat` now refuses `bti` for it
  too.
* Plumbing that is identical when the version is not `m*`: `SSTableWriter.Builder.setSerializationHeader` now calls
  `forSSTableVersion`, which returns `this`. The new `CompressionMetadata.Writer.open(.., true)` and
  `CompressedSequentialWriter(.., false)` overloads keep the old behaviour. `BigVersion.isCompatible` compares against
  `newest_readable_version_family`, which equals `current_version.charAt(0)` unless `me` is written. `Upgrader`
  computes one boolean per sstable.
* `MemtableParams`: the refusal text of a sharded memtable now names `DSE_5_1`.

**Where to look**
* `src/java/org/apache/cassandra/io/sstable/format/big/BigFormat.java` — `BigVersion.currentVersion()` and
  `newest_readable_version_family`: the written version is still chosen once, when the class loads. Is
  `DatabaseDescriptor.verifyDse51SSTableFormat` (called on the daemon, tool and client paths) the only safeguard
  against an early class load? Is it enough? It checks only when `sstableOutputMode.isDse51()`.
* `src/java/org/apache/cassandra/db/SerializationHeader.java` — `forSSTableVersion`, `writeDeletionTime` and
  `deletionTimeSerializedSize`: in a `me` sstable, a LIVE deletion time is written as
  `Integer.MAX_VALUE - (int) stats.minLocalDeletionTime`. Check that the size and write paths always agree, and that
  the row index and the partition writer see the same header (the patch states that `SSTableWriter.Builder` shares
  it).
* `SerializationHeader.Serializer.serialize/serializedSize` (`hasPre40TypeNames`, `writePre40Type`): these write the
  header types with `Dse51ColumnTypes.sstableTypeName`, which strips `FrozenType` from tuples and the partition-key
  suffix from `PartitionerDefinedOrder`. It is gated on `version.hasPre40Encoding() && isDse51SSTableOutput()`.
  Confirm that the string rewriting (`withoutFrozenTuples`, `withoutPartitionKeyTypes`) is correct for nested types.
* `src/java/org/apache/cassandra/io/compress/CompressedSequentialWriter.java` and `CompressionMetadata.Writer`: for
  `m*`, the compression info has no maximum compressed length, every chunk is compressed
  (`CompressionParams.withEveryChunkCompressed`, forced in `DataComponent`), and the ratio is computed as
  `chunkOffset - 4L * chunkCount`. Is `chunkCount` right after a `resetAndTruncate`?
* `src/java/org/apache/cassandra/utils/BloomFilterSerializer.java` — `serialize`: this always-on change needs review
  even for clusters with no DSE history. Is anything else serializing with the old-format instance and relying on the
  removed assertion?
* `src/java/org/apache/cassandra/db/compaction/Upgrader.java` — `RefusePast2038`: during a rewrite to `me` from an
  sstable with unsigned deletion times (`oa`), any time past 2038-01-19 throws. Check that the throw aborts the
  transaction cleanly and that no partial `me` sstable or transaction log is left. The patch says `sstableupgrade` then
  prints "Error upgrading" and exits 0.
* `src/java/org/apache/cassandra/utils/streamhist/TombstoneHistogram.java` — `Pre40HistogramSerializer`: it writes the
  constant 100 as the max bin size. Its `serializedSize` is inherited and has the same length.
* `src/java/org/apache/cassandra/schema/Dse51Compressors.java` — `withMinCompressRatio`, `sstablesOnDisk`,
  `verifyAtStartup`, `ignoredRefusal`: in the mode a table's `min_compress_ratio` is refused at start, DDL, schema
  apply and JMX (the `me` writer compresses every chunk), and at start, once the leftovers of unfinished transactions
  are removed, an sstable on disk of a table of the schema whose compression info names a compressor DSE 5.1 does not
  read, or an encryptor, refuses the start whatever the schema says (tables only: a view refuses the start earlier,
  P33) (symbolic links followed; an unreadable
  compression info or a directory that cannot be listed is a WARN). The property
  `cassandra.storage_compatibility_mode.ignore_dse51_compression` turns these start refusals into WARNs for the one
  start of the remedy, which stays in the mode (`ALTER` with `allow_ddl`, then `nodetool upgradesstables -a`). Is the
  scan's cost at start acceptable on a node with many sstables?
* `src/java/org/apache/cassandra/index/internal/CassandraIndex.java` — `getMetadataReloadTask`: in the mode, it calls
  `setLocalOverrides` on the index table's metadata with the base table's compression, on every base-table reload.
  Can a later schema reload of the index table drop or race with this override?

**Modified or deleted existing code**
* `BigFormat.java` — `BigVersion.current_version`: was `isBefore(5) ? "nb" : "oa"` and is now `currentVersion()`,
  which returns `me` for a storage mode before 4 or for DSE 5.1 output. History: 0e4c2f4befa (2023, CASSANDRA-19010)
  defaults to `nb` under a pre-5.0 storage mode. Invariant: the version is fixed at class load.
* `BigFormat.java` — `BigVersion.isCompatible`: the upper bound moves from `current_version.charAt(0)` to
  `newest_readable_version_family` (`o` while `me` is written). History: 24ebd24c791 (2023, CASSANDRA-18134).
  Invariant: no version newer than the written family is read. It is relaxed on purpose in the mode.
* `BigFormat.java` — `BigVersion` constructor: the local `nOrLater` becomes a field, for `hasPre40Encoding()`. This is
  mechanical.
* `BloomFilterSerializer.java` — `serialize`: the assertion `"Filter should not be serialized in old format"` is
  removed. History: b7e1e44a909 (2023, CASSANDRA-17056) moved it there. The old format has been read-only since
  d6cc5943250 (2018, CASSANDRA-9067). Invariant: no old-layout filter is ever written. It is deliberately broken
  here, in every mode.
* `OffHeapBitSet.java` — `serializeOldBfFormat`: the loop is rewritten and the method changes from
  `@VisibleForTesting` to `@Override`. History: d6cc5943250 (2018, CASSANDRA-9067), a test helper for the old format.
* `CompressionMetadata.java` — `Writer.writeHeader`: `out.writeInt(parameters.maxCompressedLength())` is now
  conditional. History: f97db26f8e9 (2015, CASSANDRA-10520) added the field with uncompressed chunks in `na`.
* `CompressedSequentialWriter.java` — `doPrepare`: `addCompressionRatio(chunkOffset, ..)` becomes `chunkOffset - 4 *
  chunkCount` for `m*`. History: dde2807e151 (2024, a CNDB merge) replaced the separately counted compressed size
  with `chunkOffset`, which includes the per-chunk checksums. The constructor body moves into a delegating
  constructor plus `writerOption`.
* `DataComponent.java` — `buildWriter`: the `final` is dropped, and an `m*` precondition plus
  `withEveryChunkCompressed` are added. History: a9a236c8683 (2026, CNDB-18110) added pluggable compression params
  selection.
* `SerializationHeader.java` — `writeDeletionTime(DeletionTime, DataOutputPlus)` and `deletionTimeSerializedSize`: a
  new LIVE branch for sstable headers. History: 0d581fa9366 (2026, CNDB-17045) writes a zero delta for LIVE because
  `Long.MAX_VALUE - min` overflows an int. That zero-delta invariant now holds for every sstable version except
  `m*`. The private `pre40LiveLocalDeletionTimeDelta(int)` was added by this series (P10).
* `SSTableWriter.java` — constructor: a new `checkState` that refuses a pending repair for `m*`. History: b7e1e44a909
  (2023, CASSANDRA-17056), which also has `Builder.setSerializationHeader`; it now also calls `forSSTableVersion`.
* `TombstoneHistogram.java` — `getSerializer`: a third branch. History: 1adbea5a068 (2022, CASSANDRA-14227)
  introduced the legacy versus unsigned-int serializers.
* `CellData.java` — `getVersionedMaxDeletiontionTime`: adds `|| isDse51SSTableOutput()`. History: introduced with
  1adbea5a068 (2022, CASSANDRA-14227), last touched by f70a65fa6bf (2025, CNDB-15669). Invariant: a pre-5.0 storage
  mode caps deletion times at 2038.
* `Upgrader.java` — `upgrade`: `writer.append(iter.next())` may now be wrapped in a `Transformation`. History:
  a991b64811f (2014, CASSANDRA-8099).
* `UnfilteredSerializer.java` — `checkPre40DeletionTime*`: these get an sstable-version variant and message. Added by
  this series (P10).
* `StorageCompatibilityMode.java` — `DSE_5_1` (added by P28 at major 4) becomes major 3, and `validateSstableFormat`
  refuses `bti` for it too. History: 70389abcf78 (2023, CASSANDRA-18569) refused bti under
  `CASSANDRA_4`; 60b2bdfd7bb (2026) renamed `CC_4` to `HCD_1`.
* `RepairMessageVerbHandler.java` — `doVerb` (PREPARE_MSG): the refusal of incremental repair is placed before
  `verifyCompactionsPendingThreshold` and uses the same `state.phase.fail` + `sendFailureResponse` pattern. History:
  9a66f14a014 (2021, STAR-881).
* `CassandraEntireSSTableStreamReader.java` — `read`: a refusal before the component manifest is read. History:
  47a12c52a31 (2018, CASSANDRA-14566), entire-sstable streaming. Imports reordered.
* `CassandraIndex.java` — `getMetadataReloadTask`: a mode-gated local override is set before the reload task.
  History: 0626be8667a (2015), the 2i API.
* `Dse51Compressors.java` — `refusal`/`statementRefusal` gain the `min_compress_ratio` list and the remedy no longer
  starts the node under `HCD_1` with `ignore_dse_peers` — added by this series (P28, P29, P31).
* `DatabaseDescriptor.java` (`applyInternodeCompatibilityMode`, `applyDse51SSTableOutput`, `announceDse51Mode`),
  `StartupChecks.java` (`checkDse6Artefacts`, `DSE_51_MODE_MAX_BIG_VERSION` tightened from `oa` to `me`, remedy
  texts), `StorageService.refuseSSTableRewriteWhileUpgrading` (now returns early in `DSE_5_1`),
  `AlterSchemaStatement.Dse51CompressorsCheck` (renamed `Dse51SSTableOutputCheck`), `DefaultSchemaUpdateHandler`,
  `CassandraDaemon.setup`: added by this series (P09, P15, P28, P29 and P31).

**Failure and rollback risks**
* Class-load ordering: if anything initialises `BigFormat` before the modes are applied, the node would write `nb`
  in the mode. `verifyDse51SSTableFormat` refuses rather than writes, but it only runs where `DatabaseDescriptor`
  calls it (daemon, tool, client init). A test harness or embedded user that loads the formats differently is
  covered only by that check.
* The patch states it does not refuse times past 2038 in the `me` writer itself. CASSANDRA-14092 overflowed times
  read from DSE 5.1 sstables are written back as read on flush, compaction, scrub and streaming. Only `Upgrader`
  refuses. As the commit says, `sstablescrub` and `sstablesplit` run with the node's configuration on an `oa` source
  are left open; a bulk load (`sstableloader`) into a node in the mode is refused by the guards of the upgrade (P15).
* `Dse51ColumnTypes.sstableTypeName` throws `IllegalStateException` while serializing a header. A flush or compaction
  of a table with a refused type fails there. Its disk/commit log consequences in a running node are not
  established. Start, DDL and schema-apply checks are meant to make this unreachable.
* Rollback: a node rolled back to DSE 5.1 keeps the `me` sstables written here. Whether DSE 5.1.51 reads them (wide
  partitions with row index blocks, LIVE complex deletions, geo/date-range types, uncompressed tables with
  `CRC.db`) is not tested. The commit leaves it to the lab.
* After the switch to `HCD_1` the node writes `nb` again. Incremental repair is refused while the storage mode is
  `DSE_5_1`. The remedy text says to rewrite `me` sstables with `upgradesstables` after the switch.
* In the mode every entire-sstable stream from a sender of this software is refused (`dse51Refusal`). Operations
  that stream with `stream_entire_sstables: true` on the sender fail until the sender changes it.
* `StorageService.refuseSSTableRewriteWhileUpgrading` returns early for `DSE_5_1`, so `upgradesstables` and
  `recompress_sstables` run during the mixed phase. That is safe only if every rewrite really writes `me`.

**Test integrity**
* Existing tests changed:
  - `SerializationsTest`, `BloomFilterTest` and `BloomFilterSerializerBench`: the test-only helper
    `serializeOldBfFormat` is removed and replaced by the production serializer. Assertions are unchanged, and the
    reference files they read (`test/data/serialization/3.0/...`) still apply.
  - `DseTransactionLogsTest`: the DSE 5.1 expectations move from `nb_` to `me_`, and the `RESTORE` case of the DSE 6
    mode now uses the trie `bb` version instead of big `nb`.
  - `Dse51StartupChecksTest`, `Dse51ModeConfigTest`, `Dse51ModeToolTest`, `Dse51ModeClientTest`, `Dse6GuardsTest`
    and `Dse51ModeSmokeTest`: expectations moved from `nb`/`oa` to `me`.
    `Dse6GuardsTest` no longer expects `upgradesstables` to be refused in `DSE_5_1` (the refusal counter changes
    accordingly).
  - `Instance.java` (dtest harness) mirrors the new `CassandraDaemon` start checks.
  - `Dse6ResourceIndexFillTest` (the DSE 5.1 case of P33): its nodes now run in `DSE_5_1` from their first start
    (`Dse51NewNodes`; the mode refuses the sstables a first start without it would write), the first ones checking
    only their own replica (`cassandra.storage_compatibility_mode.dse_restrictions_local_check_only`), and node 3
    with `AllowAllAuthorizer`. The assertions are unchanged.
  - `Dse51CompressorsStartupTest`: the node runs in `DSE_5_1` from its first start (`Dse51NewNodes`) instead of a
    first start under `HCD_1`, and the Zstd table is put into the schema directly (`addZstdTable`), since no statement
    in the mode can create it. The advice test follows the new remedy (one start in the mode with
    `cassandra.storage_compatibility_mode.ignore_dse51_compression`, `ALTER` with `allow_ddl`, `upgradesstables -a`)
    instead of a start under `HCD_1` with `ignore_dse_peers`, and also checks the WARN that names the sstables on disk,
    the sstables of a secondary index, and that every sstable stays big `me`. The announcement is now expected at each
    of two starts and reads "big me sstables, which DSE 5.1 reads". New case
    `aColumnTypeTheModeDoesNotWriteRefusesTheStartBeforeTheCompressor`.
  - `StorageCompatibilityModeTest`: `DSE_5_1` moves to the `CASSANDRA_4` case of the `validateSstableFormat` switch
    (`bti` refused); new `theDse51ModeIsBefore4And5`.
  - `Dse51CompressorsTest`: `refusal` and `statementRefusal` take a third list (tables with `min_compress_ratio`); the
    expected remedy becomes the start in the mode with `ignore_dse51_compression` (was a start under `HCD_1` with
    `ignore_dse_peers`); a stored LZ4 map with `min_compress_ratio` `NaN`, accepted before, is now named (stricter);
    the JMX, statement and schema-push texts gain "every chunk compressed" and `min_compress_ratio`. Five new tests.
  - `AuthConfigDse6Test.refusedInDse6ModeOnly`: one added line sets the storage mode `DSE_6_8`, which its `@Before`
    method already sets; no assertion changed.
  - No assertion was found weakened beyond these semantic changes.
* New tests:
  - `BigMeWriterTest.theSSTablesOfDse51AreWrittenAsDse51WroteThem` is the strongest proof. Five user sstables written
    by DSE 5.1.51 (fixtures from P27: the tables `t`, `wide`, `sasi_t`, `compact_dense` and `compact_static`; not the
    view `wide_by_v`) are rewritten from their rows with DSE's own header, host id and commit log
    intervals, then compared byte for byte for Data, CompressionInfo, Digest, Filter, Index, Summary and Statistics,
    and the TOC as a set.
  - Two caveats on that test. The compressed components are compared only when native LZ4 loads. The flush and
    compaction paths are not compared with DSE bytes, only checked for version, components and round trip.
  - LIVE complex deletion, wide-partition row index and `oa`-past-2038 refusal cases are round trips through this
    software or a test-side 32-bit reader. `CompressedSequentialWriterTest`, `MetadataSerializerTest` and
    `LegacySSTableTest` (an `me` round trip and rebuilt filters of `me`/`aa` without any mode) are also round trips.
  - `CassandraEntireSSTableStreamReaderDse51Test` and `RepairMessageVerbHandlerDse51Test` unit-test the refusals;
    `Dse51ColumnTypesTest` (new) tests the column types the mode writes.
* Not covered by any test in the patch:
  - A DSE 5.1.51 node reading what is written here.
  - The offline tools and partial-stream writers actually writing `me` (only the version is checked).
  - A two-node incremental repair refused by a node in the storage mode.
  - The `IllegalStateException` in `sstableTypeName` during a live flush.

**Suggested reviewer questions**
* Is it acceptable that the old-layout bloom filter write (`BloomFilterSerializer.serialize`) becomes reachable in
  every mode, and is `LegacySSTableTest` enough evidence that rebuilt filters of legacy `me` and trie `aa` sstables are
  now read back correctly?
* `SerializationHeader.forSSTableVersion` is applied in `SSTableWriter.Builder`. Are there writers that build their
  own header outside the builder (zero-copy streaming, `SSTableZeroCopyWriter`, CQLSSTableWriter) and would then write
  the zero-delta LIVE into a `me` file?
* Should the `me` writer itself refuse (or clamp) deletion times past the 2038 cap, rather than only `Upgrader`, given
  that DSE 5.1 is stated to read such a time wrapped?
* Is the `CassandraIndex.getMetadataReloadTask` local override safe against concurrent reloads of the index table, and
  is it reverted after the switch to `HCD_1` without a restart?
* `DSE_5_1` (major 4 from P28, major 3 here) makes every `isBefore(5)` rule apply. Was each of them (system table
  layouts, `PartitionerDefinedOrder`, CIDR/role tables) reviewed for DSE 5.1 rather than only for HCD 1?
* Rule R4 (arguable): `RepairMessageVerbHandler` refuses incremental repair in the storage mode, and its text says to
  rewrite the `me` sstables with `nodetool upgradesstables` after the switch to `HCD_1`. Could the node rewrite them
  itself after the switch (the existing `automatic_sstable_upgrade` setting, if it covers `me`, which is not
  established), rather than leave it as a manual step?
* Rule R8 (arguable): the refusal of a deletion time past the 2038 cap applies to `sstableupgrade` (`Upgrader`) only;
  `sstablescrub` and `sstablesplit`, run with the node's configuration, write `me` from the same input and are left
  open, and so are flush, compaction, scrub and streaming in the node, where the commit states a refusal in the writer
  would fail them. Should the offline tools refuse such a time too, or the commit's exception be stated for each of
  them?

## P38 — the writer of hints files version 1 (#2806)

**Rebuilt:** after the P15 review: the javadoc of `StorageCompatibilityMode.DSE_5_1` lists the bulk load among the
operations the guards of the mode refuse; no other change. After the P08 review: it also edits the javadoc of
`DseHintsConverter.dseHintsFiles`, where P29 now documents DSE 5.1's hints files: they are decoded at messaging version
11 with `storage_compatibility_mode: DSE_5_1`; no change in behaviour. After the P09 review: the `hints_compression`
start check sits in the DSE 5.1 branch of the derivation of the mode in
`DatabaseDescriptor.applyInternodeCompatibilityMode`, and the texts name the storage mode; the hints texts of the yaml
(the `hints_compression` note, the `DSE_5_1` entry and the paragraph of the mode) are now in
`conf/cassandra_latest.yaml` too; no change in behaviour. After the P19 review: no change of its own. After the end of
the upgrade moved to `UPGRADING`: one more commit: `Dse51ModeSmokeTest` ends the upgrade in `UPGRADING`;
`Dse51HintsWriterTest` reads the hints after the switch in `UPGRADING` and stores the same hint outside the mode in
`HCD_1`, `UPGRADING` and `NONE`. Test only. After materialized views were dropped from the upgrade (P07, P20 and P26
removed): its yaml paragraph of `DSE_5_1` takes P33's wording and wrapping, and the `ReadResponse` javadoc it edits no
longer names hidden cells; no change of its own.

**Tier:** 1 — it changes the hints write path: the on-disk hints version, the messaging version of buffered hints, the
refusal of hints before buffering, and the `StorageProxy` hint accounting at `ANY`.

**Size and shape:** 18 production files (~1,025 added / 73 removed lines), the two yaml files (+43/−23 lines of
comments), 13 test files (~2,065 added / 40 removed lines). Three new production files: `hints/Dse51Hints.java` (~195),
`hints/Dse51HintsCompression.java` (~130) and `tools/dsepreflight/Dse51HintsFileCheck.java` (~415, offline tool only).
The Tier 1 files are `HintsDescriptor`, `HintsBuffer`, `HintsBufferPool`, `HintsService`, `StorageProxy` and
`UnfilteredSerializer`. These can be skimmed: `ReadResponse`, `SerializationHeader` and `DseHintsConverter` (javadoc
only), and the comments in `BatchlogManager`, `HintVerbHandler` and `HintsDispatchExecutor`. `Dse51RollbackInspection`
and `Dse51HintsFileCheck` belong to the preflight tool (Tier 2).

**Gating:** `storage_compatibility_mode: DSE_5_1` (`StorageCompatibilityMode.current() == DSE_5_1`), which is the DSE
5.1 mode itself (no separate setting). The `hints_compression` start check runs on the node only, in the DSE 5.1 branch
of `applyInternodeCompatibilityMode`. The preflight file check runs only under `dsepreflight --rollback-check`. For a
cluster that never had DSE, these changes are always on:
* `HintsService.write` now delegates to `tryWrite`. Every hint write calls `Dse51Hints.refuse`, which returns `false`
  after one enum comparison outside the mode.
* `StorageProxy` hint submission branches on `tryWrite`'s result, which is always `true` outside the mode.
* `HintsBuffer` and `HintsBufferPool` serialize and size at `HintsDescriptor.currentWriteMessagingVersion()`, which
  equals `storageMessagingVersion()` outside the mode.
* `UnfilteredSerializer.serialize(RangeTombstoneMarker, ..)`: the inline marker checks are replaced by
  `checkPre40DeletionTimes(marker, version)`, and the refusal becomes `Pre40DeletionTimeException`, a subclass of
  `IllegalStateException` with the same text. This is reachable only at pre-4.0 messaging versions, so also in
  the DSE 6 mode.

**Where to look**
* `src/java/org/apache/cassandra/hints/HintsDescriptor.java` — `currentStorageVersion`,
  `currentWriteMessagingVersion` and `messagingVersion(int)`: in the mode, version-1 files are read at 11 instead of
  10. That includes DSE 5.1's own pre-upgrade hints files and any version-1 file present at start. The claim "a
  mutation has the same bytes at 10 and 11" is pinned on the DSE 5.1.51 capture. Is it true for every mutation shape
  (counters, range tombstones, static rows)?
* `src/java/org/apache/cassandra/hints/HintsService.java` — `tryWrite`: `Dse51Hints.refuse` runs before
  `catalog.maybeLoadStores`. In the mode, the hint is walked for deletion times and fully sized at 11, then sized
  again by `HintsBufferPool.write`. Check the hot-path cost, and check that `maxHintSize()`
  (`bufferSize / 2 - ENTRY_OVERHEAD_SIZE`) matches the `HintsBuffer.allocate` limit (`totalSize > capacity / 2`).
* `src/java/org/apache/cassandra/service/StorageProxy.java` — hint submission: a refused hint returns before
  `incrCreatedHints` and before the `ANY` handler is notified. Is a write at `ANY` timing out the right client-facing
  outcome, and is this consistent with the batchlog and `HintVerbHandler`, which ignore the result?
* `src/java/org/apache/cassandra/hints/Dse51Hints.java` — `pre40DeletionTimeRefusal`: does it walk exactly what
  `UnfilteredRowIteratorSerializer` checks (partition deletion, static row, rows, markers), so that no hint can still
  fail inside the buffer after being accepted?
* `src/java/org/apache/cassandra/hints/HintsDispatchExecutor.java` — `dispatchVersion`, unchanged code: files written
  at 11 go raw to a DSE 5.1 peer at 11, and are decoded and re-encoded for peers at 12. After the switch to `HCD_1` they
  are read at 10. Does the decode at 10/11 depend on `DseCompat` being enabled?
* `src/java/org/apache/cassandra/config/DatabaseDescriptor.java` — `checkDse51HintsCompression`: it refuses
  compressions DSE 5.1 cannot build. Do the rules in `Dse51HintsCompression` (short-name resolution, the LZ4 options
  and their ranges) match DSE 5.1.51?
* `src/java/org/apache/cassandra/tools/dsepreflight/Dse51HintsFileCheck.java` — `check`: a second, independent reader
  of the version-1 framing (compressed block header, entry CRCs). Its classification of damaged, unverified and
  truncated decides whether a rollback is blocked.

**Modified or deleted existing code**
* `HintsDescriptor.java` — `currentStorageVersion`: forces `VERSION_30` for `DSE_5_1`. History: e13420e2675 (2025,
  CNDB-16249) translated the storage messaging version to a hints version.
* `HintsDescriptor.java` — `messagingVersion(int)`, `case VERSION_30`: now mode-dependent (11 in `DSE_5_1`).
  History: 96d41f0e0e4 (2014, CASSANDRA-6230), the hints rewrite. Invariant: a file's messaging version depends only
  on its hints version. That no longer holds.
* `HintsBuffer.java` — `Allocation.write` — and `HintsBufferPool.java` — `write`: the serialize and size version
  becomes `currentWriteMessagingVersion()`. History: 54e1e1f8d38 (2025, CNDB-16249) introduced
  `storageMessagingVersion()` there. Invariant: the buffer version equals the version of the descriptor of the file
  it flushes to. The patch keeps both derived from the storage mode.
* `HintsService.java` — `write`: the body moves to `tryWrite`, and an empty target list now returns `true`. History:
  04f21a575a0 (2022, STAR-1525).
* `StorageProxy.java` — hint submission: `write` becomes `tryWrite` with an early return. History: 4f0ad22f122
  (2024, CASSANDRA-20014), creation-time based hint expiry.
* `HintsDispatchExecutor.java`: a comment only. History: ef5ec0fea12 (2025, CNDB-16307).
* `UnfilteredSerializer.java` — `serialize(RangeTombstoneMarker, ..)` and `checkPre40DeletionTime`: added by this
  series (P10) and refactored by P34. Now it throws `Pre40DeletionTimeException`.
* `Dse51RollbackInspection.java` — `checkHints`: added by this series (P37). A file named differently from its
  descriptor now blocks (`HINTS_DAMAGED`); before, it was accepted and attributed by descriptor.
* `BatchlogManager.java`, `HintVerbHandler.java`, `ReadResponse.java`, `SerializationHeader.java`,
  `StorageCompatibilityMode.java`, `DseHintsConverter.java`: comments and javadoc only.

**Failure and rollback risks**
* Silent data-path change in the mode: a refused hint is dropped for all targets. It is counted in `compatstatus` and
  logged at WARN at most once a minute per reason. For the batchlog, the batch is deleted all the same, so
  consistency relies on a later repair. Repair is refused in the mode, which the WARN acknowledges ("once the cluster
  runs one release").
* The mode-dependent `messagingVersion(VERSION_30)` is evaluated at read time. A file is read at 11 or 10 depending on
  the mode at that moment. This is safe only if the 10/11 byte identity holds for all content. The patch states it,
  and tests it on the fixture and on the shapes in `hintsOfEveryKindRoundTripThroughAFileOfTheMode`.
* Rollback: the compressed version-1 block layout is not compared with DSE 5.1.51 bytes (the commit says the capture
  holds no compressed file). The preflight check validates it only against this software's own reading of the
  format.
* Changing `hints_compression` across restarts in the mode is refused at start, not at runtime. The behaviour of
  existing compressed files written before the setting changed is not established.
* No start check of version-1 files after the switch to `HCD_1`. The commit says they are delivered there, read at 10,
  as `HintsServiceTest`/`Dse51HintsWriterTest` pin.

**Test integrity**
* Existing tests changed:
  - `DseHintsFileTest`: `messagingVersion()` expectations become mode-dependent (11 in `DSE_5_1`), a change of
    meaning, not a weakening.
  - `V11SerializationAuditTest`: the variable `dse6` is renamed `reader32`, the messages name the mode's release,
    and the LIVE-deletion audit also runs in `DSE_5_1`. Assertions are kept.
  - `Dse51RollbackInspectionTest`: a file named after another host now expects `HINTS_DAMAGED` instead of being
    accepted (stricter), and a correctly named copy is attributed as before.
* New tests:
  - `Dse51HintsWriterTest.theHintsDse51WroteDecodeAndEncodeAgainAtElevenAndTenByteForByte` decodes the records of
    the real DSE 5.1.51 hints capture and re-encodes them byte for byte at 11 and at 10. This is real-reference
    evidence for the codec.
  - `aFileWrittenInTheModeIsTheFileDse51Reads` compares the descriptor with bytes from a test-side writer
    (`DseFixtures.writeDse51HintsFile`), which the test states equals the capture. The records are compared with this
    software's own serialization at 11 (a round trip). The companions are checked against the layout the patch
    attributes to DSE.
  - The compressed-file, past-2038, oversize-hint, log-throttle and LIVE-complex-deletion cases are round trips or
    use a test-side 32-bit reader.
  - `Dse51HintsFileCheck` is exercised on files written by the same code under test.
  - `Dse51ModeSmokeTest` (in-JVM) adds the mode's hints path.
* Not covered by any test in the patch (as the commit states):
  - A DSE 5.1.51 node reading or delivering the files.
  - Compressed block bytes against DSE's.
  - The rotation of a file at its size limit.
  - A trace row's hint.
  - The I/O-error and `LinkageError` catch in the rollback inspection.

**Suggested reviewer questions**
* Should `HintsDescriptor.messagingVersion` stay a pure function of the hints version (reading at 10 always, given the
  identical bytes) instead of depending on the current storage mode at read time?
* Is dropping a hint for every target (instead of failing the write) the right behaviour for `StorageProxy` at
  consistency levels other than `ANY`? The coordinator then treats the replica as neither written nor hinted.
* Given that repair is refused in the mode, how does an operator recover data from refused hints before the
  switch to `HCD_1`, and is the WARN rate limit (once a minute per reason) enough to notice it?
* Is `Pre40DeletionTimeException` caught anywhere that previously matched on `IllegalStateException` text, in the
  DSE 6 path too?

## Group notes (P34, P38)
* Ordering: P38 builds on P34. It uses `StorageCompatibilityMode.DSE_5_1`, the derivation of the DSE 5.1 mode from the
  storage mode (`InternodeCompatibilityMode.of`, in `DatabaseDescriptor.applyInternodeCompatibilityMode`), and P34's
  refactor of `UnfilteredSerializer.checkPre40DeletionTimes`. P38 replaces P34's `IllegalStateException` with
  `Pre40DeletionTimeException`. P34's `Upgrader.RefusePast2038` and P38's `Dse51Hints` now share that walk.
* Both rely on the pre-4.0 LIVE deletion-time delta from P10 (`SerializationHeader.pre40LiveLocalDeletionTimeDelta`),
  which they extend from messages to `me` sstables (P34) and to version-1 hints (P38). They also rely on the
  `CellData` 2038 cap, which P34 extends to tools and clients.
* Asymmetric 2038 policy, best read together: P34's `me` writer writes back past-cap times read from DSE sstables
  (CASSANDRA-14092 data) and refuses them only in `sstableupgrade`. P38 refuses any hint holding such a time.
* Evidence of readability by the old product: neither patch runs a DSE 5.1.51 binary. P34 has byte-for-byte
  comparison against six real DSE 5.1.51 sstables, rewritten from their rows with DSE's header, with native LZ4
  required for the compressed components. P38 has byte-for-byte re-encoding of the real DSE 5.1.51 hints records.
  Everything else (flush/compaction output, LIVE complex deletions, row index blocks, compressed hints blocks) is a
  round trip through this software or a test-side reader.
* Both patches extend files added earlier in the DSE 5.1 series: `StartupChecks` DSE 5.1 checks (P29),
  `Dse51Compressors` (P28), `AlterSchemaStatement`/`DefaultSchemaUpdateHandler` refusals (P31) and
  `Dse51RollbackInspection` (P37). Review them against those patches' invariants.
