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

# Group E — the storage compatibility mode and the SAI on-disk format

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P09 — the DSE 6 mode from `storage_compatibility_mode`, and the SAI on-disk version it selects (#2743)

**Review state:** changes requested in review (2026-12-02); the answer is three more commits, and this brief describes
the patch with them. The first version pinned the SAI on-disk version with `-Dcassandra.sai.latest.version` in
`jvm-server.options`, checked at startup against the DSE release (`Dse6SaiVersionPin`). Now `storage_compatibility_mode`
gains `DSE_6_8` and `DSE_6_9`, which alone turn the DSE 6 mode on and select the SAI version; the setting
`internode_compatibility_mode` (added by P02, merged) is removed, and so is the pin with its check. After the end of the
upgrade moved to `UPGRADING`: unchanged; P42 rewords its texts that named `HCD_1` as the mode to switch to (the yaml
paragraph of the DSE 6 mode, the DSE 6 upgrade marker).

**Tier:** 1 — it changes the configuration loading of every node (the derivation of the mode in
`DatabaseDescriptor.applyInternodeCompatibilityMode`, the removal of a yaml key and a `Config` field of a merged patch)
and the default SAI version selector, `Version.Selector.DEFAULT`, which every SAI flush, compaction, index build and
query plan consults in every mode. It decides which SAI on-disk version every index file written in the mode carries,
which is what a rollback to DSE pays for if it is wrong.

**Size and shape:** 43 files, +732/−440 against the feature branch: production 21 files (+281/−205),
`conf/cassandra.yaml` and `conf/cassandra_latest.yaml` (38 lines each, comments), tests 20 files (+413/−197). Four
commits: the first adds the pin (`Dse6SaiVersionPin`, its startup check, an MBean attribute, a `compatstatus` line), the
second replaces it by the storage modes, the third removes `internode_compatibility_mode`, the fourth renames the
properties of the mode. The pin's files are gone at the head (`Dse6SaiVersionPin` and its test are not in the diff). Two
commit messages are superseded by a later commit: the second names `getSaiStorageCompatibilityMode()` (now
`getConfiguredStorageCompatibilityMode()`), the third says the properties `cassandra.internode_compatibility_mode.*`
keep their names (the fourth renames them `cassandra.storage_compatibility_mode.*`); the second also says that
`internode_compatibility_mode: DSE_6` requires a DSE 6 storage mode and the reverse, which the third removes. The fourth
has no "Tested" line. New test `Dse6StorageModeVersionTest`; `StorageCompatibilityModeTest` extended. The renamed texts
in `StartupChecks`, `DsePeersRecord`, `DseUpgradeMarker`, `Dse6UpgradeNodesPersistence`, `CC4NodesFileReader`,
`DseCompat`, `MetadataCollector`, `MemtableParams`, `DseTransactionLogs`, `DseNodeWorkloads` and `Nodes`, the constant
renames in `CassandraRelevantProperties`, and the yaml comments, can be skimmed.

**Gating:** `StorageCompatibilityMode.isDse6()` (`DSE_6_8` or `DSE_6_9`). On the node it sets the internal
`InternodeCompatibilityMode.DSE_6`, read through `DatabaseDescriptor.isDse6CompatibilityMode()`; for the node, offline
tools and clients it sets `isDse6SSTableOutput()`. The test-only `DatabaseDescriptor.setInternodeCompatibilityMode`
still sets the mode without the storage mode (the SAI version then stays the default). For a cluster that never had DSE:
`Version.Selector.DEFAULT` reads `getConfiguredStorageCompatibilityMode()` at each call and returns `DEFAULT_VERSION` as
before; `nodetool compatstatus` (P02) prints "Storage compatibility mode" first and no "Internode compatibility mode"
line, its "DSE 6 peers on record" line names `storage_compatibility_mode <mode>` in its parenthesis, a server without
the attributes is reported on a "Storage compatibility mode" line, and its description names the storage mode only; the
MBean attribute `InternodeCompatibilityMode` (P02) is gone; the refusal of a sharded memtable in `MemtableParams` names
`DSE_6_8` and `DSE_6_9` among the modes (text only); a `cassandra.yaml` holding `internode_compatibility_mode`, a key of
P02, is refused at startup ("Invalid yaml. Please remove properties [internode_compatibility_mode] from your
cassandra.yaml"); `-Dcassandra.internode_compatibility_mode` is no longer read, nor are
`cassandra.internode_compatibility_mode.*` (renamed `cassandra.storage_compatibility_mode.*`).

**Where to look**
* `src/java/org/apache/cassandra/config/DatabaseDescriptor.java` — `applyInternodeCompatibilityMode`: the mode is
  derived from the storage mode (`storageCompatibilityMode` on the node; `conf.storage_compatibility_mode` for tools and
  clients, whose effective storage mode stock code forces to `NONE` in `applyCompatibilityMode`). Confirm that no path
  sets the mode from anything else, and that the refusals of the mode (sstable format, compression selector,
  `flush_compression`, trie version, `paxos_variant`) still run before the sstable formats load.
* `DatabaseDescriptor.getConfiguredStorageCompatibilityMode` — the configured mode for tools and clients, the effective
  one on the node. Without it an offline tool (`sstablescrub`, `sstableupgrade`) would write the default SAI version
  (the rest of the on-disk half comes from `applyInternodeCompatibilityMode`, which reads `conf` itself). Its callers:
  `Version.Selector.DEFAULT` and the message of the trie-version refusal of `verifyDse6SSTableFormat`.
* `DatabaseDescriptor.applyCompatibilityMode` and `clientStorageCompatibilityMode` — a client that reads no yaml takes
  the mode from the new property `cassandra.client.storage_compatibility_mode`, which overwrites the storage mode of the
  `Config` it was given; any value but `DSE_6_8`/`DSE_6_9` fails the client initialisation. Is a refusal of `HCD_1` or
  `NONE` there right, rather than accepting them as "no DSE output"? A refused value leaves the client marked
  initialised: a second `clientInitialization` returns without the DSE output.
* `src/java/org/apache/cassandra/index/sai/disk/format/Version.java` — `Selector.DEFAULT`: `aa` for `DSE_6_8`, `ca` for
  `DSE_6_9`, else `DEFAULT_VERSION`; a selector class (`cassandra.sai.version.selector.class`) still wins, and
  `cassandra.sai.latest.version` is ignored in the mode. `Version.current` is also read per query (`Plan` ANN sort
  costs, `StorageAttachedIndexQueryPlan`, `Ordering`) and at `CREATE INDEX` (`StorageAttachedIndex`: a vector index
  needs `ca` or later, so it is refused in `DSE_6_8`, and the message tells the operator to set `-DSAI_CURRENT_VERSION`,
  the enum constant name rather than the key `cassandra.sai.latest.version`, which the mode ignores in any case):
  confirm those effects are wanted in the mode, as they were with the pin.
* `src/java/org/apache/cassandra/utils/StorageCompatibilityMode.java` — `DSE_6_8(4)` and `DSE_6_9(4)` inserted between
  `HCD_1` and `UPGRADING`: every stock rule keyed on the major (`isBefore(5)`, `major >= 5`, `MemtableParams`, the
  schema and system keyspace layouts) treats them as `HCD_1`. Of the rules keyed on a named value,
  `storageMessagingVersion` names `HCD_1` and gains the two cases (`VERSION_40`), `validateSstableFormat` names
  `CASSANDRA_4` and `disabled()` names `NONE`.
* `src/java/org/apache/cassandra/tools/nodetool/CompatStatus.java` — the DSE 6 branch is now chosen from the storage
  mode string; the "server too old" fallback keys on `getStorageCompatibilityMode`, also added by P02.

**Modified or deleted existing code**
* `Version.Selector.DEFAULT` — a constant lambda became a switch on the storage mode — History: the per-keyspace
  `Selector` came with 6726c0ec1ea (2025, CNDB-15667, whose message describes another change); `DEFAULT_VERSION` is
  still parsed once from `cassandra.sai.latest.version`. The selector is now evaluated on every call, with a few static
  reads; `Version` now imports `DatabaseDescriptor`.
* `StorageCompatibilityMode` — two constants and `isDse6()` — History: `HCD_1` comes from 60b2bdfd7bb (2026, the rename
  of `CC_4`), `storageMessagingVersion` from 54e1e1f8d38 (2025, CNDB-16249). Inserting constants changes the ordinals;
  nothing found persists or compares them.
* `DatabaseDescriptor.applyCompatibilityMode` — gains the client branch; the line forcing `NONE` for tools and clients
  is stock (d422eb1f353, 2023, "Fix storage_compatibility_mode for streaming") and unchanged.
* Removed code of merged patches (P02): the `Config` field `internode_compatibility_mode`, the property
  `cassandra.internode_compatibility_mode` and its parsing (`requestedInternodeCompatibilityMode`), the refusal
  "internode_compatibility_mode DSE_6 requires storage_compatibility_mode HCD_1",
  `MessagingServiceMBean.getInternodeCompatibilityMode` with its `NodeProbe` method, and the `CompatStatus` line
  "Internode compatibility mode".

**Failure and rollback risks**
* Nothing checks `DSE_6_8`/`DSE_6_9` against the DSE release the node or its peers ran (stored in `nodes/local` and
  `system.local`/`system.peers`), on purpose. `DSE_6_9` on a DSE 6.8 cluster writes `ca` index files, a version DSE 6.8
  does not write; the operator documents of P39 state that DSE is then expected to rebuild at startup the index files
  it does not read (observed for the default version, not run for `ca` on DSE 6.8). What `DSE_6_8` on a DSE 6.9 cluster
  costs is not established. The preflight tool prints the value of the release ("storage_compatibility_mode to set",
  P22).
* Nothing checks a `cassandra.sai.latest.version` or a selector class against the mode, on purpose: a selector class
  wins in the mode. A `-Dcassandra.sai.latest.version` left in `jvm-server.options` from an earlier procedure is
  ignored in the mode and applies again after the switch to `HCD_1`.
* The removed daemon property `-Dcassandra.internode_compatibility_mode=DSE_6` is silently ignored: a node started
  with it and `storage_compatibility_mode: HCD_1` runs outside the mode. On a node that already ran in the mode the
  upgrade marker refuses that start (`checkDsePeersWithoutFlag`); on a first start it does not.
* The old properties `cassandra.internode_compatibility_mode.*` are silently ignored: a leftover `.dse_version=none`
  falls back to the default `6.8.1`, and a leftover `.ignore_dse_peers=true` no longer lifts the refusal of a start
  outside the mode.
* A yaml of an earlier build of the series that still holds `internode_compatibility_mode` refuses the start; the
  message names the key.
* The SAI version of a tool or a client comes from a different source than the node's (its own `cassandra.yaml`, the
  client property): a tool run with a yaml other than the node's writes the version of that yaml.

**Test integrity**
* Existing tests changed: `InternodeCompatibilityModeTest` loses the pairing, property and `emptyYamlValue` tests and
  gains `modeIsDerivedFromTheStorageMode` (every storage mode), `removedYamlKeyIsRefused` and
  `clientPropertyAcceptsTheDse6StorageModesOnly`; the tool and client tests assert the SAI version of the configured
  mode (`Version.current` is `aa`, `ca` or the default as the tool's `Config` changes) with the effective storage mode
  `NONE`; `Dse6ModeSmokeTest` runs in `DSE_6_8`, creates an SAI index and asserts its files are named as `aa` writes
  them, and `nonDseStorageModeIsUnchanged` asserts the default version in `HCD_1`; `CompatStatusTest`,
  `Dse6StartupChecksTest` (which now sets the storage mode in its setup), `Dse6TrieVersionInitialisedEarlyTest`,
  `Dse6StartupRefusalTest`, `DsePeersRecordTest`, `DseCompatTest`, `DseTransactionLogsTest`,
  `MetadataCollectorDse6Test`, `CC4NodesFileReaderDseTest`, `Dse6UpgradeNodesPersistenceTest` and the fixtures
  `test/data/dse-compat/README.md` follow the texts; `CommitLogDescriptorTest`, `HintsDescriptorTest`,
  `MemtableParamsTest` and `StorageCompatibilityModeTest` add the two modes to their switches. No assertion weakened
  beyond the removed behaviour.
* New: `Dse6StorageModeVersionTest` checks the selector for every storage mode, that a selector set by a test wins, that
  `Selector.fromProperty()` returns a configured class (stock behaviour, not through `Version.current`), and that a
  flush writes `aa` and `ca` index files. It sets the storage mode with the test setter, not the whole mode (no trie
  `bb`, no numeric generations).
* Not covered: a node started from a yaml with `DSE_6_9` (the in-JVM test uses `DSE_6_8`); a client actually writing
  SAI files through `CQLSSTableWriter`, or an offline tool writing SAI files (the tool test asserts `Version.current`
  only); a start with the removed daemon property.

**Suggested reviewer questions**
* Should a mismatch between `DSE_6_8`/`DSE_6_9` and the DSE release recorded in `nodes/local` at least log a WARN at
  startup, given that the wrong value writes index files the other release rebuilds or cannot read?
* Should the removed property `cassandra.internode_compatibility_mode` be refused when it is set, as the removed yaml
  key is, rather than ignored?
* The internal names keep the old setting (`InternodeCompatibilityMode`, `getInternodeCompatibilityMode`,
  `checkDsePeersWithoutFlag`, `InternodeCompatibilityModeTest` and test methods with "Flag"): rename them now, before
  later patches add more callers, or leave them?
* Is `getConfiguredStorageCompatibilityMode()`, which tells the effective mode on the node and the configured one in
  tools and clients, a name that keeps later callers from using it where the effective mode is meant?

## P40 — SAI on-disk format of DSE 6.8 and 6.9, read and written (tests) (#2817)

**Rebuilt:** after the P09 review: the test no longer uses `Dse6SaiVersionPin`; it takes the version of each DSE release
from `Version.Selector.DEFAULT` with the storage mode `DSE_6_8` or `DSE_6_9` set, and its javadocs and names say "the
version of the DSE release" and "the default version" instead of "the pin" (~19 more lines; `UNPINNED` becomes
`DEFAULT_SAI_VERSION`, and the commit message follows). After the P19 review: no change of its own. After the end of the
upgrade moved to `UPGRADING`: no change of its own. After materialized views were dropped from the upgrade (P07, P20 and
P26 removed): no change of its own.

**Tier:** 3 — test-only: one new unit test class, one javadoc line in a test fixture helper and a correction of the
fixture README; no production file changed.

**Size and shape:** test: `test/unit/org/apache/cassandra/index/sai/disk/format/DseSaiFormatCompatibilityTest.java`
(~1339 lines, new); `test/unit/org/apache/cassandra/dsecompat/DseFixtures.java` (javadoc, 3 lines);
`test/data/dse-compat/README.md` (~15 lines). No new binary fixtures: it reuses the DSE 6.8.65 and 6.9.26 `t`
sstable sets.

**Gating:** none at runtime. Nothing changes for a cluster that never had DSE.

**Test integrity**
* Existing tests changed: none. The README edit corrects a documented fact: the 6.9.26 fixture set holds different
  values from the 6.8.65 one (`WHERE v = 'val50'` is (24, ck2) there, not (25, ck2)); existing tests that assert
  (25, ck2) use the 6.8.65 set.
* New tests (real files): DSE-written index files are placed in a table directory and opened as at node start; the test
  asserts they are served without an index build (counted by a Byteman-style `Injections.Counter` on
  `CompactionManager.submitIndexBuild`, which only counts), at the version of the DSE release and at the default
  version; a corrupted `TokenValues` component triggers a rebuild at DSE's version; at the version of the release, a
  flush of the same rows is compared with DSE's files component by component (some byte for byte, the others by decoded
  header, footer, metadata and postings). Two known divergences are asserted as such: an `aa` flush posts one row per
  partition (DSE one per row), and DSE's `ca` files keep a posting for a cell deleted after indexing.
* Boundaries replaced: the node does not run in the DSE 6 mode; the version is set with `SAIUtil.setCurrentVersion`,
  which swaps `Version.SELECTOR` by reflection, not through the storage mode; sstables flushed here keep the test
  configuration's identifiers. The class javadoc states that whether DSE reads the files this tree writes needs a DSE
  binary and is not tested.
* Not covered: DSE reading files written by this tree (the rollback case P09 exists for). The storage-mode-to-selector
  path is covered by P09's `Dse6StorageModeVersionTest` (a flush in each DSE 6 storage mode) and in-JVM
  `Dse6ModeSmokeTest` (`DSE_6_8` only).

**Suggested reviewer questions**
* Is the `aa` divergence (one posting per partition, at its last row, where DSE posts every row) safe for DSE 6.8
  after a rollback, i.e. does DSE 6.8 read an `aa` posting as a partition and filter its rows, as this tree does?
* The tests assert that a rebuild of the index of a DSE sstable, even at the default version, writes DSE's version
  again: which production code makes a rebuild keep the existing version, and is that behaviour intended or incidental?

## P41 — storage_compatibility_mode UPGRADING keeps the 2038 limit of deletion times

**Review state:** not opened for review yet. Not DSE code: a change of the stock storage mode `UPGRADING` that the end
of the upgrade from DSE relies on (README, section 7, "The end of the upgrade").

**Tier:** 1 — it changes, for every cluster, the largest deletion or expiration time a node in `UPGRADING` gives to the
cells it creates: a TTL past 2038 that such a node accepted is now refused or capped until the node runs `NONE`.

**Size and shape:** one commit, 12 files, +315/−39. Production: `CellData` (+9/−11: the method and its javadoc, one
import dropped), `StorageCompatibilityMode` (javadoc of `UPGRADING`, 2 lines); `NEWS.txt`, `CASSANDRA-14092.txt` and the
two yaml files (texts of the upgrade steps and of the extended TTL). Tests: `ExpirationDateOverflowHandlingTest` (new,
~124 lines), in-JVM `UpgradingModeExpirationLimitTest` (new, ~128 lines), `TTLTest` (one assumption), the upstream
upgrade dtests `MixedModeTTLOverflow{After,During}UpgradeTest` and their base. The texts can be skimmed.

**Gating:** `StorageCompatibilityMode.disabled()` (`NONE`): 2106 with it, 2038 in every other mode. That is the change
for a cluster that never ran DSE: in `UPGRADING` the limit was 2106 once the cluster's minimum messaging version
supported the extended times, which in this code base is always, since every node of this version speaks the same
messaging version whatever its storage mode. Every TTL a node creates goes through this method
(`ExpirationDateOverflowHandling.maybeApplyExpirationDateOverflowPolicy`, called by `Attributes` for the request TTL
and the table default, and `computeLocalExpirationTime` for cells and liveness info), so a TTL past 2038 through an
`UPGRADING` coordinator gets what an `HCD_1` coordinator gives it: refused with "exceeds maximum supported expiration
date" (`expiration_date_overflow_policy` `REJECT`, the default) or capped (`CAP`, `CAP_NOWARN`). Data already written
with a later time is read as before. Offline tools and clients run as `NONE`
(`DatabaseDescriptor.applyCompatibilityMode`) and are not capped.

**Where to look**
* `CellData.getVersionedMaxDeletiontionTime` — the whole change. Check that no other producer of a deletion or
  expiration time derives its limit from the mode or the messaging version (the other uses of
  `supportsExtendedDeletionTime` serialize per peer version and are unchanged).
* `UpgradingModeExpirationLimitTest` — two nodes: an `HCD_1` node next to one restarted in `UPGRADING` (the TTL refused
  through both coordinators with the same text, capped with `CAP`, the `HCD_1` node replaying its commit log without
  failure), then a `NONE` node next to an `UPGRADING` one (a `MAX_TTL` write through the `NONE` node survives the
  `UPGRADING` replica's commit log replay, flush and compaction; the same write through the `UPGRADING` node is
  refused). It fails without the change.

**Modified or deleted existing code**
* `CellData.getVersionedMaxDeletiontionTime` — History: added by 1adbea5a068 (2022, CASSANDRA-14227, "Extend maximum
  expiration date"): 2106 when the mode is disabled, otherwise when `minClusterVersion` is at least the 5.0 messaging
  version; bd5563a455a (2026, CNDB-17831, "Use 2038 max deletion time in HCD_1") added the 2038 shortcut for the modes
  before 5; f70a65fa6bf (2025, CNDB-15669) moved it into `CellData`. Why: in Apache Cassandra the messaging version of
  a node in `CASSANDRA_4` is 4.0's, so `minClusterVersion` held `UPGRADING` back until every node ran 5.0's; in this
  code base it never does. The `minClusterVersion` branch is gone; the method keeps its name.
* `TTLTest.testImprovedMaxTTL` — now runs only in `NONE` (it assumed "not before 5"); with the default test mode it is
  skipped.

**Failure and rollback risks**
* Applications that write TTLs longer than about 11.1 years, or tables whose `default_time_to_live` is that long, see
  their writes refused (or capped) while the cluster is in `UPGRADING`, where they succeeded before. `NEWS.txt` has an
  Upgrading entry for it.
* During the rolling restart from `UPGRADING` to `NONE` the answer depends on the coordinator: accepted through a node
  already in `NONE`, refused or capped through one still in `UPGRADING`.
* Nothing on disk changes: no rollback concern of its own.

**Test integrity**
* New tests: the limit per mode for every enum value; `REJECT` and `CAP` in `HCD_1` and `UPGRADING` against `NONE`; in
  `NONE`, `computeLocalExpirationTime(now, MAX_TTL)` is `now + MAX_TTL`; the in-JVM test above.
* Not run: `MixedModeTTLOverflow{After,During}UpgradeTest` (they need dtest jars of an older version); they now expect
  2038 with both nodes in `UPGRADING` and check the mixed `NONE`/`UPGRADING` step per coordinator.
* Not covered: a long TTL through a coordinator in a DSE mode next to one in `UPGRADING` (the upgrade's own tests do
  not write long TTLs).

**Suggested reviewer questions**
* Is the loss of the Apache Cassandra semantics (2106 once every node is in `UPGRADING`) acceptable for every user of
  this code base that runs `UPGRADING` for a long time?
* In `NONE` a node accepts TTLs up to 2106 and writes trie sstables of version `cc` by default, whose statistics keep a
  32-bit maximum local deletion time (`BtiFormat`: unsigned deletion times from `da`; `StatsMetadata` writes the
  minimum of the time and `Integer.MAX_VALUE - 1`): after 2038, can `CompactionController.getFullyExpiredSSTables` drop
  such an sstable with live data in it? Not changed by this patch.

## P42 — the switch to UPGRADING in the texts of the storage mode, hints and codec patches

**Review state:** not opened for review yet; requires P41 merged first.

**Tier:** 3 — texts and tests only: the yaml comments and the DSE 6 upgrade marker of P09, the WARN of hints not
acknowledged by a DSE 6 node of P08 (`HintsDispatcher`), the refusal of a read the dialect cannot carry of P10
(`DseReadGuard`). They named `HCD_1` as the mode to switch to at the end of the upgrade; they now name `UPGRADING`
(instructions name `UPGRADING` alone, state texts keep "(or a later mode)").

**Size and shape:** one commit on P10, 9 files, +33/−21: production 14 lines (texts), tests 40 lines
(`Dse6StartupChecksTest`, `DseHintsAcknowledgementTest`, `Dse6ReadGuardTest`, `InternodeCompatibilityModeToolTest`).

**Gating:** the texts are printed in the DSE 6 mode only, or written in the marker at the first start in it; the yaml
changes are comments. Nothing changes for a cluster that never ran DSE.

**Test integrity**
* `Dse6StartupChecksTest` runs its node outside the mode in `UPGRADING`, where it used `HCD_1` (the refusal texts
  print the node's own mode); `InternodeCompatibilityModeToolTest` checks every storage mode outside the DSE modes,
  where it checked `HCD_1` only. The other two tests assert the new texts.

**Suggested reviewer questions**
* A marker written by a node before this change keeps its old last sentence ("… storage_compatibility_mode: HCD_1 (or
  a later mode)"): acceptable, since it is written once, at the first start in the mode?

## P43 — the DSE fixtures README: materialized views are not supported

**Review state:** not opened for review yet.

**Tier:** 3 — documentation of test fixtures only: `test/data/dse-compat/README.md`, on the feature branch since P01,
described DSE's hidden view columns and the tests that read them, which the series no longer has. It now
says that the upgrade from DSE does not support materialized views and that the view files among the fixtures record
what DSE writes for one.

**Size and shape:** one commit on the feature branch, 1 file, +3/−5. No code, no test.

**Gating:** none; nothing changes for any cluster.

**Suggested reviewer questions**
* Should the view files of the fixtures be deleted rather than described, now that no test reads their hidden
  columns?

## Group notes
* P40 tests what P09 relies on (that `aa`/`ca` written by this tree match DSE's files), but through a different
  mechanism (reflective selector) than P09's production path (the storage mode read by `Version.Selector.DEFAULT`).
  The end-to-end path "a node in the DSE 6 mode flushes an SAI index" is covered by P09's in-JVM `Dse6ModeSmokeTest`
  for `DSE_6_8` only; for `DSE_6_9`, by P09's unit test with the storage mode set by the test setter.
* P40 takes its expected versions from `Version.Selector.DEFAULT` (P09), but also asserts that the index of each DSE
  sstable, loaded from DSE's own files, carries that version (`readsDseIndexWithoutRebuild`, used by every read test):
  the fixture file names (`SAI_…` for 6.8.65, `SAI+ca+…` for 6.9.26) are the independent anchor, so a wrong mapping in
  P09 fails P40.
* P41 is on the feature branch and changes no DSE code; P42 sits on P10 and must merge after P41, since its texts
  send the operator to `UPGRADING`, which is safe only with P41.
* P09 is on the feature branch; P40 sits on the series preview branch, far above it; the in-JVM harness of P13 starts
  the upgraded nodes with `storage_compatibility_mode: DSE_6_8`; none of the mixed-cluster tests creates an SAI index,
  and no in-JVM test runs `DSE_6_9`.
