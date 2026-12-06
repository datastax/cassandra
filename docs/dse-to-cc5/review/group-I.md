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

**Tier:** 3 — test data and test helpers only; no production path changed. **Without DSE:** no — nothing outside
`test/` changes but a RAT exclusion.
**Size:** production +0 / −0 lines (`src/java`, `tools/dsepreflight/src`), tests +11,236 / −4; 316 files.
**Base:** P25.

**What it does**
* About 310 files written by real DSE 5.1.51 nodes under `test/data/dse-compat/**/dse-5.1.51*`: big `me` sstables of
  `system.local`/`system.peers` (flushed and compacted, a Cassandra-only node and a Search/Graph node), `system_schema`,
  `system_auth.role_permissions`, `system.batches`, `system.paxos` and a user keyspace; commit log segments (one set
  from a node killed without a drain); a version 1 hints file; transaction logs; gossip, handshake and message captures;
  `cassandra.yaml`/`dse.yaml`/`jvm.options`.
* `test/data/dse-compat/README.md` gains a DSE 5.1.51 section with the provenance of each file and the edits made.
* `Dse51Fixtures` (new), reached by `DseFixtures.dse51()`; `.build/build-rat.xml` excludes `*_txn_*.log`.

**Tests**
* `DseFixturesTest.dse51*` (12 methods) check that the files are what the README says (complete big `me` sets,
  versions, message framing, transaction log checksums); they test the fixtures, not product code.
* `system_auth.roles` is left out (password hashes). On this patch alone
  `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` fails on the version 6 segments; P28 fixes it.

**Questions**
* Are the edits the README names (paths cut in `running/` configuration files and dumps) the only ones, and is no
  edited file used as input of a production read test later in the series?

## P28 — the DSE_5_1 mode (#2782)

**Tier:** 2 — a new value of `storage_compatibility_mode` whose effects are refused starts and settings; the DSE 6
configuration code it parameterises must keep its DSE 6 behaviour. **Without DSE:** minor — the refusal of the client
property now lists `DSE_5_1`.
**Size:** production +232 / −72 lines (`src/java`, `tools/dsepreflight/src`), tests +945 / −9; 26 files.
**Base:** P27.

**What it does**
* `StorageCompatibilityMode.DSE_5_1(4)` (the formats of `HCD_1`, messaging version 4.0 at this patch), `isDse51()`,
  `isDse()`; `DseCompat.isDse51()` for the node.
* `DseCompatibilityConfig.apply` → `applyDse51SSTableOutput`: requires `sstable.selected_format: big` (a client gets
  it forced, with an INFO), `paxos_variant: v1`, flush compression `fast` or `table`, the default compression selector;
  forces numeric generations. The node still writes big `nb` (tools `oa`), which DSE 5.1 does not read.
* `Dse51Compressors.verifyAtStartup` (new): refuses the start while a table is compressed with a compressor other than
  LZ4, Snappy or Deflate; encrypted tables are refused at startup.
* `AuthConfig.validateAgainstDseSystemAuth`, `DseAccessControlCheck` and `DseNonCoreTraces` run in `DSE_5_1` too
  (gate `isDse()`); the DSE 5.1 sources of workloads and graphs are not checked yet (P33).
* `DseCompat.enabled()` stays DSE 6 only: no pre-4.0 dialect, no upgrade guards in `DSE_5_1` until P31.
* `conf/cassandra.yaml`, `conf/cassandra_latest.yaml`: the `DSE_5_1` value and a four-line paragraph.

**Look at first**
* `config/DseCompatibilityConfig.java` — `apply`, `applyDse6SSTableOutput`, `applyDseFlushAndGenerations`: the DSE 6
  path is split into shared helpers; confirm the order of its checks and its texts (`dseRelease` gives "DSE 6") are
  unchanged for node, tool and client.
* same file — `applyDse51SSTableOutput`, `verifySSTableFormat` (DSE 5.1 branch: the startup WARN only, no trie check),
  `checkToolSSTableOutput` (tools in `DSE_5_1` check the compression selector only).
* `schema/Dse51Compressors.java` — `unreadable`: scans `distributedKeyspacesWithLocalStrategy()` (system keyspaces
  left out), skips tables with compression disabled. Both choices should be confirmed.
* `service/CassandraDaemon.java` — `setup`: the check runs after `DseNonCoreTraces.verifyAtStartup`, before the
  keyspaces are opened; the in-JVM `Instance` carries the same call.
* `checkPaxosVariantAllowed` now refuses a runtime switch away from v1 in `DSE_5_1` too.

**Removed in the simplification**
* `InternodeCompatibilityMode.DSE_5_1` and its pairing with `HCD_1` — the value of `storage_compatibility_mode`
  (the internode setting is gone since P09).
* `DseCompat.isDse51Peer`, `isDse51ReleaseVersion`, `dse51Patch` — gone: no caller here; P31 tells a DSE 5.1 peer by
  its messaging version alone, the preflight tool checks the release (P35).
* The remedy texts of the big-format refusal and of `Dse51Compressors`, its view scan — `RUNBOOK-DSE51.md` section 1
  and appendices A.1 and A.3; views are refused by `DseNonCoreTraces` (P17).
* The `StorageProxy.setPaxosVariant` gate widening — gone: `checkPaxosVariantAllowed` covers every DSE mode.

**Tests**
* Real configuration loading: `Dse51ModeConfigTest`, `Dse51ModeToolTest`, `Dse51ModeClientTest`; in-JVM
  `Dse51CompressorsStartupTest` (a real start refused, and accepted); `Dse51CompressorsTest` (hand-built tables).
* `DseAccessControlCheckDse51Test`: hand-built rows shaped as the fixtures' grant and table extension, on a
  `role_permissions` without DSE 6's columns. `AuthConfigDse6Test`, `DseNonCoreTracesTest`: one case each for the mode.
* Changed: `Dse6StartupChecksTest.theFilesDseWroteAreNotFlagged` leaves the DSE 5.1.51 fixtures out (narrowed);
  `DseCompatibilityConfigTest` expects the new client-property text. `dse51IsRefusedWhileTheMarkerExists` is added
  here and reversed by P29.
* Not covered: a runtime Paxos variant switch in `DSE_5_1` through `nodetool`/JMX.

**Questions**
* The mode is set on every node of a cluster being upgraded, yet the upgrade guards stay off in it until P31. Is
  P28 meant to be mergeable without P31?

## P29 — startup checks, upgrade marker, commit log, hints and transaction logs (#2783)

**Tier:** 1 — changes the transaction log records and the commit log segment handling in `DSE_5_1` and one hints read
path in every mode. **Without DSE:** yes — a hints file without its statistics companion loads with a WARN, not an
ERROR.
**Size:** production +137 / −108 lines (`src/java`, `tools/dsepreflight/src`), tests +1,826 / −63; 28 files.
**Base:** P28.

**What it does**
* One upgrade marker for both upgrades, `<metadata_directory>/dse-upgrade-in-progress`; its content names the release
  (`DseUpgradeMarker.writeIfAbsent(release)`). A start in any DSE mode passes it; a start outside them is refused.
* `DseStartupChecks.checkDseArtefacts` (was `checkDse6Artefacts`) with classifiers that take the mode:
  `isSSTableRefused` (in `DSE_5_1`: big up to `oa`, no `bti`, numeric generations) and `isCommitLogSegmentRefused`
  (in `DSE_5_1`: any version above 4.0, DSE 6's included). One refusal text for both modes.
* `CommitLog.isReplayedDseSegmentToDelete`: in `DSE_5_1` a version 6 segment without failed mutations is deleted after
  the replay's flush, with the INFO "Deleted DataStax Enterprise 5.1 commit log segment …".
* Transaction logs in `DSE_5_1`: records name the sstable by its absolute path without the trailing `-`
  (`DseTransactionLogs.recordPath`); remove records take the stats file's time, as in DSE 6; the type is always
  `compaction`.
* `DseCompat.writesForDse()` / `writesForDse51()` (node, tools, clients); the 114-bucket cell count histogram in
  `DSE_5_1` too (`MetadataCollector.DSE_CELL_COUNT_BUCKETS`).
* `HintsDescriptor.loadStatsComponent` also catches `NoSuchFileException`, in every mode.

**Look at first**
* `db/lifecycle/LogFile.java` — `verify`: in `DSE_5_1` a record whose key is a path finds its files by
  `uriOfRecordPath(key)`. Outside the mode the lookup is skipped, so a log DSE 5.1 or the mode left is completed without
  the update-time check (`aLogDse51WroteIsCompletedUncheckedInTheOtherModes`). Safe for a committed REMOVE whose files
  were restored?
* `db/lifecycle/LogRecord.java` — `makeForSSTable` and `getExistingFiles(Set)`: the in-memory and on-disk records must
  agree within a process, tools included; a key now ends with the format (`nb-1-big`), not `-` (CASSANDRA-12261
  relied on the `-`). Check it cannot prefix another sstable's files.
* `db/lifecycle/DseTransactionLogs.java` — `recordPath`: `PathUtils.getPath(uri)`, not a canonical path. With a
  symlinked data directory, does DSE 5.1's record match? Not established.
* `db/commitlog/CommitLog.java` — `isReplayedDseSegmentToDelete`: every version 6 segment counts as DSE 5.1's
  (Apache 3.x too); its skipped mutations of DSE-only tables are lost with it.
* `service/DseStartupChecks.java` — `checkDsePeersWithoutFlag`, `checkDseArtefacts.postAction`,
  `writeUpgradeMarker`: a write failure is logged, not thrown, as for DSE 6. `DSE_5_1` accepts a DSE 6 marker here
  (P31 refuses a marker of the other release).
* `hints/HintsDescriptor.java` — `loadStatsComponent`: always-on. `Files.newInputStream` throws `NoSuchFileException`,
  which the `FileNotFoundException` catch of CNDB-9185 (`c5bbd0838fc`) missed; statistics feed metrics only.

**Removed in the simplification**
* The DSE peers records (`dse51-peers-seen` and DSE 6's) — gone: the marker is the only evidence (rule R1).
* The separate marker `dse51-upgrade-in-progress` — the one marker, whose content names the release.
* The twin DSE 5.1 classifiers and refusal text — the mode argument of the DSE 6 ones.
* The DSE 5.1 table of transaction log operation types — gone: DSE accepts `compaction` for any operation.
* The EC2 naming WARN, the hints converter hunk, a DSE 5.1 twin of the unacknowledged-hints WARN, the yaml text — the
  preflight finding `EC2_NAMING` (`PREFLIGHT.md`), P08's in-place dispatch, the one WARN P31 makes generic, P28's
  yaml line and `RUNBOOK-DSE51.md` section 5.

**Tests**
* Real files and real checks: `Dse51StartupChecksTest` (incl. the fixtures not flagged, a marker that cannot be
  written, a DSE 6 marker read in `DSE_5_1`); in-JVM `Dse51ModeSmokeTest` (start, flush, restart, marker).
* `DseTransactionLogsTest` checks the record builder against both captured logs; its committed-log tests use the
  captured log relocated with checksums recomputed. `LogTransactionDse51Test` runs every `LogTransactionTest` case in
  the mode (version `oa`).
* `DseHintsContentTest`/`DseHintsFileTest`: the captured hints file, read with the clock at its timestamp;
  `MetadataCollectorDse6Test`: the histograms of all 34 captured sstables. Replay tests use a generated version 6
  segment (the captured ones need P30).
* Changed: `Dse6StartupChecksTest` (texts "DSE upgrade marker"; P28's `dse51IsRefusedWhileTheMarkerExists` becomes
  `theDseModesAreNotRefusedByTheMarker`). Not covered: a rollback to a real DSE 5.1 node reading these logs.

**Questions**
* The PR says the patch that writes `me` lowers the `DSE_5_1` limit from `oa` to `me`; at P34
  `DSE_5_1_MAX_BIG_VERSION` is still `oa`. Which is intended?
* Should the missing-statistics WARN of every mode be a fix of its own against `main`?

## P30 — the columns DSE 5.1 adds to system.local and system.peers (#2784)

**Tier:** 1 — changes the definitions of `system.local` and `system.peers` in every mode. **Without DSE:** yes — five
dropped-column records per table.
**Size:** production +62 / −0 lines (`src/java`, `tools/dsepreflight/src`), tests +342 / −5; 7 files.
**Base:** P29.

**What it does**
* `Dse51SystemTables.COLUMNS` (new): `workload`, `workloads`, `graph`, `dse_version`, `server_id` with DSE 5.1's types.
* `SystemKeyspace`: `system.local` and the legacy `system.peers` record them with the new
  `TableMetadata.Builder.recordDeprecatedSystemColumns`, as `system.local` records `thrift_version`; `peers_v2` not.
* Their cells in sstables and commit log segments of those tables are skipped in every mode: a node starts on the
  system tables DSE 5.1 left and replays the segments of a DSE 5.1 node killed without a drain.

**Look at first**
* `db/SystemKeyspace.java` — the `Local` and `LegacyPeers` builders: `saveSystemKeyspacesSchema` writes ten more rows
  to `system_schema.dropped_columns` at every start; `DESCRIBE … WITH INTERNALS` prints a `DROPPED COLUMN RECORD` line
  each. `calculateSchemaDigest` skips system keyspace partitions. Does a node of HCD 1.x, or of HCD 2 without this
  patch, care about the rows (downgrade, mixed versions)?
* `schema/TableMetadata.java` — `recordDeprecatedSystemColumn` drops at `Long.MAX_VALUE` (`af3fe39dcab`; the pattern
  of `thrift_version`, `4881d9c308c`, CASSANDRA-11115): a future real column of these names would be dropped too.

**Removed in the simplification**
* The read of the five values at the first start, the record file `dse51-system-columns` and its `.unreadable-*`
  copies, the startup hook in `CassandraDaemon`, the INFO lines — gone: nothing reads the values; the workloads are
  checked by the preflight (`NON_CORE_WORKLOAD`, `RUNBOOK-DSE51.md` section 1).
* The mode-gated `Columns.Serializer.deserialize` and `SerializationHeader.deserializeForMessaging` overloads, the
  count in `CommitLogReader` — gone: the five are accepted by every decode.

**Tests**
* `Dse51SystemTablesTest`: the types match the headers of the captured compacted sstables.
* `DseCommitLogReplayTest.theSegmentsOfAKilledDse51NodeAreReplayedWithoutTheColumnsDse51Adds`: the captured segments,
  in `DSE_5_1` and `NONE`. In-JVM `Dse51ModeSmokeTest`: a node starts on captured `system.local`/`system.peers`
  sstables and migrates the peers to `peers_v2`. `SerializationHeaderTest`: generated headers.
* Not covered: a downgrade or mixed-version read of the new `dropped_columns` rows.

**Questions**
* Rule R3 (arguable): the rows this node rewrites lose the five values, which a node rolled back to DSE 5.1 reads.
  That DSE 5.1 writes them again at every start is not established from this repository.

## P31 — messaging, peers, guards and schema with DSE 5.1 nodes (#2785)

**Tier:** 1 — it opens the pre-4.0 wire path to `DSE_5_1` and changes how stored batch and Paxos rows at versions 10
and 11 are decoded outside the DSE 6 mode. **Without DSE:** yes — those rows are decoded at 4.0 in every mode but the
DSE 6 mode.
**Size:** production +298 / −125 lines (`src/java`, `tools/dsepreflight/src`), tests +1,538 / −120; 80 files.
**Base:** P30.

**What it does**
* `DseCompat.enabled()` becomes true in every DSE mode; DSE 6-only sites (gossip ordinals and state, published
  `NET_VERSION`, `nodes/` import, DSE 6 hints files) move to `DseCompat.isDse6()`. So the pre-4.0 codec, guards,
  schema freeze, read guard, denylist refusal and kept system keyspace definitions apply in `DSE_5_1`; most other
  edits are this swap or texts saying "DSE" for "DSE 6".
* `DataLimits.Serializer`: in `DSE_5_1` the pre-4.0 layout uses the enum ordinals (Apache Cassandra 3.11's), not DSE
  6's shifted ones.
* Cassandra 3.x's `REPAIR_MESSAGE` is a stub verb `Verb._DSE51_REPAIR` (id 32), known in `DSE_5_1` only; its payload
  serializer throws `DseRefusedMessageException`. A Thrift read is refused by the Thrift flag of
  `ReadCommand.Serializer.deserialize`. `InboundMessageHandler` catches the exception: the existing
  `onFailedDeserialize` sends a failure response when the sender asked for one, the refusal is counted, and a WARN is
  logged at most once a minute per peer.
* A schema statement in `DSE_5_1` goes through `AlterSchemaStatement.DseSchemaStatement` (the former freeze wrapper),
  which also refuses, even under `allow_ddl`, a change that makes a table DSE 5.1 could read unreadable to it
  (`Dse51Compressors.checkSchemaChange`).
* `DseCompat.storedDecodingVersion` maps the stored versions 10 and 11 of `system.batches` and `system.paxos` to 4.0
  outside the DSE 6 mode.
* Peers: saved peers stored with a `3.11.3.<build>` release are seeded at 11 (`DseCompat.isDseReleaseVersion`); the
  MBean attribute `DsePeers` lists a peer known at the pre-4.0 dialect whatever its pre-4.0 `NET_VERSION`.
* A start in a DSE mode is refused when the upgrade marker names the other DSE release
  (`DseStartupChecks.checkMarkerRelease`).
* `StartupClusterConnectivityChecker`: in every DSE mode, DSE 6 modes included, a pre-4.0 or DSE 6 peer gets two
  synthetic ping answers, so the start waits for it only until it is alive.

**Look at first**
* `net/DseCompat.java` — `storedDecodingVersion`: the always-on change. Confirm that every `system.batches` and
  `system.paxos` row stored at 10 or 11 by Apache Cassandra 3.0/3.11 or DSE 5.1 decodes at 4.0 (the javadoc says the
  3.0 layout does), and that a row of DSE 6 at 10/11 is only met in the DSE 6 mode.
* `net/InboundMessageHandler.java` — the two new `catch (DseRefusedMessageException)` in `processSmallMessage` and the
  large-message path; `net/Verb.java` — `fromId`, `isSentInPre40Dialect`: id 32 must stay unknown outside `DSE_5_1`
  and the stub must never be sent (`DSE51_REPAIR_SERIALIZER.serialize` throws).
* `db/filter/DataLimits.java` — `Serializer.serialize/deserialize`: a wrong ordinal silently changes paging or
  grouping. Ordinals 2 and 3 (Thrift kinds) are now decodable in `DSE_5_1`; the patch relies on the Thrift flag of the
  read being refused first.
* `cql3/statements/schema/AlterSchemaStatement.java` — `execute`, `DseSchemaStatement.apply`, and
  `schema/Dse51Compressors.java` — `checkSchemaChange`: tables are matched by the text before the first space of
  `keyspace.table (Class)`; a table already unreadable may still change.
* `service/DseStartupChecks.java` — `checkMarkerRelease`: an unreadable marker, or one whose content does not start
  with `DSE `, is not checked (fails open).
* `net/StartupClusterConnectivityChecker.java` — the synthetic `PING_RSP`: reaches the DSE 6 modes too.

**Removed in the simplification**
* The hand parsing of the repair message before `extractHeader` (`Message.pre40RepairMessage`, the skipped-frames
  state of `InboundMessageHandler`) — the stub verb; same refusal and failure response.
* The refusals of row filter kind 2 and of the Thrift limit kinds — gone: unreachable, the Thrift flag comes first.
* The identification and WARN of a live DSE 5.1 peer by its gossiped release — PREFLIGHT.md section 7.1
  (`DSE_RELEASE`, `PEER_RELEASE`); RUNBOOK-DSE51.md section 0.
* The refusal of a schema change received from another node and of a JMX compression change — RUNBOOK-DSE51.md
  section 1 item 5 (no DDL in the mixed phase); only the statement is checked.
* The assassinate refusal — P15 allows it with a WARN; RUNBOOK-DSE51.md section 6.
* The DSE 5.1 marker and peers-record files and the DSE 6 mode's refusal on them — one marker naming its release
  (P29), checked both ways here.
* The text helpers naming the mode — the uniform refusal text of `DseCompatRefusals.refuse`.

**Tests**
* Captured DSE 5.1.51 bytes (P27 fixtures): `Dse51RepairMessageTest` feeds the captured incremental and full
  sequential repairs into the real inbound handler on an `EmbeddedChannel`; the multi-frame case and the Thrift read
  are hand-modified from captures. `Dse51GossipDigestAckTest` decodes a captured ack; `Dse51PeersTest` uses captured
  gossip states; `DsePaxosRowsTest` loads DSE 5.1.51's `system.paxos` sstable in `DSE_5_1` and in `NONE`.
* `DataLimitsTest`, `ReadCommandTest`, `StartupClusterConnectivityCheckerTest`, `Dse51CompressorsTest`: values set
  by the test. In-JVM `Dse51ModeSmokeTest`, `Dse51CompressorsStartupTest`: nodes of this software only.
* Changed assertions: `Dse51ModeConfigTest` and `DseCompatTest` (`enabled()` and `isPre40Layout` true in `DSE_5_1`);
  `Dse51StartupChecksTest` (the DSE 6 marker, accepted in `DSE_5_1` since P29, now refuses); `DsePaxosRowsTest`
  (identity for 10/11 outside the modes); `CompatStatusTest` (a peer at 11 listed, also without a mode);
  `DseHintsFileTest` (a DSE 6 hints file not loaded in `DSE_5_1`).
* Not covered: a DSE 5.1 coordinator reading the failure response; a stored batch at 10/11 decoded at 4.0 (no batch
  test in this patch).

**Questions**
* Should `storedDecodingVersion` map 10/11 to 4.0 only on a node that ran `DSE_5_1`?
* Rule R8 (candidate): a JMX `setCompressionParameters` override in `DSE_5_1` writes sstables with a compressor the
  statement check would refuse. Is the runbook enough?
* Rule R9 (candidate): should `checkMarkerRelease` refuse an unreadable marker, as the check outside the modes does?

## P32 — handshake, gossip and internode TLS with DSE 5.1 nodes (#2786)

**Tier:** 1 — handshake version choice, gossip state content and retention, and the TLS port of `DSE_5_1`, plus one
handshake rule of both DSE modes. **Without DSE:** minor — mode checks on the outbound handshake and in
`Gossiper.hasMajorVersion3OrUnknownNodes`, with the same result.
**Size:** production +70 / −50 lines (`src/java`, `tools/dsepreflight/src`), tests +452 / −28; 26 files.
**Base:** P31.

**What it does**
* `OutboundConnectionInitiator` constructor: in `DSE_5_1` a request below 11 goes out at 11, so a DSE 5.1 node
  started with `force_3_0_protocol_version` (version 10) is refused as incompatible, as it is inbound.
* `DseCompat.addDseState` / `VersionedValue.dseState`: `DSE_5_1` gossips DSE's state at `X_11_PADDING`, the DSE 6
  one without `cluster_name` and `partitioner_name`, with `dse_version` 5.1.51; the property
  `cassandra.storage_compatibility_mode.dse_version` refuses the start in `DSE_5_1`
  (`checkGossipedDseVersion`, renamed, runs in both modes).
* `DseTlsPorts.withDsePort`: in `DSE_5_1` every encrypted pre-4.0 connection dials `ssl_storage_port`.
  The extra TLS socket and the refused plain-text fallback of P18 now apply in both modes (texts only change here).
* `DseDialectVersions.recordHandshakeVersion`: a pre-4.0 first message with connection type bits 0
  (`LEGACY_MESSAGES`), which only DSE sends, records the peer at the dialect whatever its gossip says. Both DSE modes:
  a node rolled back to DSE with stale gossip is no longer dialled at 4.0 on the wrong port.
* `Gossiper.hasMajorVersion3OrUnknownNodes` is true in `DSE_5_1`: the legacy states (`STATUS`, `INTERNAL_IP`,
  `RPC_ADDRESS`) of the peers are kept once every node runs this software; side effect: `system_distributed.
  repair_history` rows are written without `coordinator_port` and `participants_v2` until the mode ends.

**Look at first**
* `gms/Gossiper.java` — `hasMajorVersion3OrUnknownNodes`: also read by `SystemDistributedKeyspace` and
  `TraceKeyspace`. Anything else that should not follow it in `DSE_5_1`?
* `net/DseDialectVersions.java` — `recordHandshakeVersion`: relies on this software always setting the type bits of
  its pre-4.0 first messages; it changes the DSE 6 modes too.
* `net/OutboundConnectionInitiator.java` — constructor: `OutboundConnection` keeps retrying an `INCOMPATIBLE` peer.
* `net/DseTlsPorts.java` — `withDsePort`: before a peer's version is known the 4.0-style attempt dials
  `storage_port` and gets no plain-text retry; is the delay bounded with `internode_encryption: all`?
* `gms/VersionedValue.java` — `dseState`: the JSON DSE 5.1.51 must accept; checked only against captured states.
* `gms/EndpointState.java` (unchanged here): in `DSE_5_1` states go out at this software's ordinals, the highest
  sent being `INDEX_STATUS` (20), inside 3.11's 25 states.

**Removed in the simplification**
* `Dse51GossipStates` and its own JSON — one builder, the DSE 6 state without two names.
* The DSE 6 handshake refusals in `DSE_5_1`, the version-10 advice text and the suffix of
  `OutboundConnection.incompatiblePeerMessage` — the generic incompatible-peer failure; PREFLIGHT.md section 7.1
  (`JVM_OPTIONS` blocks on `force_3_0_protocol_version`).
* The `dse_version` property accepted at 5.1.51 in `DSE_5_1` — refused; RUNBOOK-DSE51.md appendix A.1.
* Seeding from the DSE 5.1 `dse_version` stored in `system.peers` — seeding from the stored release only (P31).
* The outgoing filter of states above ordinal 24 — gone: no state above 20 is sent.

**Tests**
* Captured DSE 5.1.51 bytes: `DseHandshakeTest` (`theCapturedDse51HandshakesCompleteAt11`,
  `weConnectToADse51NodeAsDse51NodesDo`, `aDse51NodeAt10IsRefused`), `DseDialectVersionsTest` (the captured first
  message of DSE 5.1.51), `Dse51GossipDigestAckTest` (the published state against the captured ones).
* Values set by the test: `DseTlsPortsTest` (no TLS peer), `DseGossipTest` (legacy states kept),
  `Dse51StartupChecksTest` (the property refused). In-JVM `Dse51ModeSmokeTest`, `Dse6InternodeTlsPortTest`: this
  software only, at 4.0 or later.
* Changed assertions: none weakened; `DseTlsPortsTest` and `DseTlsFallbackTest` expect the generic texts and the
  extra socket in both modes; `Dse6StartupChecksTest` follows the rename.
* Not covered: TLS between this software and a DSE 5.1 process; a DSE 5.1 node parsing the published state.

**Questions**
* Should an `INCOMPATIBLE` answer of a peer at 10 stop the reconnection attempts?
* Is the missing `coordinator_port` / `participants_v2` in `repair_history` read by anything during the mixed phase?

## P33 — access controls and non-core traces of DSE 5.1 (#2787)

**Tier:** 1 — a refusal in row-filter deserialization (wire), a start refused on an unwritable file, and a file
written in `DSE_5_1` that decides, once the mode ends, how the node fills the reverse permissions index.
**Without DSE:** minor — `CassandraAuthorizer.resourceIndexFillPending` checks for one more file; same answer.
**Size:** production +81 / −16 lines (`src/java`, `tools/dsepreflight/src`), tests +256 / −26; 11 files.
**Base:** P32.

**What it does**
* `RowFilter.Expression.Serializer.deserialize`: a USER expression (DSE 5.1's row-level access control) from a
  pre-4.0 peer in `DSE_5_1` is refused before its bytes are read (`DseCompat.refuseDse51RlacRead`): failure response,
  counted, WARN, as P31's refusals.
* `DseStartupChecks.checkDseArtefacts`: in `DSE_5_1` writes `<metadata_directory>/dse51-resource-index-fill-owed`
  (synced directory), whatever the authorizer; a failure refuses the start (`ERR_WRONG_DISK_STATE`). The file is never
  deleted.
* `CassandraAuthorizer.resourceIndexFillPending`: pending when `role_permissions` has DSE 6's `grantables` column or
  that file exists, and the fill is not recorded. `setup` fills only outside the DSE modes; until then a drop filters
  `role_permissions`, as after DSE 6.
* `DseNonCoreTraces.verifyAtStartup`: in `DSE_5_1` also `spark_system`, `solr_admin` and a graph's `<g>`,
  `<g>_system`, `<g>_pvt` keyspaces.
* Texts: the GRANT warning says "the permissions DSE has"; javadocs name both modes. The access-control startup check
  itself runs in `DSE_5_1` since P28.

**Look at first**
* `auth/CassandraAuthorizer.java` — `resourceIndexFillPending` (called by `setup` and every `revokeAllOn`) and
  `resourceIndexFillOwed`: the file plus `SystemKeyspace.isIndexBuilt` decide trust in the index. A node added after the
  upgrade has no file and trusts the index; step F4 of RUNBOOK-DSE51.md section 5 forbids adding nodes before the fill
  is logged. No code enforces it.
* `service/DseStartupChecks.java` — `writeResourceIndexFillOwed`: runs before the upgrade marker is written; a failure
  leaves neither.
* `db/filter/RowFilter.java` — the USER branch: deserialization only; nothing changes on the serialize side.
* `service/DseNonCoreTraces.java` — graph detection by the three names: false positives on user keyspaces that happen
  to be named so?

**Removed in the simplification**
* The `DSE_5_1` fallback of the access-control check to the local replica, and its checks after the join — gone with
  the one startup pass of the check (P16).
* The check and periodic recheck of the workloads DSE 5.1 peers gossip — PREFLIGHT.md section 7.1
  (`NON_CORE_WORKLOAD`, on each DSE 5.1 node); RUNBOOK-DSE51.md section 1 item 1b.
* The start check of a view's leftover table row and its repeat in `SchemaKeyspace.fetchKeyspace` — PREFLIGHT.md
  section 7.1 (`VIEW_TABLE_ROW`, P36); RUNBOOK-DSE51.md section 6.
* The compaction-class and index-class traces of DSE 5.1 — PREFLIGHT.md section 7.1; the schema load or the keyspace
  open fails on them (RUNBOOK-DSE51.md appendix A.3, A.4).
* The SAI `CREATE INDEX` refusal under `allow_ddl` — RUNBOOK-DSE51.md section 0 ("No SAI during the upgrade").
* The record of the fill owed as a row of `system."IndexInfo"` — the file above.

**Tests**
* Captured DSE 5.1.51 reads of a table restricted to rows (`rlac-read`) through the real inbound handler
  (`Dse51RepairMessageTest.theReadsWithRowLevelAccessControlAreAnsweredWithFailures`).
* `CassandraAuthorizerDseRowsTest.rowsWrittenByDse5151`: node 1's `role_permissions` sstable and the rows as `cqlsh`
  printed them on DSE 5.1.51. `CassandraAuthorizerDseNamesTest`: DSE 5.1's names grant nothing.
* `CassandraAuthorizerDse6Test.indexIsFilledAfterTheDse51Mode`, `Dse51StartupChecksTest` (file written, not in DSE 6,
  unwritable directory), `DseNonCoreTracesTest` (DSE 5.1 keyspaces): unit level, values set by the test.
* Changed assertion: `Dse51StartupChecksTest.aMarkerThatCannotBeWrittenIsLogged` (start goes on) is replaced by
  `anUnwritableMetadataDirectoryRefusesTheStart` (start refused).
* Not covered: an in-JVM fill after `DSE_5_1` (the in-JVM `Dse6ResourceIndexFillTest` has no DSE 5.1 case); a node
  added after the upgrade dropping a resource before the fill.

**Questions**
* Rule R1 (candidate): the file stays after the fill; nothing reads it once the fill is recorded. Delete it then?
* Rule R4 (candidate): could a node without the file filter `role_permissions` until any node has filled the index,
  instead of the runbook gate on adding nodes?

## P34 — big `me` sstables for DSE 5.1 (#2788)

**Tier:** 1 — the sstable write path (version, component layouts, LIVE deletion times, header type names) and one
always-on serializer. **Without DSE:** yes — a bloom filter rebuilt for a legacy `m*` or `a*` sstable is saved in
the old layout.
**Size:** production +545 / −54 lines (`src/java`, `tools/dsepreflight/src`), tests +2,043 / −43; 40 files.
**Base:** P33.

**What it does**
* `BigFormat.BigVersion.currentVersion`: `me` when `DseCompat.writesForDse51()` (the node, tools with the node's
  configuration, clients with `cassandra.client.storage_compatibility_mode=DSE_5_1`); `nb` and `oa` stay readable
  (`newest_readable_version_family`). `DSE_5_1` keeps major 4 in `StorageCompatibilityMode`.
* `Version.hasPre40Encoding()` (big `m*`) drives the 3.x layout: old bloom filter, `CompressionInfo` without maximum
  compressed length, every chunk compressed (`CompressionParams.withEveryChunkCompressed`), 3.x's compression ratio,
  LIVE written as `Integer.MAX_VALUE - min` (`SerializationHeader.forSSTableVersion`), no pending repair.
* With the mode, `me` also gets the header type names DSE 5.1 parses (`Dse51ColumnTypes.sstableTypeName`) and 3.x's
  tombstone histogram (`TombstoneHistogram.Pre40HistogramSerializer`); `CellData` caps deletion times for tools and
  clients of the mode.
* Refused in `DSE_5_1`: a column type DSE 5.1 does not read (start, statement even under `allow_ddl`, header writer);
  `transient_replication_enabled`; a checksum type other than CRC32; the prepare of an incremental repair
  (`RepairMessageVerbHandler`, whoever coordinates); a big format loaded before the mode (`checkLatestVersion`, both
  modes).
* `BloomFilterSerializer.serialize`: the assertion against the old format is removed; the old-format instance writes
  `serializeOldBfFormat`, now on `IBitSet`.

**Look at first**
* `utils/BloomFilterSerializer.java` — `serialize`, in every mode. History: b7e1e44a909, CASSANDRA-17056 moved the
  assertion there. Before, a rebuilt filter of a legacy sstable failed the assertion with `-ea`, or wrote the new
  layout into an old-format file.
* `io/sstable/format/big/BigFormat.java` — `currentVersion`, `isCompatible`: the version is fixed at class load;
  `DseCompatibilityConfig.checkLatestVersion` is the only guard against an early load.
* `db/SerializationHeader.java` — `forSSTableVersion`, `writeDeletionTime`, `deletionTimeSerializedSize` and
  `io/sstable/format/SSTableWriter.java` — `Builder.setSerializationHeader`: size and write must agree; does any
  writer of `me` build its header outside the builder? Replaces CNDB-17045's zero delta (0d581fa9366) for `m*` only.
* `SerializationHeader.Serializer.serialize/serializedSize` and `schema/Dse51ColumnTypes.java` —
  `withoutFrozenTuples`, `withoutPartitionKeyTypes`: string rewriting of nested types; the throw of
  `sstableTypeName` fails a flush or compaction if the start and statement checks missed a type.
* `io/compress/CompressedSequentialWriter.java` — `doPrepare` (`chunkOffset - 4L * chunkCount`), and
  `CompressionMetadata.Writer.open` precondition; `DataComponent.buildWriter`.
* `service/DseStartupChecks.java` — `DSE_5_1_MAX_BIG_VERSION` stays `oa`: the mode starts on `nb`/`oa` sstables
  DSE 5.1 cannot read.

**Removed in the simplification**
* `DSE_5_1` at major 3 and the `bti` refusal in the enum — `BigFormat` asks `DseCompat.writesForDse51()`; `bti` is
  refused by the mode's configuration check (P28).
* The scan at start of the compressors of the sstables on disk, the `min_compress_ratio` finding, the property
  `cassandra.storage_compatibility_mode.ignore_dse51_compression` and its advice — RUNBOOK-DSE51.md section 1 item 2;
  the writer compresses every chunk whatever the table says.
* The user-type and view layers of the column-type check — gone: views refuse the start (P17), the check walks the
  columns' types.
* The refusal of an entire-sstable stream of another version — gone: no stream reaches a node in the mode
  (RUNBOOK-DSE51.md section 3b, "Offline sstable tools").
* `Upgrader`'s refusal to rewrite at `me` an `oa` sstable holding a time past 2038 — RUNBOOK-DSE51.md section 3b
  (no `sstablescrub`/`sstablesplit` on `oa` data in the mode) and section 1 item 2 (`scrub --reinsert-overflowed-ttl`).
* The long start remedy to rewrite `nb`/`oa` at `me` — RUNBOOK-DSE51.md section 4 ("Every sstable at `me` first").
* The `CassandraIndex` compression override and the `OffHeapBitSet` rewrite — gone; the byte loop is kept.

**Tests**
* Real DSE 5.1.51 fixtures: `BigMeWriterTest.theSSTablesOfDse51AreWrittenAsDse51WroteThem` rewrites five user
  sstables (`t`, `wide`, `sasi_t`, `compact_dense`, `compact_static`) from their rows, with DSE's host id and commit
  log intervals, and compares every component byte for byte (TOC as a set); compressed components only when native
  LZ4 loads.
* Round trips through this software: flush/compaction/scrub/upgradesstables write `me`, LIVE complex deletion, a wide
  partition's row index, a time past the cap compacted and failing a DSE 5.1 coordinator's read
  (`aTimePastTheCapFailsTheReadOfADse51Coordinator`), `SerializationHeaderTest`, `CompressedSequentialWriterTest`,
  `MetadataSerializerTest`, `LegacySSTableTest` (an `me` round trip; rebuilt filters of `me` and `aa` without a mode).
* `RepairMessageVerbHandlerDse51Test`, `Dse51ColumnTypesTest`, `Dse51ModeConfigTest`/`ToolTest`/`ClientTest`; in-JVM
  `Dse51ModeToUpgradingTest` (new, `DSE_5_1` → `UPGRADING` → `NONE`), `Dse51ModeSmokeTest`.
* Changed: the test helper `serializeOldBfFormat` of `SerializationsTest`, `BloomFilterTest` and
  `BloomFilterSerializerBench` is replaced by the production serializer, assertions unchanged; `nb` → `me` in
  `DseTransactionLogsTest` and the smoke test; `Dse51ModeConfigTest`'s announcement test becomes the early-load
  refusal; `DseModeToUpgradingTestBase` makes its `system.local` file assertion optional.
* Not covered: a DSE 5.1.51 node reading what is written; tools and clients writing `me` beyond the version check.

**Questions**
* Open in the pull request: should the start in `DSE_5_1` refuse big versions above `me`, rather than a runbook
  gate of `upgradesstables` before any rollback (rules R4, R9)?
* Open in the pull request: a time past 2038 in `me` (CASSANDRA-14092 data) fails a DSE 5.1 coordinator's read; is
  the runbook's `scrub --reinsert-overflowed-ttl` on DSE 5.1 enough?
* Rule R4 (candidate): incremental repair stays unusable until `me` is rewritten by hand after step F3 of section 5.
  Could the node rewrite it?

## P38 — the writer of hints files version 1 (#2806)

**Tier:** 1 — the hints write path: file version, messaging version of buffered hints, refusal before buffering,
hint accounting of `StorageProxy`. **Without DSE:** minor — one enum comparison per hint and the same versions.
**Size:** production +671 / −12 lines (`src/java`, `tools/dsepreflight/src`), tests +1,665 / −3; 24 files.
**Base:** P37.

**What it does**
* `HintsDescriptor.currentWriteMessagingVersion`: 11 in `DSE_5_1`, so files are hints version 1; `HintsBuffer` and
  `HintsBufferPool.write` size and serialize at it. `messagingVersion(VERSION_30)` reads a version-1 file at 11 in
  `DSE_5_1`, at 10 in every other mode. The commit log, batchlog and Paxos keep `storageMessagingVersion()`.
* `HintsService.tryWrite` (`write` delegates): in `DSE_5_1` `Dse51Hints.refuse` sizes the hint at 11 and serializes it
  to a null stream; a hint above `HintsBufferPool.maxHintSize()` or refused by the codec (`IllegalStateException`, a
  time past 2038) is stored for no target, counted and logged (WARN at most once a minute per reason).
* `StorageProxy.submitHint`: a refused hint is neither counted as created nor taken as the write at `ANY`; such a
  write times out, as no write took place. The batchlog, `HintVerbHandler` and `writeForAllReplicas` ignore the
  result.
* `DseCompatibilityConfig.apply`: in `DSE_5_1`, `hints_compression` must be one DSE 5.1.51 builds
  (`Dse51HintsCompression`: LZ4, Snappy, Deflate, LZ4 options only, no `crc_check_chance`).
* Preflight `--rollback-check` (`Dse51HintsFileCheck`, called by P37's `Dse51RollbackInspection.checkHints`): reads
  each version-1 file to its end through its decompressor (`HINTS_DAMAGED`, `HINTS_UNVERIFIED`, `HINTS_TRUNCATED`).

**Look at first**
* `hints/HintsDescriptor.java` — `messagingVersion`: a file's version now depends on the mode at read time.
  History: 96d41f0e0e4, CASSANDRA-6230. Safe only if a mutation has the same bytes at 10 and 11.
* `hints/Dse51Hints.java` — `refusal`: every `IllegalStateException` of the codec refuses the hint, a bug included;
  a large mutation is serialized twice. `maxHintSize` must match `HintsBuffer.allocate`.
* `service/StorageProxy.java` — `submitHint`: the early return before `incrCreatedHints` and the `ANY` handler.
* `hints/HintsService.java` — `tryWrite`: an empty target list now returns true before the refusal.
* `config/DseCompatibilityConfig.java` — `checkDse51HintsCompression` and `Dse51HintsCompression.refusal`: do the
  rules match DSE 5.1.51?
* `tools/dsepreflight/Dse51HintsFileCheck.java` — `check`: a second reader of the version-1 framing; its
  classification decides whether a rollback is blocked.

**Removed in the simplification**
* The walk of the mutation for deletion times and `Pre40DeletionTimeException` — the serialization at 11 to a null
  stream; `UnfilteredSerializer` is unchanged.
* The remedies of the refusals and findings — RUNBOOK-DSE51.md appendix A.1 and section 3b ("Hints during the mixed
  phase"), PREFLIGHT.md section 7.4.
* The test hooks and counts of `Dse51HintsFileCheck`; an `encryption` parameter is now unverified, not damaged.
* The comment-only hunks and the `DseHintsFileTest`, `V11SerializationAuditTest` additions — not carried.

**Tests**
* Real DSE 5.1.51 capture: `Dse51HintsWriterTest.theHintsDse51WroteDecodeAndEncodeAgainAtElevenAndTenByteForByte`.
* `aFileWrittenInTheModeIsTheFileDse51Reads` compares with a test-side writer (`DseFixtures.writeDse51HintsFile`);
  the compressed files, past-2038, oversize, log-throttle and LIVE-complex-deletion cases are round trips.
* `HintsServiceTest.testWriteAtAnyNotAnsweredByARefusedHintInTheDse51Mode` (the write at `ANY` times out),
  `BatchlogManagerTest` (a replayed batch with a refused hint is deleted), `Dse51HintVerbHandlerTest` (refused,
  acknowledged), `HintsDispatcherTest` (delivery in `UPGRADING` and `HCD_1`), in-JVM `Dse51ModeSmokeTest`.
* `Dse51RollbackInspectionTest`: on files written by the code under test. Changed: a file named after another host
  is now `HINTS_DAMAGED` (was accepted).
* Not covered: a DSE 5.1.51 node delivering the files; compressed blocks against DSE's bytes; rotation at the size
  limit. The pull request states that `DseHintsFileTest` has one failing case at P37, not changed here.

**Questions**
* Should `messagingVersion` stay a pure function of the hints version (10 always, given identical bytes)?
* Should `Dse51Hints.refusal` catch only the codec's deletion-time refusal rather than every `IllegalStateException`?

## Group notes

**P27 to P30.**

* Read in stack order. P28 to P30 parameterise DSE 6 code of the series (`DseCompatibilityConfig`, `DseStartupChecks`,
  `DseUpgradeMarker`, `DseTransactionLogs`, `CommitLog`) by mode: check the DSE 6 behaviour and texts in each refactor.
* P27's fixtures are the evidence for P28 (the shape of its access-control rows), P29 (transaction logs, hints,
  histograms, segment headers) and P30 (system table sstables, captured segments).
* In P28 to P30, `DseCompat.enabled()` is DSE 6 only: no pre-4.0 dialect, no upgrade guards in `DSE_5_1`, and no
  refusal of a DSE 6 marker; P31 widens the gate and adds the refusal of a marker of the other release.
* Two startup checks have a copy in the in-JVM `Instance` (`DseNonCoreTraces`, `Dse51Compressors`): the in-JVM tests
  cover the copy, not `CassandraDaemon.setup`.
* Startup order across P29 and P30: the marker check before the commit log starts, then `checkDseArtefacts` and its
  post action (the marker), then the schema-time checks of P28, then the replay (P29 deletes DSE 5.1 segments; P30's
  dropped columns let them replay).

**P31 to P33.**

* Read the three at the state of P33: P31 widens `DseCompat.enabled()` and pins the DSE 6-only sites; P32 and P33 add
  the `DSE_5_1` branches of handshake, gossip, TLS and access controls on top. At P31 alone, `DSE_5_1` speaks the
  dialect with this software's gossip rules, dials `storage_port` for TLS and deserializes an RLAC read.
* What reaches a node outside the modes: P31's `storedDecodingVersion` and `DsePeers` listing, P33's fill of the
  reverse index on a node that ran `DSE_5_1`. What reaches the DSE 6 modes: P31's marker check and connectivity
  answers, P32's `LEGACY_MESSAGES` rule.
* The refusals of messages (repair, Thrift, RLAC) share `DseRefusedMessageException`, one WARN limit per peer and the
  existing failure-response path; RUNBOOK-DSE51.md appendix A.5 lists their texts.
* Inputs from earlier patches: the fixtures and captures of P27, the DSE 5.1 mode of P28, the marker of P29, the five
  DSE 5.1 columns of P30. The workload, release and schema-row checks of DSE 5.1 nodes are in the preflight (P35, P36).
* No test runs a DSE 5.1 process: the evidence is captured bytes replayed into this software; what this software
  sends (failure responses, the DSE state, TLS ports) is asserted on its own bytes only.

**P34, P38.**

* Order: P34 sits on P33 and P38 on P37 (group J); P38 extends P37's `Dse51RollbackInspection`. Both add checks to
  `DseCompatibilityConfig.apply` in the `DSE_5_1` branch.
* Both extend the pre-4.0 LIVE deletion-time delta of P10 (`SerializationHeader`) to `me` sstables (P34) and to
  version-1 hints (P38), and rely on the 2038 cap of `CellData`, which P34 extends to tools and clients of the mode.
* The 2038 policy differs on purpose: `me` writes back times past the cap read from DSE 5.1 sstables (no refusal in
  the writer or in `Upgrader`); P38 refuses a hint holding one. The runbook's scrub on DSE 5.1 is the shared remedy.
* Evidence against DSE: P34 compares five real DSE 5.1.51 sstables byte for byte; P38 re-encodes real DSE 5.1.51
  hints. Flush and compaction output, row index blocks and compressed hints blocks are round trips only; no test runs
  a DSE 5.1.51 binary.
* One always-on change each to confirm: P34's old-layout bloom filter write, P38's `tryWrite` in the hint path.
