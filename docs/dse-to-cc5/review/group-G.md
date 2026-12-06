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

# Group G — mixed-cluster test harness

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P13 — in-JVM mixed-cluster harness on HCD 1.2 nodes (#2751)

**Tier:** 3 — test code and build/CI scripts only; no file under `src/` or `conf/`. The CI change moves tests out of
the regular `jvm-dtest` split, which matters for coverage, not runtime. **Without DSE:** no — no production change.
**Size:** production +0 / −0 lines (`src/java`, `tools/dsepreflight/src`), tests +3158 / −3 (plus about 75 lines of
build and CI scripts); 20 files.
**Base:** P06.

**What it does**
* `DseDialectTestBase`: every node starts as HCD 1.2 (pinned `hcd-1.2.3` commit) at messaging version 11 with trie
  version `bb`, standing in for DSE 6; the selected nodes restart as this software with
  `storage_compatibility_mode: DSE_6_8`. `TwoDataCenters`: the six-node layout of two data centers.
* In the mode a pre-4.0 peer is treated as a DSE peer, so the stand-ins would get DSE's gossip ordinals: the harness
  rebases `EndpointStateSerializer#dseOrdinals(int)` to `false` with ByteBuddy in the instances of this software
  (`OwnGossipOrdinals`; it fails if the method is gone).
* Tests on HCD 1.2 nodes: `Dse6DialectSmokeTest`, `MixedModeReadWriteTest`, `MixedModeBatchTest`,
  `MixedModeTruncateTest`, `MixedModeSpeculativeReadRepairTest`, `MixedModeForwardingTest`, `MixedModeHintsTest`,
  `Dse6HintsDeliveryTest` (a DSE 6.8 hints file delivered in place to the stand-in and deleted once delivered; kept
  byte for byte while undelivered), `Dse6RollbackArtefactsTest` (DSE commit log segment deleted after replay; a DSE
  hints file for a down peer survives the stop, for a rollback).
* `Dse6GossipTest`: nodes of this software only, real gossip and network; a plain in-JVM dtest in `jvm-dtest`.
* Build: `test/bin/build-hcd12-dtest-jar.sh` (JDK 11), `build.xml` targets `test-jvm-dtest-dse` and
  `_check-hcd12-dtest-jar`; `.build/run-tests.sh` type `jvm-dtest-dse`, with the `DseDialectTestBase` subclasses taken
  out of `jvm-dtest` (an explicit `-t` matching one is refused).

**Look at first**
* `.build/run-tests.sh` — `_list_dse_dialect_tests` greps `^public class <name> extends DseDialectTestBase`; a class
  extending it indirectly would run in `jvm-dtest` and skip itself (`assumeHcd12DtestJar`), silently green.
* `DseDialectTestBase.OwnGossipOrdinals` — the only bytecode change of the instances; confirm it touches gossip
  ordinals only and that DSE gossip is covered elsewhere (unit tests against captured DSE states).
* `DseDialectTestBase.initializeInstance` — the JVM-wide `ds.current_messaging_version`: HCD 1.2 and upgraded nodes
  must not start in parallel; `Batch` assertions off in the HCD 1.2 class loaders; config check off for both versions
  (a misspelt key in `configureDse6` is not refused).
* `build.xml` `_check-hcd12-dtest-jar` — fails fast without the jar or with a version differing from
  `HCD12_DTEST_JAR_VERSION`.

**Removed in the simplification**
* `Dse6HintsConversionTest` — replaced by `Dse6HintsDeliveryTest`: P08 now dispatches DSE hints files in place.
* Assertions on the `compatstatus` count of peers at the dialect — `peersAtDialect` reads the node's messaging
  versions (`DseDialectVersions.isPre40`), since `compatstatus` no longer prints the count (P44b).
* `Dse6GossipTest` assertions on the presumption log of a DSE peer — gone with the presumption (P12); the renamed
  `twoNodesWithAStaleDseReleaseOfEachOtherStillExchangeTheirStates` asserts the exchanged states.
* The long `build.xml` comments of the target — three short ones.

**Tests**
* Evidence: this software on one side, real HCD 1.2 (4.0-line) code on the other, messages delivered in the JVM and
  serialized at the version the sender records; so handshake, framing, connection pools and gossip with a pre-4.0
  peer are not exercised. DSE-written fixtures in `Dse6RollbackArtefactsTest` and `Dse6HintsDeliveryTest`.
* Simulated: the hints dispatch is started by reflection (`startHintsDispatch`); `MixedModeForwardingTest` builds a
  forwarded mutation with DSE's per-target ids by hand and calls `MutationVerbHandler.doVerb`.
* `@Ignore`d: `Dse6DialectSmokeTest.hcd12PeerAtTheDialectJoinsDse6Nodes` (HCD 1.2 forced to 11 refuses an inbound
  connection requesting 11); `MixedModeHintsTest.hintsFromHcdToUpgradedNode` (a node in the mode computes another
  schema version than HCD 1.2 for the same schema, so HCD 1.2 holds the hints).
* Declared out of scope: GROUP BY reads and the `FETCH_ALL_STATICS` bit, where HCD 1.2 at 11 differs from DSE.
* Existing tests: two comment edits only (`DseCommitLogReplayTest`, `BlockingReadRepairTest`).

**Questions**
* Will `jvm-dtest-dse` be added to a CI pipeline, with the HCD 1.2 jar built there? No pipeline of this repository
  calls it; whether the external pipeline library of `ds/Jenkinsfile` does is not established.
* Should the exclusion use a marker (annotation or naming rule) instead of a grep of the declaration line?
* The ignored hints test reports a different schema version in the mode for the same schema: is the same expected
  against real DSE, and what does it do to hint dispatch and schema pulls from DSE nodes?

## P21 — mixed-cluster tests with two data centers (#2763)

**Tier:** 3 — five new in-JVM test classes; no production, build or existing test file. **Without DSE:** no — test
only.
**Size:** production +0 / −0 lines (`src/java`, `tools/dsepreflight/src`), tests +1129 / −0; 5 files.
**Base:** preview branch.

**What it does**
* All extend `DseDialectTestBase` and use the six-node `TwoDataCenters` layout of P13; they run only under
  `jvm-dtest-dse`.
* `MixedModeMultiDcPlacementTest` — replica placement with two racks per data center (a rack of two nodes and a rack
  of one), computed alike by both versions, against `SimpleStrategy` where they differ.
* `MixedModeMultiDcEachQuorumTest` — `EACH_QUORUM` writes and reads, acknowledgements counted per data center.
* `MixedModeMultiDcBatchlogCounterTest` — logged batches (batchlog in the local data center) and counter writes.
* `MixedModeMultiDcPaxosTest` — LWTs at `LOCAL_SERIAL` and `SERIAL` through coordinators of both versions in both data
  centers; the hint for a missed commit and the read that repairs the row.
* `MixedModeMultiDcReadRepairTest` — the additional writes of a blocking read repair to the other data center.

**Look at first**
* `MixedModeMultiDcPaxosTest` — `block_for_peers_timeout_in_secs: -1`: the restarted HCD 1.2 stand-in would ping its
  peers at version 11, a verb DSE 6 does not send and the codec of this software refuses. Confirm switching the ping
  off hides no path a real DSE cluster takes. It uses the native protocol (the HCD 1.2 in-JVM coordinator cannot set a
  serial consistency).
* Message filters drop chosen verbs (`MUTATION_RSP`, `READ_REPAIR_REQ`, verbs to the other data center): real messages
  dropped, not forged ones.

**Removed in the simplification**
* `MixedModeMultiDcAccessControlTest` — its subject, the cluster-wide pass of the access-control check after join, is
  gone; the check reads the local replica at startup (P16, `DseAccessControlCheckTest` and `Dse6GuardsTest`).
* `MixedModeMultiDcViewTest` — materialized views are not supported: the preflight blocks.

**Tests**
* Same harness and limits as P13: HCD 1.2 at version 11 as the old nodes, in-JVM delivery, no gossip, no handshake.
* `MixedModeMultiDcPaxosTest` checks that the HCD 1.2 coordinator writes the hint and a read repairs the row, not what
  DSE's hint dispatch does; `MixedModeMultiDcPlacementTest` compares with HCD 1.2's placement before the upgrade, not
  with DSE's (its rack layout is the one observed on a DSE 6.9 cluster).

**Questions**
* With HCD 1.2's `NetworkTopologyStrategy` as the oracle, is there evidence that DSE 6 places replicas identically
  where racks are fewer than replicas, which this layout cannot exercise?
* At `LOCAL_SERIAL` the test states DSE 6 commits to every replica of every data center: confirmed for both 6.8 and
  6.9, since the test shows only HCD 1.2's behaviour?

## Group notes
* P13 defines what every mixed-cluster test of the series exercises: real HCD 1.2 code at messaging version 11,
  in-JVM delivery, no gossip and no handshake between versions. DSE gossip and handshake rest on unit tests against
  captured bytes.
* No production file changes in P13 or P21 to make the harness work; the workarounds live in test code (system
  property pinning, the `Batch` assertion switch, the gossip-ordinals rebase, config check off).
* P21 depends on `TwoDataCenters` and `DseDialectTestBase` from P13, whose upgraded nodes run in `DSE_6_8`: `DSE_6_9`
  and SAI `ca` are not run by the mixed-cluster tests.
* Order: P13 (on P06), then P21 on the preview branch, which merges P14 to P19.
* The CI wiring of `jvm-dtest-dse` is part of neither patch.
