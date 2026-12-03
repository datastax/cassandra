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

# Reviewer triage guide: the in-place upgrade from DSE to HCD 2.0 (HCD-608)

This directory is a working aid for the review of the HCD-608 patch series. It is temporary: it lives on the feature
branch while the review runs and is deleted before the feature branch is merged into `main`.

The series is too large to read line by line with the same attention everywhere. This guide says, for each open
patch, how much risk it carries, where in the patch that risk is, why the existing code it modifies was written the
way it was, what can go wrong on a failure or a rollback, and how far its tests really exercise the risky part. The
aim is that reviewers spend their time on the patches and the methods where a mistake would cost the most.

It is a triage, not a review: it does not approve anything, and every statement in it is open to correction. A
reviewer who disagrees with a tier or a finding changes it in this directory, with a pull request against the feature
branch that touches only this directory.

## 1. How to use it

1. Read sections 2 to 6 of this page (ten minutes).
2. Review in the order of section 5, not in the order of the stack.
3. For a Tier 1 or Tier 2 patch, open its brief in the group file first, read "Where to look", "Modified or deleted
   existing code" and "Test integrity", and then read the flagged methods in the diff. Read the rest of the diff
   afterwards, as far as the tier deserves.
4. For a Tier 3 patch, confirm what the brief says (no production path changed, tests really run) and stop: five to
   ten minutes each. A Tier 3 brief is short: it leaves out "Where to look" and the sections that do not apply.
5. When you find something this guide missed, add it to section 8 as a rule. The remaining patches are then checked
   again against that rule.

Every brief has the same layout: the tier and what decides it; size and shape; gating (what switches the new
behaviour on, and what changes without DSE); where to look; modified or deleted existing code, with the history of
the original lines; failure and rollback risks; test integrity; questions for the reviewer. Each group file ends
with notes that span its patches. The briefs anchor by file, class and method, not by line number, because the
patches are rebased after each merge. "Not established" marks a point the code alone does not settle.

## 2. The tiers

A patch has the tier of its riskiest part; the brief says which files carry it and which can be skimmed. The tier
follows what the patch touches, never its size.

| Tier | Meaning | Open patches |
|---|---|---|
| 1 | Behaviour changes on data on disk (sstables, commit log, hints, system and schema tables, format versions), on the wire (message serialization, handshake, framing, gossip), on startup ordering or concurrency, or in existing code that also runs on clusters that never ran DSE | 22 |
| 2 | New upgrade-only logic behind a switch (a compatibility mode, DSE peers or DSE-written files): checks, refusals, tools. A mistake means a refused start or a refused operation, not silently damaged data | 8 |
| 3 | Tests, fixtures, documentation, isolated additions with no runtime path unless explicitly invoked | 7 |

The column "Without DSE" in section 4 answers a second question, independent of the tier: does the patch change
anything for a cluster that never ran DSE and never sets a DSE compatibility mode (`DSE_6_8`, `DSE_6_9`, `DSE_5_1`)?

* **yes**: an observable behaviour changes in every mode (section 6 lists each one);
* **minor**: only always-on plumbing with the same result (a mode check on a path, a helper that returns its
  argument), a log or refusal text, or one more line in `nodetool compatstatus`;
* **no**: nothing runs without the mode, or the patch has no production change.

## 3. The stack

Patches P00 to P05 are merged on the feature branch and are not covered here. The 37 open patches are stacked as
below; an arrow points from a patch to the patch it is based on. Only the patch at the bottom of a stack can be
merged, so the merge order follows the arrows even when the review order does not.

```mermaid
flowchart BT
    FEAT[feature branch]
    P09 --> FEAT
    P08 --> P09
    P10 --> P08
    P42 --> P10
    P11 --> P42
    P12 --> P11
    P18 --> P11
    P06 --> P12
    P07 --> P06
    P13 --> P07
    P14 --> P13
    P15 --> P14
    P16 --> P15
    P17 --> P16
    P19 --> P13
    P20 --> P19
    P26 --> P20
    PREVIEW[preview branch: all the DSE 6 server patches] --> FEAT
    P22 --> PREVIEW
    P23 --> P22
    P24 --> P23
    P25 --> P24
    P21 --> PREVIEW
    P40 --> PREVIEW
    P27 --> P25
    P28 --> P27
    P29 --> P28
    P30 --> P29
    P31 --> P30
    P32 --> P31
    P33 --> P32
    P34 --> P33
    P35 --> P34
    P36 --> P35
    P37 --> P36
    P38 --> P37
    P39 --> FEAT
    P41 --> FEAT
    classDef t1 fill:#f8d7da,stroke:#842029,color:#000
    classDef t2 fill:#fff3cd,stroke:#664d03,color:#000
    classDef t3 fill:#d1e7dd,stroke:#0f5132,color:#000
    class P06,P07,P08,P09,P10,P11,P12,P14,P15,P16,P18,P19,P20,P26,P29,P30,P31,P32,P33,P34,P38,P41 t1
    class P17,P22,P23,P25,P28,P35,P36,P37 t2
    class P13,P21,P24,P27,P39,P40,P42 t3
```

Red is Tier 1, yellow Tier 2, green Tier 3. The preview branch (pull request
[#2754](https://github.com/datastax/cassandra/pull/2754)) is not a patch: it holds the DSE 6 server patches P06 to
P20 and P26 together, so that the preflight tool, the two test-only patches and the DSE 5.1 series have a base. It is
never merged; the patches above it are rebased onto the feature branch once the server patches are in.

P41 is not DSE code: it changes `storage_compatibility_mode: UPGRADING` for every user, and the end of the upgrade from
DSE relies on it (the upgrade ends with a rolling restart to `UPGRADING`, then one to `NONE`). P42 rewords the texts of
P09, P08 and P10 that named `HCD_1` as the end of the upgrade; it sits on P10, under P11, and merges after P41.

The DSE 5.1 series (P27 to P38) sits on top of the whole DSE 6 series, and much of what it modifies was added by the
DSE 6 patches. Its briefs say so where it applies.

## 4. Every open patch

| Patch | Pull request | Group | Tier | Without DSE | What decides the tier |
|---|---|---|---|---|---|
| P06 | [#2741](https://github.com/datastax/cassandra/pull/2741), changes requested, answered in [#2855](https://github.com/datastax/cassandra/pull/2855), approved, then one more commit from review | [F](group-F.md) | 1 | yes | Parsing of every `system_auth.role_permissions` row in every mode; a background fill of the reverse permissions index after the first start without the mode; loading of index classes and `CREATE INDEX` in every mode |
| P07 | [#2742](https://github.com/datastax/cassandra/pull/2742) | [D](group-D.md) | 1 | yes | Sstable read path and the header every sstable writer is built with, in every mode |
| P08 | [#2744](https://github.com/datastax/cassandra/pull/2744), changes requested, answered in the same pull request | [C](group-C.md) | 1 | minor | Deletes DSE's commit log segments after the replay's flush; converts, writes and deletes hints files during the start |
| P09 | [#2743](https://github.com/datastax/cassandra/pull/2743), changes requested, answered in the same pull request | [E](group-E.md) | 1 | yes | One setting for the DSE 6 mode (`storage_compatibility_mode` `DSE_6_8`/`DSE_6_9`, `internode_compatibility_mode` removed) and the SAI on-disk version of every index file written in the mode, chosen from it; configuration loading of every node and the default SAI version selector |
| P10 | [#2745](https://github.com/datastax/cassandra/pull/2745), approved | [B](group-B.md) | 1 | yes | Internode message encoding; serializer, read and write paths that run on every node |
| P11 | [#2748](https://github.com/datastax/cassandra/pull/2748), one more test commit from review | [B](group-B.md) | 1 | yes | Handshake on both sides, framing, reconnection, and the handshake timeout of every node |
| P12 | [#2749](https://github.com/datastax/cassandra/pull/2749) | [B](group-B.md) | 1 | minor | Gossip state serialization, the echo and mark-alive path, the published messaging version |
| P13 | [#2751](https://github.com/datastax/cassandra/pull/2751) | [G](group-G.md) | 3 | no | Test harness and build scripts only |
| P14 | [#2752](https://github.com/datastax/cassandra/pull/2752), approved | [A](group-A.md) | 1 | minor | Schema pull and push answers; setup of the replicated system keyspaces at startup |
| P15 | [#2755](https://github.com/datastax/cassandra/pull/2755), changes requested, fixes in the same pull request | [A](group-A.md) | 1 | yes | Guards on startup, topology, repair and sstable operations (an incoming bulk load included) of every cluster; a schema-freeze test on every DDL |
| P16 | [#2757](https://github.com/datastax/cassandra/pull/2757) | [F](group-F.md) | 1 | minor | Two checks in the daemon startup sequence, one blocking after the node joined; a periodic cluster-wide read |
| P17 | [#2758](https://github.com/datastax/cassandra/pull/2758) | [F](group-F.md) | 2 | minor | A mode-only refusal at startup for traces of non-core DSE features and for index classes this software cannot load |
| P18 | [#2750](https://github.com/datastax/cassandra/pull/2750) | [B](group-B.md) | 1 | no | Port dialled by outbound connections, a TLS-only listener, no plain-text fallback |
| P19 | [#2753](https://github.com/datastax/cassandra/pull/2753), approved, then one more commit from review | [C](group-C.md) | 1 | yes | Batchlog replay loop and decoding of `system.paxos` rows, for every cluster |
| P20 | [#2756](https://github.com/datastax/cassandra/pull/2756) | [D](group-D.md) | 1 | minor | Serialization of read commands, responses, digests and partition updates with DSE peers |
| P21 | [#2763](https://github.com/datastax/cassandra/pull/2763) | [G](group-G.md) | 3 | no | Seven new in-JVM test classes |
| P22 | [#2759](https://github.com/datastax/cassandra/pull/2759) | [H](group-H.md) | 2 | no | New read-only offline tool, run only when invoked |
| P23 | [#2760](https://github.com/datastax/cassandra/pull/2760) | [H](group-H.md) | 2 | no | Schema and access-control checks inside the tool |
| P24 | [#2761](https://github.com/datastax/cassandra/pull/2761) | [H](group-H.md) | 3 | no | Reads JSON reports, writes one JSON file |
| P25 | [#2762](https://github.com/datastax/cassandra/pull/2762) | [H](group-H.md) | 2 | no | Never writes to the node, but its output protects open Paxos rounds on a rollback |
| P26 | [#2764](https://github.com/datastax/cassandra/pull/2764) | [D](group-D.md) | 1 | no | Decoding of stored DSE view mutations in commit log replay, batchlog replay and hints conversion |
| P27 | [#2781](https://github.com/datastax/cassandra/pull/2781) | [I](group-I.md) | 3 | no | Fixtures and test helpers |
| P28 | [#2782](https://github.com/datastax/cassandra/pull/2782) | [I](group-I.md) | 2 | minor | The new `DSE_5_1` value of `storage_compatibility_mode` (major 4 until P34): refused starts and settings; refactors shared DSE 6 code |
| P29 | [#2783](https://github.com/datastax/cassandra/pull/2783) | [I](group-I.md) | 1 | yes | Transaction log records, commit log segment handling, start refusals, one hints read path in every mode |
| P30 | [#2784](https://github.com/datastax/cassandra/pull/2784) | [I](group-I.md) | 1 | yes | Definitions of `system.local` and `system.peers` in every mode; row deserialization; startup order |
| P31 | [#2785](https://github.com/datastax/cassandra/pull/2785) | [I](group-I.md) | 1 | yes | Opens the pre-4.0 wire path to the DSE 5.1 mode; decoding of stored batch and Paxos rows at versions 10 and 11 outside the modes |
| P32 | [#2786](https://github.com/datastax/cassandra/pull/2786) | [I](group-I.md) | 1 | minor | Handshake version choice, gossip states, TLS port choice, no plain-text fallback, for `DSE_5_1` |
| P33 | [#2787](https://github.com/datastax/cassandra/pull/2787) | [I](group-I.md) | 1 | minor | Startup refusals before the schema loads and after the node joined; row-filter deserialization, `GRANT`; a durable record that makes a node fill the reverse permissions index after the switch to `UPGRADING` |
| P34 | [#2788](https://github.com/datastax/cassandra/pull/2788) | [I](group-I.md) | 1 | yes | Sstable write path: version selection, component layouts, deletion-time encoding; `DSE_5_1` becomes the `me` writer (major 3) |
| P35 | [#2789](https://github.com/datastax/cassandra/pull/2789) | [J](group-J.md) | 2 | no | Offline, read-only inspection of DSE 5.1 nodes in the tool |
| P36 | [#2790](https://github.com/datastax/cassandra/pull/2790) | [J](group-J.md) | 2 | no | DSE 5.1 schema checks and report aggregation in the tool |
| P37 | [#2791](https://github.com/datastax/cassandra/pull/2791) | [J](group-J.md) | 2 | minor | Read-only rollback check and the DSE 5.1 path of the Paxos rollback |
| P38 | [#2806](https://github.com/datastax/cassandra/pull/2806) | [I](group-I.md) | 1 | minor | Hints write path: file version, messaging version of buffered hints, hints refused before buffering |
| P39 | [#2807](https://github.com/datastax/cassandra/pull/2807) | K (section 7) | 3 | no | Documentation only |
| P40 | [#2817](https://github.com/datastax/cassandra/pull/2817) | [E](group-E.md) | 3 | no | One test class and fixture notes |
| P41 | not opened yet | [E](group-E.md) | 1 | yes | The limit of the deletion and expiration times every node creates in `UPGRADING`, a stock storage mode: TTLs past 2038 refused or capped until `NONE` |
| P42 | not opened yet | [E](group-E.md) | 3 | no | Log, refusal, marker and yaml texts of P09, P08 and P10, and their tests |

## 5. Recommended review order

The review order front-loads the patches that can affect a cluster that never ran DSE, then the rest of Tier 1. The
merge order stays the order of the stack (section 3), so some patches will be reviewed before the ones below them are
merged; that is intended.

1. **Read first, as background (30 minutes):** the brief of P13 in [group G](group-G.md). It says what the
   mixed-cluster tests of the whole series really run, which every "Test integrity" note below depends on.
2. **Tier 1 with a behaviour change in every mode, DSE 6 series:** P41 (deletion times in `UPGRADING`, no DSE code:
   read it first, it is short), P10, P11 (wire), P07 (sstable read), P19 (batchlog, Paxos), P06 (permissions,
   indexes), P15 (guards), P09 (configuration loading, SAI version selector).
3. **Tier 1, rest of the DSE 6 series:** P08, P12, P18, P14, P16, P20, P26. Read P14 with P15: the briefs explain
   why neither is complete without the other.
4. **Tier 1, DSE 5.1 series:** P30, P29, P34 (each changes something without DSE), then P31, P32, P33 read together
   at the state of P33 (the three swap gates back and forth; P31 changes something without DSE too), then P38.
5. **Tier 2:** P25 first (its `PaxosRollback` planning methods deserve Tier 1 depth), then P17, P28, P22, P23, P35,
   P36, P37.
6. **Tier 3, time-boxed:** the rest of P13 (its brief was read in step 1), P21, P24, P27, P40, P42, P39.

## 6. What changes for a cluster that never ran DSE

These are the observable changes that apply outside the DSE compatibility modes (any `storage_compatibility_mode` but
`DSE_6_8`, `DSE_6_9` and `DSE_5_1`; `HCD_1` is the default), as established from the code of each patch. They are the
first thing to confirm or refute; the briefs give the methods.

* **P06.** Unknown permission names and unknown resource types in `system_auth.role_permissions` are skipped with a
  warning instead of raising an exception. `UPDATE` with `TRUNCATE` on a data resource is read as `MODIFY`, and either
  alone is dropped; rows of unknown resource types no longer appear in `LIST PERMISSIONS`. `REVOKE MODIFY` on a data
  resource also removes stored `UPDATE` and `TRUNCATE` names, with a client warning when one was held alone. `GRANT` and
  `REVOKE` no longer fail on a row with no permissions. The DSE 6.8 class name of SAI resolves to SAI, and
  `CREATE CUSTOM INDEX` naming it (ignoring case) is refused; a missing `com.datastax.bdp.*` index class gets its own
  refusal text. `CassandraAuthorizer.setup` and every `revokeAllOn` (a dropped keyspace, table, function or role) look
  up whether `role_permissions` has DSE's `grantables` column (from P33 on, also make one local read of
  `system."IndexInfo"`); on such a cluster neither is found, so no fill runs and the reverse index is read as before.
  `NoopIndex` and `IndexMetadata.validate` are as before the series.
* **P07.** A view sstable whose header names an unknown non-static column `.<c>`, where `<c>` is a view primary-key
  column that is a regular column of the base table, of the same type, is read with DSE's hidden-column liveness rule
  instead of being refused with an unknown-column error. Other unknown columns starting with `.` are still refused,
  with a new message. The header of every sstable written from such an input drops that column.
* **P09.** `Version.Selector.DEFAULT` now reads `DatabaseDescriptor.getConfiguredStorageCompatibilityMode()` at each
  call, with the same result outside the DSE 6 mode. `nodetool compatstatus` (P02) prints "Storage compatibility mode"
  first and no "Internode compatibility mode" line, its "DSE 6 peers on record" line names
  `storage_compatibility_mode <mode>` in its parenthesis, a server without the attributes is reported on a "Storage
  compatibility mode" line, and its description names the storage mode only; the MBean attribute
  `InternodeCompatibilityMode` (P02) is gone. A `cassandra.yaml` holding `internode_compatibility_mode`, a key added by
  P02, is refused at startup, and `-Dcassandra.internode_compatibility_mode` is no longer read. These change P02, merged
  on the feature branch only, not a released behaviour.
* **P10.** The post-4.0 message serializer obtains the payload serializer through a lookup that falls back to the
  request's callback when the verb has none. Below version 4.0 the codec entry points raise an error even with
  assertions disabled.
* **P11.** When the handshake times out before a first message arrived, the socket is now closed; before, the
  timeout raised a null pointer exception and left it open. The handshake `Initiate` message compares the requested
  version in `equals`. A new MBean attribute lists DSE peers (empty without the mode), and `nodetool compatstatus`
  prints one more line for it.
* **P15.** The guarded operations (decommission, move, rebuild, repair, removenode and its force, assassinate, bootstrap
  resume, `nodetool join` before the bootstrap completes, upgradesstables, recompress_sstables, refresh, import, an
  incoming bulk load (`sstableloader`), resetlocalschema, and a switch of `paxos_variant` to a v2 variant) call an
  upgrade-in-progress test that is also true without the mode when a peer is recorded at a messaging version of 11 or
  less, or 256 or more; the same test refuses a bootstrap or a replacement at startup. While it is true, a node without
  the mode refuses removenode, its force and assassinate whatever the node removed. The join refusal of the shadow round
  runs in every mode. Every DDL evaluates the schema-freeze test; the wrapper that can refuse it applies only in the DSE
  6 mode without `cassandra.storage_compatibility_mode.allow_ddl`. On a supported cluster without DSE the test stays
  false: nodes of this software gossip version 110 (12 in the mode), HCD 1.x nodes gossip 100 to 102, a handshake
  records 12 to 255, and a peer this node has neither gossiped with nor connected to has no entry. The one exception is
  a node of either line started with the deprecated `ds.current_messaging_version` property at 10 or 11. The test is
  ungated on purpose: a node without the mode that gossips with upgraded nodes learns the DSE `NET_VERSION` of the DSE
  nodes still in the cluster and stays guarded; a new node is checked separately against the gossip states of its shadow
  round.
* **P19.** A batch is kept and skipped until the next start, instead of ending the replay cycle, when its mutations
  fail to decode with a runtime error or an assertion, or when its version is missing, is not 4 bytes or is an unknown
  value of the DSE range. A batch stored below version 4.0 that fails with an I/O error is kept instead of dropped; an
  I/O error or an unknown table in a batch stored at 4.0 or later still drops it. A batch with no mutations is
  removed. A Paxos row with no ballot yields no commit state (`getCommitState` returns null).
* **P29.** A missing hints statistics file is logged at WARN instead of ERROR. A start outside the DSE modes is refused
  when a DSE 5.1 upgrade marker or peers record is present.
* **P30.** `system.local` and `system.peers` record five DSE 5.1 columns as dropped columns in every mode. That adds
  ten rows (five per table) to `system_schema.dropped_columns`, deleted and rewritten at every start, and changes
  `DESCRIBE … WITH INTERNALS` of both tables.
* **P31.** Batch and Paxos rows stored at messaging versions 10 and 11 are decoded at version 4.0 outside the modes
  and in the DSE 5.1 mode; before, they were decoded at their stored version. The DSE 6 mode keeps the pre-4.0 layout
  for them.
* **P41.** In `storage_compatibility_mode: UPGRADING` a node keeps the 2038 limit of the deletion and expiration times
  it creates (`CellData.getVersionedMaxDeletiontionTime`): a TTL that would expire after 2038-01-19, and every write to
  a table whose `default_time_to_live` is longer than about 11.1 years, is refused (`expiration_date_overflow_policy`
  `REJECT`, the default) or capped (`CAP`, `CAP_NOWARN`) until the node runs `NONE`. Before, `UPGRADING` lifted the
  limit once the cluster's minimum messaging version allowed it, which in this code base is always, so a cluster
  already in `UPGRADING` that accepts such TTLs today refuses them after the change. Data already written past 2038 is
  read as before; offline tools and clients still run as `NONE`.
* **P34.** The bloom filter of a legacy-format sstable, when rebuilt, is saved in the old layout: the assertion that
  forbade writing it is removed. (`StorageCompatibilityMode.DSE_5_1`, added by P28, becomes major 3 here; it turns the
  DSE 5.1 mode on by itself, so it changes nothing for a cluster that never sets it.)

Changes that the briefs class as minor (same result, text only) are listed under "Gating" in each brief.

## 7. Observations across the series

**What plays the DSE side in the tests.** No test in the series runs a DSE process. The evidence is of three kinds,
and each brief says which one a test uses:

* files written by real DSE nodes and committed as fixtures (sstables, commit log segments, hints, system tables):
  the strongest evidence, used by P07, P27 and the patches that read those fixtures;
* bytes captured from real DSE nodes on the wire (P10, P11, the DSE 5.1 messaging patches);
* this software playing both sides: the in-JVM mixed cluster of P13 runs HCD 1.2 nodes at messaging version 11, with
  messages delivered in the JVM, so handshake, framing, connections and gossip are not exercised, and those nodes are
  not classified as DSE peers. Round trips through the serializers under test are in this category too.

Where a behaviour of DSE itself matters (what DSE reads after a rollback, what a DSE coordinator accepts), the
repository cannot prove it. Those points are marked "not established" in the briefs and rest on upgrade runs against
real DSE clusters, which are outside this repository.

**The mixed-cluster tests are in no CI pipeline of this repository.** P13 takes every class declared `public class …
extends DseDialectTestBase` out of the regular in-JVM test split, by a source match in `.build/run-tests.sh`, and runs
them only under a new test type, `jvm-dtest-dse`. No Jenkinsfile, CircleCI configuration or workflow of the repository
calls that type, and nothing in the build files builds the HCD 1.2 jar the tests need
(`test/bin/build-hcd12-dtest-jar.sh` is run by hand); without the jar the `jvm-dtest-dse` target fails at once, and a
run of one class by hand (`test-jvm-dtest-some`, an IDE) skips it. That is 9 classes at P13, 14 on the preview branch
and 21 with P21. The DSE tests that need no HCD 1.2 node stay in the regular targets. The `ds/Jenkinsfile` delegates to
an external pipeline library, so what the pull request gate runs cannot be read from this repository; someone with
access to it should check whether a `jvm-dtest` stage exists and whether these classes are run, skipped or absent.
Wiring them takes three steps, modelled on the upgrade tests: build the jar in the `jvm-dtest-dse` case of
`.build/run-tests.sh`, add the type to `.jenkins/Jenkinsfile`, and add the stage to the external library (the jar needs
a JDK 11 and access to the `hcd-1.2.3` branch; the type supports no splits).

**Earlier decisions that the series reverses on purpose.** Each is stated by its patch; the reviewer should confirm
the reason still holds:

* P09 removes the setting `internode_compatibility_mode` of P02 (merged), its pairing with
  `storage_compatibility_mode: HCD_1`, its property `cassandra.internode_compatibility_mode`, its MBean attribute and
  its `compatstatus` line, and renames the three `cassandra.internode_compatibility_mode.<name>` properties of P02 and
  P05 to `cassandra.storage_compatibility_mode.<name>`; a `cassandra.yaml` that still holds the key is refused at
  startup;
* P08 deletes replayed DSE commit log segments even when they hold mutations of unknown tables, against the
  keep-the-segment rule of CNDB-15916;
* P10 drops the reconciliation flag towards DSE replicas, giving up the protection of CASSANDRA-19018 for SAI reads
  above consistency level ONE during the upgrade;
* P12 replaces the pre-4.0 gossip translation of HCD-241, stops sending all of the node's own states to DSE peers
  (CASSANDRA-19983) and repeats echo requests in the mode (CASSANDRA-18866);
* P18 and P11 bring back code removed by CASSANDRA-18314 (legacy port selection, legacy framing);
* P34 writes the old bloom filter layout (CASSANDRA-17056) and replaces the zero-delta LIVE deletion time of
  CNDB-17045 in old-format sstables;
* P38 makes the messaging version of a hints file depend on the storage mode, where it depended only on the hints
  version since CASSANDRA-6230.

**Existing tests changed on purpose.** No brief reports an assertion weakened by accident. The deliberate changes to
check: P12 (`EndpointStateDeserializationEdgeCasesTest` expectations reversed, one `EndpointStateIndexStatusTest`
assertion inverted), P16 (`Dse6GossipTest` and `Dse6ResourceIndexFillTest` need a new property to restart one node at a
time), P23 (the list of threads the tool may leave behind grows from 1 to 12), P28 (one startup-check test narrowed),
P31 and P33 (assertions of earlier patches of the series reversed with the behaviour), P09 (the tests of P02 for the
removed setting, its property and its pairing deleted or replaced), P06 (the case of a fill stopping before its next
write at drain removed with the drain checks).

**Rollback.** Several patches state that returning a node to DSE after this code ran loses something or needs a manual
step: hints not yet dispatched (P08), replayed batches (P19), views to rebuild (P07), sstables and commit log segments
DSE 5.1 cannot read (P29). Moving forward, nothing is left to do by hand for the reverse permissions index: each node
fills it after its first start outside the mode, that is after the switch to `UPGRADING` (P06); after an upgrade from
DSE 5.1, each node that ran in the DSE 5.1 mode does (P33). The briefs list these under "Failure and rollback risks";
the operator documents of P39 are where they must also appear.

**Patches to read together.** P14 with P15; P31, P32 and P33; P12 and P18 (siblings on P11 that both edit
`DseHandshakeTest`). One point spans P10, P11 and P12: P10's refusal of verbs a DSE peer does not know reads the peer's
version through a call that caps it at the current version, so it would miss a peer stored at DSE's own version (256 or
more). It does not, as the series stands: from P12 every writer stores a DSE peer at 10 or 11 (gossip, both directions
of the handshake, the seeding from a stored DSE 6 release), and for a peer not yet seen the refusal at serialization
time, on the connection negotiated at 11, stops the message before any byte is written. The check relies on P12's
mapping, which `DseGossipTest` pins.

**The end of the upgrade.** The upgrade from DSE ends with a rolling restart from the DSE mode to `UPGRADING`, then one
to `NONE`; the texts of the series name `UPGRADING` as the mode to switch to (P42 for those of P09, P08 and P10, a
commit of their own in the other patches). A node's first start in `UPGRADING` writes commit log segments of version 110
before its other startup checks run, so it can no longer start in the DSE mode (`StartupChecks.checkDse6Artefacts`
refuses them): that start is the node's point of no return. The DSE 5.1 code still offers a way back to its mode after a
run outside it (`Dse51ColumnTypes.startRefusal`, the rewrite at `me` named by `checkDse6Artefacts`), which the operator
documents no longer offer; see the P34 and P36 briefs.

**Group K, P39.** Documentation only, Tier 3: six operator documents and no code, test or build change. The check
that matters is not in the diff: every rollback consequence and every refusal text the other briefs list should be
found in those documents.

## 8. Rules found during review

When a reviewer finds a rule of the existing code that this guide did not apply, it is added here: the rule in up to
three lines, then a line `Found in <Pnn> by <reviewer>, <date>. Re-checked: <patches, or "pending">.`, continued as
needed. The patches not yet reviewed are checked again against it. A rule a later review finds again gets a line
`Found again in <Pnn> by <reviewer>, <date> (<what>).`, followed by the re-check it needs. Format:

```
R<n>. <the rule, in up to three lines>
Found in <Pnn> by <reviewer>, <date>. Re-checked: <patches, or "pending">.
```

Each rule below was drawn from a change requested in review. A re-check reads the production code of every open patch
not yet reviewed: P07 to P38 and P40 except P10 and P14 (P13, P21, P27 and P40 have no production code). The DSE 6
patches were re-checked on 2026-12-01 before P23 to P25 were rebuilt, and P23 again after its rebuild; the DSE 5.1
patches, P27 to P38, on 2026-12-01 as rebuilt after the P06 review. R6 to R9 were checked on 2026-12-02 against the
patches as rebuilt after the P15 review: P07 to P38 and P40 except P10, P14 and P15. P08's answer to its review and
the patches rebuilt after it have not been re-checked against R1 to R9, nor have P09's answer to its review, P06's
commit after its approval, P19's commit after its approval, the commits that name `UPGRADING` as the end of the upgrade,
P11's test commit from review, P41, P42 and the patches rebuilt after them. A candidate is a question
in the brief of its patch, not a finding.

R1. Keep no state and no reporting surface (a list, a file kept on disk, a JMX attribute, a `nodetool` line, a
periodic log) for something that no decision of the code or of the runbook reads: a WARN when the case is met is
enough, and the preflight tool inspects the data before the upgrade.
Found in P06 by Jeremiah, 2026-11-30. Re-checked: P07–P38 and P40 but P10 and P14, arguable candidates in P16, P17 and
P33, see those briefs (P33 also turns the scan for lone DSE 6 write grants off in `DSE_5_1`).
Found again in P08 by Zhao, 2026-12-02 (a replayed DSE segment renamed `<name>.replayed` and kept, read by nothing,
deleted by hand at a rollback and when the mode is left). Re-checked for a file kept on disk: pending (one
candidate already noted in P30, see its brief).

R2. No runtime path for a case the preflight tool or a startup check already refuses: no no-op stand-in, no fallback
that lets it run. A second refusal of the same case is kept only for what the first one cannot see, says what that is,
and applies the same test.
Found in P06 by Jeremiah, 2026-11-30. Re-checked: P07–P38 and P40 but P10 and P14, arguable candidates in P16, P17, P26
and P33, see those briefs. The two of P23 (a stale text and a looser test of index classes than the startup check) are
answered by its rebuild.

R3. Write what DSE itself writes for the same statement or the same data: no other stored form in a table, a file or
an sstable that DSE nodes read during the upgrade or after a rollback.
Found in P06 by Jeremiah, 2026-11-30. Re-checked: P07–P38 and P40 but P10 and P14, a candidate in P07, and arguable ones
in P08, P30 and P33, see those briefs.
Found again in P06 by Jeremiah, 2026-12-02 (`GRANT ALL` and a creator's permissions wrote `MODIFY` over a row holding
DSE's `UPDATE` + `TRUNCATE`, and a DSE node's `REVOKE UPDATE` or `REVOKE TRUNCATE` leaves `MODIFY` in place; they now
leave the pair, but still write `MODIFY` over a lone name or an empty read, see the P06 brief). Re-checked for the
other writers of `system_auth` rows in the modes: pending (P33's grants in the DSE 5.1 mode).

R4. What a node can do by itself during the upgrade or when it ends (fill a table, derive a setting it already checks)
is done by the node, not left as a manual step of the runbook.
Found in P06 by Jeremiah, 2026-11-30. Re-checked: P07–P38 and P40 but P10 and P14, an arguable candidate in P34 (the one
in P09 is answered by its review), see that brief.
Found again in P08 by Zhao, 2026-12-02 (the two manual deletions of the `*.log.replayed` files, at a rollback and when
the mode is left: the node now deletes the segment after the replay's flush).
Found again in P09 by Jeremiah, 2026-12-02 (the SAI on-disk version set by hand in `jvm-server.options`, which the node
derived from the DSE release and checked, and `internode_compatibility_mode`, whose `DSE_6` the node refused without
`storage_compatibility_mode: HCD_1`: one setting now implies both). Re-checked for a value the operator sets and the
node checks against another setting: pending.

R5. Case-insensitive matching of names builds both sides with the same call (the same `toLowerCase` or `toUpperCase`
on the key and on the lookup, or `equalsIgnoreCase`); no literal lowered or upper-cased by hand on one side only.
Found in P06 by Jeremiah, 2026-11-30. Re-checked: P07–P38 and P40 but P10 and P14, candidates in P22 and P23, carried
unchanged into P35 and P36, see their briefs; no new one in the DSE 5.1 patches.

R6. A guard does not key on a clock or a timestamp that the guarded operation, or a failed attempt of it, itself
refreshes: a refused or failed try must not postpone the next one.
Found in P15 by Zhao, 2026-12-02. Re-checked: P07–P38 and P40 but P10, P14 and P15, no candidate (the clocks the other
patches add pace retries or warnings, in `DseEchoRetries`, `BatchlogManager` and the preflight tool, not a guard; the
wait of P16's access-control check has a deadline fixed at its start).

R7. No new tunable threshold (a property, its default, a startup check of it) where the stock safety checks of the
operation and the operator's confirmation already apply, as they do for `removenode` in any cluster.
Found in P15 by Zhao, 2026-12-02. Re-checked: P07–P38 and P40 but P10, P14 and P15, no candidate (the one other new
tunable of a server operation, `dse_restrictions_check_wait_seconds` of P16, bounds the retries of a read that fails
closed).

R8. A refusal applied to one entry point of an operation applies to every entry point with the same effect:
`nodetool import`, `nodetool refresh` and an incoming bulk load (`sstableloader`) all add sstables to a node.
Found in P15 by Zhao, 2026-12-02. Re-checked: P07–P38 and P40 but P10, P14 and P15, arguable candidates in P07 and
P34, see those briefs.

R9. A guard that cannot observe the state it decides on refuses instead of guessing, and its text names where the
operation can run (a node without the mode cannot tell a DSE node that is down from one that is up).
Found in P15 while answering its review, 2026-12-02. Re-checked: P07–P38 and P40 but P10, P14 and P15, arguable
candidates in P31 and P33, see those briefs.

## 9. Keeping the guide current

* A brief describes its patch at the time it was written. When a patch changes after review comments, its brief is
  refreshed in the same round; when a patch is merged, its row in section 4 is marked merged and its brief stays for
  reference until this directory is deleted. An approval, or a request for changes and the pull request that answers it,
  is noted next to the pull request in section 4 and at the top of the brief. A patch rebuilt because a patch below it
  changed gets a **Rebuilt:** line at the top of its brief that says what changed.
* Statements marked "not established" are open questions, not findings. Answer them in the pull request of the patch
  and update the brief.
* Commit ids in the history notes are those of the product history (`main` and Apache Cassandra) and do not change.
  Patches of this series are cited by label, because their commits are rewritten at each rebase.
