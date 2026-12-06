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
patch, how much risk it carries, what to look at first, what the simplification of the series removed from it and
where that behaviour lives now, and how far its tests exercise the risky part. The aim is that reviewers spend their
time on the patches and the methods where a mistake would cost the most.

It is a triage, not a review: it does not approve anything, and every statement in it is open to correction. A
reviewer who disagrees with a tier or a finding changes it in this directory, with a pull request against the feature
branch that touches only this directory.

## 1. How to use it

1. Read sections 2 to 7 of this page (fifteen minutes).
2. Review in the order of section 5, not in the order of the stack.
3. For a Tier 1 or Tier 2 patch, open its brief in the group file, read "Look at first" and "Removed in the
   simplification", then read the flagged methods in the diff. Read the rest of the diff afterwards, as far as the
   tier deserves.
4. For a Tier 3 patch, confirm what the brief says (no production path changed, tests really run) and stop: five to
   ten minutes each.
5. When you find something this guide missed, add it to section 9 as a rule. The remaining patches are then checked
   again against that rule.

Every brief has the same layout: the tier and what decides it, whether anything changes without DSE, the size and the
base; what the patch does; what to look at first; what the simplification removed and where that behaviour lives now
(an operator document, another patch, a fix on `main`, or nowhere because nothing needs it); the tests and what they
really exercise; open questions. Each group file ends with notes that span its patches. The briefs anchor by file,
class and method, not by line number, because the patches are rebased after each merge. "Not established" marks a
point the code alone does not settle.

## 2. The tiers

A patch has the tier of its riskiest part. The tier follows what the patch touches, never its size.

| Tier | Meaning | Open patches |
|---|---|---|
| 1 | Behaviour changes on data on disk (sstables, commit log, hints, system and schema tables, format versions), on the wire (message serialization, handshake, framing, gossip), on startup ordering or concurrency, or in existing code that also runs on clusters that never ran DSE | 20 |
| 2 | New upgrade-only logic behind a switch (a compatibility mode, DSE peers or DSE-written files): checks, refusals, tools. A mistake means a refused start or a refused operation, not silently damaged data | 9 |
| 3 | Tests, fixtures, documentation, isolated additions with no runtime path unless explicitly invoked | 7 |

The column "Without DSE" in section 4 answers a second question, independent of the tier: does the patch change
anything for a cluster that never ran DSE and never sets a DSE compatibility mode (`DSE_6_8`, `DSE_6_9`, `DSE_5_1`)?

* **yes**: an observable behaviour changes in every mode (section 6 lists each one);
* **minor**: only always-on plumbing with the same result (a mode check on a path, a helper that returns its
  argument), a log or refusal text, or one more line in `nodetool compatstatus`;
* **no**: nothing runs without the mode, or the patch has no production change.

## 3. The stack

Patches P00 to P05, P09 and P43 are merged on the feature branch and are not covered here (P09 and P43 keep a short
note in [group E](group-E.md)). The open patches are stacked as below; an arrow points from a patch to the patch it is
based on. Only the patch at the bottom of a stack can be merged, so the merge order follows the arrows even when the
review order does not.

```mermaid
flowchart BT
    FEAT[feature branch]
    MAIN[main]
    P08 --> FEAT
    P10 --> P08
    P42 --> P10
    P11 --> P42
    P44a --> P11
    P44b --> P44a
    P44c --> P44b
    P12 --> P44c
    P18 --> P44c
    P06 --> P12
    P13 --> P06
    P14 --> P13
    P15 --> P14
    P16 --> P15
    P17 --> P16
    P19 --> P13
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
    FIXES[seven standalone fixes, section 8] --> MAIN
    classDef t1 fill:#f8d7da,stroke:#842029,color:#000
    classDef t2 fill:#fff3cd,stroke:#664d03,color:#000
    classDef t3 fill:#d1e7dd,stroke:#0f5132,color:#000
    class P06,P08,P10,P11,P12,P14,P15,P18,P19,P29,P30,P31,P32,P33,P34,P38,P41,P44a,P44b,P44c t1
    class P16,P17,P22,P23,P25,P28,P35,P36,P37 t2
    class P13,P21,P24,P27,P39,P40,P42 t3
```

Red is Tier 1, yellow Tier 2, green Tier 3. P41 is based on the feature branch as it was before P09 and P43 were merged;
its rebase onto the current one meets P09's change of `CellData.getVersionedMaxDeletiontionTime`. The preview branch
(pull request [#2754](https://github.com/datastax/cassandra/pull/2754)) is not a patch: it holds the DSE 6 server
patches P08 to P19, with P42 and P44a to P44c, together, so that the preflight tool, the two test-only patches and the
DSE 5.1 series have a base. It is never merged; the patches above it are rebased onto the feature branch once the server
patches are in.

P44a, P44b and P44c come from the simplification of the series and sit between P11 and P12 ([group D](group-D.md)).
P44a is a pure refactor: one mode API (`storage_compatibility_mode` alone; `InternodeCompatibilityMode` is gone) and
the DSE startup checks and configuration moved out of `StartupChecks` and `DatabaseDescriptor` into classes of their
own. P44b removes or simplifies code of the patches already merged on the feature branch (P02 to P05, P09), which can
no longer be changed in place. P44c makes the cuts in the commit log, codec and handshake code of P08, P10 and P11, so
that those three patches stay as they were reviewed. Every later patch was rebuilt on top of them.

P41 is not DSE code: it changes `storage_compatibility_mode: UPGRADING` for every user, and the end of the upgrade
from DSE relies on it (a rolling restart to `UPGRADING`, then one to `NONE`). P42 rewords the read-guard text of P10
that named `HCD_1` as the end of the upgrade; it sits on P10, under P11, and merges after P41.

The DSE 5.1 series (P27 to P38) sits on top of the whole DSE 6 series, and much of what it modifies was added by the
DSE 6 patches. Its briefs say so where it applies.

## 4. Every open patch

"Production" counts the lines the patch adds and removes in `src/java` and `tools/dsepreflight/src`, against its base;
tests are not counted.

| Patch | Pull request | Group | Tier | Without DSE | Production | What decides the tier |
|---|---|---|---|---|---|---|
| P06 | [#2741](https://github.com/datastax/cassandra/pull/2741) | [F](group-F.md) | 1 | yes | +516 / −76 | Parsing of every `system_auth.role_permissions` row in every mode; a background fill of the reverse permissions index after the first start without the mode; the DSE 6.8 SAI class name in schema loading and `CREATE INDEX` |
| P08 | [#2744](https://github.com/datastax/cassandra/pull/2744) | [C](group-C.md) | 1 | minor | +167 / −6 | Deletes DSE's commit log segments after the startup replay; loads, dispatches and deletes DSE's hints files in place through the stock hints path |
| P10 | [#2745](https://github.com/datastax/cassandra/pull/2745) | [B](group-B.md) | 1 | minor | +1,821 / −124 | Internode message header and the version 11 serializer branches on the read and write paths of every node |
| P11 | [#2748](https://github.com/datastax/cassandra/pull/2748) | [B](group-B.md) | 1 | yes | +2,101 / −57 | Handshake on both sides, framing, reconnection, and the handshake timeout of every node |
| P12 | [#2749](https://github.com/datastax/cassandra/pull/2749) | [B](group-B.md) | 1 | yes | +603 / −125 | Gossip state serialization, digest handlers and the echo of mark-alive, in every mode |
| P13 | [#2751](https://github.com/datastax/cassandra/pull/2751) | [G](group-G.md) | 3 | no | 0 | Test harness and build scripts only |
| P14 | [#2752](https://github.com/datastax/cassandra/pull/2752) | [A](group-A.md) | 1 | minor | +242 / −9 | Answers to schema pulls and pushes in the mode; setup of the replicated system keyspaces at startup |
| P15 | [#2755](https://github.com/datastax/cassandra/pull/2755) | [A](group-A.md) | 1 | yes | +341 / −39 | Guards of every cluster while a DSE peer is known (startup, shadow round, topology, repair, refresh, import, bulk load, `paxos_variant`); the schema and role freeze test on every statement |
| P16 | [#2757](https://github.com/datastax/cassandra/pull/2757) | [F](group-F.md) | 2 | minor | +182 / −4 | A startup refusal in the DSE 6 mode, reading this node's replica of `role_permissions` and the schema before the join |
| P17 | [#2758](https://github.com/datastax/cassandra/pull/2758) | [F](group-F.md) | 2 | minor | +156 / −48 | A startup refusal in the DSE 6 mode on traces of non-core DSE features and materialized views |
| P18 | [#2750](https://github.com/datastax/cassandra/pull/2750) | [B](group-B.md) | 1 | no | +166 / −4 | Port dialled by encrypted outbound connections, a TLS-only listener, no plain-text fallback to DSE peers |
| P19 | [#2753](https://github.com/datastax/cassandra/pull/2753) | [C](group-C.md) | 1 | yes | +22 / −8 | Decoding of `system.batches` and `system.paxos` rows at their stored version, in every mode |
| P21 | [#2763](https://github.com/datastax/cassandra/pull/2763) | [G](group-G.md) | 3 | no | 0 | Five in-JVM test classes |
| P22 | [#2759](https://github.com/datastax/cassandra/pull/2759) | [H](group-H.md) | 2 | no | +2,284 / −3 | New read-only offline tool, run only when invoked |
| P23 | [#2760](https://github.com/datastax/cassandra/pull/2760) | [H](group-H.md) | 2 | no | +1,439 / −30 | Schema and access-control checks inside the tool |
| P24 | [#2761](https://github.com/datastax/cassandra/pull/2761) | [H](group-H.md) | 3 | no | +458 / −10 | Reads JSON reports, writes one JSON file |
| P25 | [#2762](https://github.com/datastax/cassandra/pull/2762) | [H](group-H.md) | 2 | no | +1,703 / −27 | Never writes to the node, but its output protects open Paxos rounds on a rollback |
| P27 | [#2781](https://github.com/datastax/cassandra/pull/2781) | [I](group-I.md) | 3 | no | 0 | Fixtures and test helpers |
| P28 | [#2782](https://github.com/datastax/cassandra/pull/2782) | [I](group-I.md) | 2 | minor | +232 / −72 | The new `DSE_5_1` value of `storage_compatibility_mode`: refused starts and settings |
| P29 | [#2783](https://github.com/datastax/cassandra/pull/2783) | [I](group-I.md) | 1 | yes | +137 / −108 | Transaction logs and commit log segments in `DSE_5_1`; one upgrade marker for both upgrades; one hints read path in every mode |
| P30 | [#2784](https://github.com/datastax/cassandra/pull/2784) | [I](group-I.md) | 1 | yes | +62 / −0 | Definitions of `system.local` and `system.peers` in every mode (five dropped columns) |
| P31 | [#2785](https://github.com/datastax/cassandra/pull/2785) | [I](group-I.md) | 1 | yes | +298 / −125 | Opens the pre-4.0 wire path to `DSE_5_1`; decoding of stored batch and Paxos rows at versions 10 and 11 outside the DSE 6 mode |
| P32 | [#2786](https://github.com/datastax/cassandra/pull/2786) | [I](group-I.md) | 1 | minor | +70 / −50 | Handshake version choice, gossip states and TLS port for `DSE_5_1`; one handshake rule of both DSE modes |
| P33 | [#2787](https://github.com/datastax/cassandra/pull/2787) | [I](group-I.md) | 1 | minor | +81 / −16 | Row-filter deserialization; a start refused on an unwritable file that decides the fill of the reverse permissions index |
| P34 | [#2788](https://github.com/datastax/cassandra/pull/2788) | [I](group-I.md) | 1 | yes | +545 / −54 | Sstable write path of big `me`; the old bloom filter layout written in every mode |
| P35 | [#2789](https://github.com/datastax/cassandra/pull/2789) | [J](group-J.md) | 2 | no | +587 / −124 | Offline, read-only inspection of DSE 5.1 nodes in the tool |
| P36 | [#2790](https://github.com/datastax/cassandra/pull/2790) | [J](group-J.md) | 2 | no | +159 / −33 | DSE 5.1 schema and access-control checks in the tool |
| P37 | [#2791](https://github.com/datastax/cassandra/pull/2791) | [J](group-J.md) | 2 | no | +1,003 / −91 | Read-only rollback check and the DSE 5.1 path of the Paxos rollback |
| P38 | [#2806](https://github.com/datastax/cassandra/pull/2806) | [I](group-I.md) | 1 | minor | +671 / −12 | Hints write path in `DSE_5_1`: file version, messaging version of buffered hints, refusal before buffering |
| P39 | [#2807](https://github.com/datastax/cassandra/pull/2807) | K (section 7) | 3 | no | 0 | Documentation only |
| P40 | [#2817](https://github.com/datastax/cassandra/pull/2817) | [E](group-E.md) | 3 | no | 0 | One test class and fixture notes |
| P41 | [#2877](https://github.com/datastax/cassandra/pull/2877) | [E](group-E.md) | 1 | yes | +11 / −11 | The limit of the deletion and expiration times every node creates in `UPGRADING`, a stock storage mode |
| P42 | [#2878](https://github.com/datastax/cassandra/pull/2878) | [E](group-E.md) | 3 | no | +2 / −2 | One refusal text of the read guard and its tests |
| P44a | not opened yet | [D](group-D.md) | 1 | minor | +1,032 / −900 | Moves always-on startup and configuration code; renames the filtered keyspace list (same set for the ring callers; `TableMetrics` follows the filtered one) |
| P44b | not opened yet | [D](group-D.md) | 1 | minor | +207 / −1,312 | Transaction log names DSE reads after a rollback, the startup refusal of every mode, the map of peer versions |
| P44c | not opened yet | [D](group-D.md) | 1 | minor | +164 / −681 | Which peers get the pre-4.0 handshake, the handshake timeout handler, the send path |

Merged on the feature branch since the last version of this guide: P09
([#2743](https://github.com/datastax/cassandra/pull/2743)) and P43
([#2883](https://github.com/datastax/cassandra/pull/2883)); [group E](group-E.md) keeps a short note on each.

The whole series, from the feature branch to P38 with P21 and P40, adds 15,655 production lines and removes 2,354; the
preview branch, that is the DSE 6 server patches alone, adds 6,614 and removes 2,287. The merged patches P02 to P05 and
P09 added 3,272.

## 5. Recommended review order

The review order front-loads the patches that can affect a cluster that never ran DSE, then the rest of Tier 1. The
merge order stays the order of the stack (section 3), so some patches will be reviewed before the ones below them are
merged; that is intended.

1. **Read first, as background (30 minutes):** the brief of P13 in [group G](group-G.md). It says what the
   mixed-cluster tests of the whole series really run, which every "Tests" note below depends on. Then
   [group D](group-D.md): P44a and P44b change the code the later patches build on.
2. **Tier 1 with a behaviour change in every mode, DSE 6 series:** P41 (deletion times in `UPGRADING`, no DSE code:
   read it first, it is short), P11 (wire), P12 (gossip), P19 (batchlog, Paxos), P06 (permissions, indexes), P15
   (guards).
3. **Tier 1, rest of the DSE 6 series:** P44a, P44b, P44c, P10, P08, P18, P14. Read P14 with P15: neither is complete
   without the other.
4. **Tier 1, DSE 5.1 series:** P30, P29, P34, P31 (each changes something without DSE), then P32 and P33 read with
   P31 at the state of P33, then P38.
5. **Tier 2:** P25 first (its `PaxosRollback` planning methods deserve Tier 1 depth), then P16, P17, P28, P22, P23,
   P35, P36, P37.
6. **Tier 3, time-boxed:** the rest of P13 (its brief was read in step 1), P21, P24, P27, P40, P42, P39.

## 6. What changes for a cluster that never ran DSE

These are the observable changes that apply outside the DSE compatibility modes (any `storage_compatibility_mode` but
`DSE_6_8`, `DSE_6_9` and `DSE_5_1`; `HCD_1` is the default), as established from the code of each patch. They are the
first thing to confirm or refute; the briefs give the methods.

* **P06.** Unknown permission names, unknown resource types and unparseable resource names in
  `system_auth.role_permissions` are skipped with a WARN (once each) instead of raising an exception, on the
  authorization path, in `LIST PERMISSIONS` (whose output loses those rows) and in the cache warm-up. `UPDATE` with
  `TRUNCATE` on a data resource is read as `MODIFY`, and either alone is dropped with a WARN. `REVOKE MODIFY` on a data
  resource also removes stored `UPDATE` and `TRUNCATE`, with a client warning when one was held alone. `GRANT` and
  `REVOKE` no longer fail on a row with no permission set (as the `CassandraAuthorizer` fix of section 8 does).
  `com.datastax.bdp.index.StorageAttachedIndex` resolves to SAI for a stored index, and `CREATE CUSTOM INDEX` naming
  it (ignoring case) is refused. `CassandraAuthorizer.setup` and every `revokeAllOn` look up in the schema whether
  `role_permissions` has DSE's `grantables` column (from P33 on, also whether a file exists in the metadata
  directory); on a cluster that never ran DSE neither is found, so no fill runs and the reverse index is read as before.
* **P11.** When the inbound handshake times out before a first message arrived, the socket is closed with one DEBUG
  line; before, the timeout raised a null pointer exception and left it open. The `InboundConnectionInitiator` fix of
  section 8 also closes the socket, but logs the ERROR `Timeout handshaking with <remote>`: the level is settled at
  rebase. `Initiate.equals` compares the requested version.
* **P12.** An echo request that fails or expires is removed from the in-flight set, so the next mark-alive sends a new
  one (the `Gossiper` fix of section 8, same lines). The pre-4.0 gossip state translation of HCD-241 in
  `EndpointStateSerializer` is removed: below 4.0 only the DSE 6 mode is met.
* **P15.** A node without the mode treats the upgrade as in progress while `DsePeers.knownDsePeers()` is not empty (a
  peer recorded below messaging version 12 or at 256 or more, or gossiping a `NET_VERSION` of 256 or more, other than
  nodes that left the ring). Meanwhile it refuses bootstrap and replace at startup, `nodetool join` without a completed
  bootstrap, bootstrap resume, decommission, removenode, move, rebuild, repair, refresh, import, an incoming bulk load,
  resetlocalschema and a change of `paxos_variant` to a v2 variant; `assassinate` and `removenode force` are allowed
  with a WARN. The join refusal of the shadow round runs in every mode. `nodetool compatstatus` lists DSE peers in
  every mode. Every DDL evaluates the freeze test, which refuses only in the DSE 6 mode. On a supported cluster that
  never ran DSE nothing is known (nodes of this software gossip 110, HCD 1.x nodes 100 to 102, handshakes record 12 to
  255); the exception is a node started with the deprecated `ds.current_messaging_version` at 10 or 11.
* **P19.** A `system.paxos` row with no ballot yields no key state instead of failing with a null pointer exception
  (the `PaxosRows` fix of section 8, same lines). Batch and Paxos rows stored at a version of 256 or more are decoded
  at DSE 6's layout, or fail with `Not a DSE 6 messaging version: <n>`; a cluster that never ran DSE stores 12 to 255,
  which decode as before.
* **P29.** A hints file without its statistics file is loaded with a WARN instead of an ERROR with a stack trace. The
  refusal of a start outside the DSE modes while the upgrade marker exists names "DSE upgrade marker" (it fires only on
  a node that ran a DSE mode).
* **P30.** `system.local` and `system.peers` record five DSE 5.1 columns as dropped columns in every mode: ten more rows
  in `system_schema.dropped_columns`, deleted and rewritten at every start, and one more line per column in
  `DESCRIBE … WITH INTERNALS` of both tables.
* **P31.** Batch and Paxos rows stored at messaging versions 10 and 11 are decoded at version 4.0 in every mode but the
  DSE 6 modes; before, they were decoded at their stored version. `nodetool compatstatus` lists a peer known at the
  pre-4.0 dialect.
* **P34.** The bloom filter of a legacy-format sstable, when rebuilt, is saved in the old layout its version reads: the
  assertion that forbade writing it is removed.
* **P41.** In `storage_compatibility_mode: UPGRADING` a node keeps the 2038 limit of the deletion and expiration times
  it creates (`CellData.getVersionedMaxDeletiontionTime`): a TTL that would expire after 2038-01-19, and every write to
  a table whose `default_time_to_live` is longer than about 11.1 years, is refused (`expiration_date_overflow_policy`
  `REJECT`, the default) or capped (`CAP`, `CAP_NOWARN`) until the node runs `NONE`. Before, `UPGRADING` lifted the
  limit once the cluster's minimum messaging version allowed it, which in this code base is always. Data already
  written past 2038 is read as before; offline tools and clients still run as `NONE`.

Changes that the briefs class as minor (same result, text only) are listed under "Without DSE" in each brief.

## 7. Observations across the series

**What the simplification removed, and where it went.** Every patch from P08 up with production code was rebuilt, except
P10 and P11, whose cuts are in P44c; each brief lists what its patch lost. Across the series the same moves recur:

* remedies and long explanations left the code: a refusal or a log line says what happened in one sentence, and the
  runbooks' appendix A (and, for the tool, the code table of `PREFLIGHT.md`) says what to do;
* a second layer that repeated a check the preflight or a startup check already makes is gone (the record of DSE
  peers, the second access-control pass after the join, the periodic status line, the live checks of the tool, the
  received-schema and JMX refusals of the DSE 5.1 compressors, the DSE 6 hints conversion);
* settings the tool printed (the DSE yaml to HCD yaml mapping, the upgrade steps of a node) are a table and steps of
  the runbook;
* the fixes of bugs of the base code are pull requests of their own against `main` (section 8);
* one mode API: `storage_compatibility_mode` alone turns a DSE mode on (P44a).

**What plays the DSE side in the tests.** No test in the series runs a DSE process. The evidence is of three kinds,
and each brief says which one a test uses:

* files written by real DSE nodes and committed as fixtures (sstables, commit log segments, hints, system tables): the
  strongest evidence, used by P27 and the patches that read those fixtures;
* bytes captured from real DSE nodes on the wire (P10, P11, the DSE 5.1 messaging patches);
* this software playing both sides: the in-JVM mixed cluster of P13 runs HCD 1.2 nodes at messaging version 11, with
  messages delivered in the JVM, so handshake, framing, connections and gossip are not exercised. In the DSE 6 mode a
  peer below 4.0 is a DSE peer, so those nodes are reached by the DSE paths: the harness keeps this software's gossip
  ordinals with them (`EndpointStateSerializer.dseOrdinals`), and P21's Paxos test turns off the startup ping. Round
  trips through the serializers under test are in this category too.

Where a behaviour of DSE itself matters (what DSE reads after a rollback, what a DSE coordinator accepts), the
repository cannot prove it. Those points are marked "not established" in the briefs and rest on upgrade runs against
real DSE clusters, which are outside this repository.

**The mixed-cluster tests are in no CI pipeline of this repository.** P13 takes every class declared `public class …
extends DseDialectTestBase` out of the regular in-JVM test split, by a source match in `.build/run-tests.sh`, and runs
them only under a new test type, `jvm-dtest-dse`. No Jenkinsfile, CircleCI configuration or workflow of the repository
calls that type, and nothing in the build files builds the HCD 1.2 jar the tests need
(`test/bin/build-hcd12-dtest-jar.sh` is run by hand); without the jar the `jvm-dtest-dse` target fails at once, and a
run of one class by hand (`test-jvm-dtest-some`, an IDE) skips it. That is 9 classes at P13, 13 on the preview branch
and 18 with P21. The DSE tests that need no HCD 1.2 node stay in the regular targets. Wiring them takes three steps,
modelled on the upgrade tests: build the jar in the `jvm-dtest-dse` case of `.build/run-tests.sh`, add the type to
`.jenkins/Jenkinsfile`, and add the stage to the external pipeline library (the jar needs a JDK 11 and access to the
`hcd-1.2.3` branch; the type supports no splits).

**Earlier decisions that the series reverses on purpose.** Each is stated by its patch; the reviewer should confirm
the reason still holds:

* P08 deletes replayed DSE commit log segments even when they hold mutations of unknown tables, against the
  keep-the-segment rule of CNDB-15916; DSE's hints files are delivered in place and never rewritten;
* P10 drops the reconciliation flag towards DSE replicas, giving up the protection of CASSANDRA-19018 for SAI reads
  above consistency level ONE during the upgrade;
* P12 replaces the pre-4.0 gossip translation of HCD-241 and stops sending all of the node's own states to DSE peers
  (CASSANDRA-19983);
* P18 and P11 bring back code removed by CASSANDRA-18314 (legacy port selection, legacy framing);
* P06 finds the roles of a dropped resource with a filtering scan of `role_permissions` until the node filled the
  reverse index (CASSANDRA-7653 added the index to avoid that scan);
* P15 replaces P06's `GRANT` special cases in the mode by the freeze of role and permission statements;
* P32 keeps the legacy gossip states in `DSE_5_1` (`Gossiper.hasMajorVersion3OrUnknownNodes` is true);
* P34 writes the old bloom filter layout (CASSANDRA-17056) and replaces the zero-delta LIVE deletion time of
  CNDB-17045 in `m*` sstables;
* P38 makes the messaging version of a version-1 hints file depend on the storage mode, where it depended only on the
  hints version since CASSANDRA-6230;
* P41 drops the rule that `UPGRADING` lifts the 2038 limit once the cluster's messaging version allows it;
* P44b refuses `dse_version` `6.8.0`, accepted before, and always names the transaction log type `compaction`; P44c
  drops the identification of DSE peers at the handshake and the refusal of a verb before it is queued (a request to a
  DSE peer that is down now times out).

**Existing tests changed on purpose.** The deliberate changes to check: P12 (`EndpointStateDeserializationEdgeCasesTest`
expectations reversed, the pre-4.0 cases of `EndpointStateIndexStatusTest` and `EndpointStateTest` moved into
`DSE_6_8`), P15 (`CassandraAuthorizerDse6Test` and `CassandraAuthorizerDseRowsTest` follow the freeze, `DseGossipTest`
and `CompatStatusTest` list DSE peers without the mode), P23 (the list of threads the tool may leave behind grows from 1
to 12), P28 (one startup-check test narrowed), P29 (`Dse6StartupChecksTest`: P28's marker test reversed), P31 and P33
(`Dse51StartupChecksTest` expectations of earlier patches reversed with the behaviour), P34
(`DseModeToUpgradingTestBase` makes its `system.local` data-file assertion optional), P41 (the TTL overflow tests of
`UPGRADING`), P42 (`Dse6StartupChecksTest` texts), P44a (`PendingRangeCalculatorServiceTest` back to its upstream form;
its case is in `DseLocalKeyspacesTest`), P44c (`DseHandshakeTest.partialThirdMessageAfterOurDowngradeIsAnError`
reversed, `Dse6RefusedVerbTest.refusedBeforeItIsQueued` deleted).

**Rollback.** Several patches state that returning a node to DSE after this code ran loses something or needs a manual
step: the hints of this software not yet delivered (DSE's own hints files are delivered in place and survive, P08),
replayed batches (P19), sstables and commit log segments DSE 5.1 cannot read (P29, P34). Moving forward, nothing is
left to do by hand for the reverse permissions index: each node fills it after its first start outside the mode, that
is after the switch to `UPGRADING` (P06); after an upgrade from DSE 5.1, each node that ran in the DSE 5.1 mode does,
from a file the mode leaves in the metadata directory (P33). The operator documents of P39 say the same.

**Patches to read together.** P14 with P15; P31, P32 and P33; P12 and P18 (siblings on P44c); P44c with P10 and P11,
whose code it cuts; P06 with P15, which removes P06's `GRANT` special cases.

**The end of the upgrade.** The upgrade from DSE ends with a rolling restart from the DSE mode to `UPGRADING`, then one
to `NONE`. A node's first start in `UPGRADING` writes commit log segments of version 110 before its other startup
checks run, so it can no longer start in the DSE mode: that start is the node's point of no return. P41 keeps the 2038
limit in `UPGRADING` until every node runs `NONE`.

**Group K, P39.** Documentation only, Tier 3: six operator documents and no code, test or build change. The check
that matters is not in the diff: every rollback consequence and every refusal text the briefs list should be found in
those documents.

## 8. The standalone fixes against `main`

Seven bugs of the base code came to light during this work. Each is a pull request of its own against `main`, with its
own test; none depends on the series, and the series does not depend on them, except where said.

| Fix | Relation to the series |
|---|---|
| `Gossiper`: send the echo request again after it fails or times out | P12 carries the same lines; they leave P12 when the fix is merged |
| `BatchlogManager`: keep a batch that cannot be decoded and replay the others | P19 no longer carries this behaviour; it keeps only the mapping of the version DSE stored |
| `InboundConnectionInitiator`: close the socket on handshake timeout before the first message | P11 rewrites the same timeout lambda: it closes the socket with a DEBUG line, the fix with an ERROR, in every mode; the two overlap at rebase |
| `CassandraAuthorizer`: `GRANT` and `REVOKE` on a `role_permissions` row without permissions | P06's rewrite of the permission read covers the same case; the two overlap at rebase |
| `PaxosRows`: no key state for a `system.paxos` row without any ballot | P19 carries the same lines; they leave P19 when the fix is merged |
| Partial zero-copy sstables: rebuild the bloom filter and compact from the slice | Not in the series. Until it is in, the preflight blocks such sstables (`SSTABLE_WITHOUT_TOC`) and the runbook rewrites them on DSE first |
| `ListPendingHints`: list hints for a host id that is not in the ring | Not in the series; the runbooks count hints in the hints directory |

The patches reach the fixes through `main` when the feature branch is synced with it; nothing is cherry-picked.

## 9. Rules found during review

When a reviewer finds a rule of the existing code that this guide did not apply, it is added here: the rule in up to
three lines, then a line `Found in <Pnn>. Re-checked: <patches, or "pending">.`. The patches not yet reviewed are
checked again against it. Format:

```
R<n>. <the rule, in up to three lines>
Found in <Pnn>. Re-checked: <patches, or "pending">.
```

Each rule below was drawn from a change requested in review. The simplification of the series applied them across the
stack (no record of DSE peers, no periodic status line, no second access-control pass, no live checks in the tool); a
candidate a brief still names is a question, not a finding. A re-check of every rebuilt patch against R1 to R9 is
pending.

R1. Keep no state and no reporting surface (a list, a file kept on disk, a JMX attribute, a `nodetool` line, a periodic
log) for something that no decision of the code or of the runbook reads: a WARN when the case is met is enough, and the
preflight tool inspects the data before the upgrade.
Found in P06, again in P08. Re-checked: pending.

R2. No runtime path for a case the preflight tool or a startup check already refuses: no no-op stand-in, no fallback
that lets it run. A second refusal of the same case is kept only for what the first one cannot see, says what that is,
and applies the same test.
Found in P06. Re-checked: pending.

R3. Write what DSE itself writes for the same statement or the same data: no other stored form in a table, a file or an
sstable that DSE nodes read during the upgrade or after a rollback.
Found in P06, twice. Re-checked: pending.

R4. What a node can do by itself during the upgrade or when it ends (fill a table, derive a setting it already checks)
is done by the node, not left as a manual step of the runbook.
Found in P06, again in P08 and P09. Re-checked: pending.

R5. Case-insensitive matching of names builds both sides with the same call (the same `toLowerCase` or `toUpperCase` on
the key and on the lookup, or `equalsIgnoreCase`); no literal lowered or upper-cased by hand on one side only.
Found in P06. Re-checked: pending.

R6. A guard does not key on a clock or a timestamp that the guarded operation, or a failed attempt of it, itself
refreshes: a refused or failed try must not postpone the next one.
Found in P15. Re-checked: pending.

R7. No new tunable threshold (a property, its default, a startup check of it) where the stock safety checks of the
operation and the operator's confirmation already apply, as they do for `removenode` in any cluster.
Found in P15. Re-checked: pending.

R8. A refusal applied to one entry point of an operation applies to every entry point with the same effect:
`nodetool import`, `nodetool refresh` and an incoming bulk load (`sstableloader`) all add sstables to a node.
Found in P15. Re-checked: pending.

R9. A guard that cannot observe the state it decides on refuses instead of guessing, and its text names where the
operation can run (a node without the mode cannot tell a DSE node that is down from one that is up).
Found in P15. Re-checked: pending.

## 10. Keeping the guide current

* A brief describes its patch at its current head. When a patch changes after review comments, its brief is refreshed
  in the same round; when a patch is merged, its row in section 4 is marked merged and its brief shrinks to a short
  note that stays until this directory is deleted.
* Statements marked "not established" are open questions, not findings. Answer them in the pull request of the patch
  and update the brief.
* Commit ids in the history notes are those of the product history (`main` and Apache Cassandra) and do not change.
  Patches of this series are cited by label, because their commits are rewritten at each rebase.
