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

# Overview: the in-place upgrade from DSE 5.1, 6.8 and 6.9 to HCD 2.0

This page explains the design in one read, for people who did not follow the project. There are two upgrade paths,
one per source release, each with its own procedure: from DSE 6.8 or 6.9, [RUNBOOK.md](RUNBOOK.md), with its
reference, the rationale, the edge cases and what was validated, in [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md); from
DSE 5.1.51, [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md) (section 5 below says what differs). The security rules of both are
[SECURITY.md](SECURITY.md), and the checks of the preflight tool [PREFLIGHT.md](PREFLIGHT.md).

## 1. What it is

A **single-hop, rolling, in-place upgrade** from DataStax Enterprise (DSE) 6.8 or 6.9, or from DSE 5.1.51, to HCD 2.0
(the `main` code line). Only DSE core, the Cassandra workload, is in scope. There is no intermediate version: no DSE 6,
no HCD 1.2 and nothing else based on Cassandra 4.x in the upgrade path. Sections 2 to 4 describe the upgrade from DSE
6.8 and 6.9; section 5 what differs for DSE 5.1.

One node at a time stops DSE and starts HCD 2.0 on the same data, commit log, hints and metadata directories. The other
nodes keep serving clients. For a while the cluster runs both products: this is the *mixed phase*. When every node runs
HCD 2.0, a rolling restart turns the compatibility mode off: the *switch to `UPGRADING`*. A few settings of the
mode stay after it, and are changed later, one rolling restart each (see "The phases" below).

## 2. Why it needs new code

DSE 6 talks to non-DSE nodes only in the old Cassandra 3.0 internode protocol (the "pre-4.0 dialect"). The HCD 2.0 code
line removed that dialect. So, out of the box, an HCD 2.0 node and a DSE node cannot talk, and a
rolling upgrade is impossible.

The documented way around it is two hops: DSE to HCD 1.2, then HCD 1.2 to HCD 2.0. That means two full rolling
upgrades. This project instead puts back, behind a configuration setting, what HCD 2.0 needs to live in a cluster
with DSE 6 nodes. The setting is transitional: it exists to be turned off after the upgrade.

## 3. How the compatibility mode works

Every upgraded node runs with one setting in `cassandra.yaml`, the value of the DSE release the cluster runs:

```yaml
storage_compatibility_mode: DSE_6_8   # DSE_6_9 for a cluster on DSE 6.9
```

`DSE_6_8` and `DSE_6_9` are values of the existing `storage_compatibility_mode`: they write the formats of `HCD_1`,
except the versions DSE reads (trie `bb`, the SAI version of the release), and they turn on the *DSE 6 mode*. Nothing
checks the value against the DSE release: the operator sets the one of the release, which the preflight tool prints,
before the node's first start, and keeps it while the node runs in the mode. A switch between `DSE_6_8` and `DSE_6_9`
is not a valid change, and nothing checks it either. A switch between `DSE_5_1` and a DSE 6 value is refused at
startup once the node has started in a mode: its upgrade marker names the DSE release of that mode (appendix A.1 of
the runbooks). Every other value (`HCD_1` by default) leaves the DSE 6 mode off. At the end of the upgrade the setting
goes to `UPGRADING`, then, with a later rolling restart, to `NONE`, the last two steps of its usual lifecycle. Offline
sstable tools follow the setting of their `cassandra.yaml`; a client that writes sstables and reads no `cassandra.yaml`
(`CQLSSTableWriter`) takes it from the system property `cassandra.client.storage_compatibility_mode`. `sstableloader`
streams existing files: during the upgrade an upgraded node refuses each of its stream sessions, and a DSE node may
accept it. The mode forces `uuid_sstable_identifiers_enabled` off, with a WARN (`storage_compatibility_mode DSE_6_8
forces uuid_sstable_identifiers_enabled off: DSE 6 only parses numeric sstable generations`): set it to `false` in
`cassandra.yaml` to avoid the warning. The SAI on-disk version is the one of the DSE release: `aa` for `DSE_6_8`, `ca`
for `DSE_6_9`; in these modes `-Dcassandra.sai.latest.version` has no effect, and a
`-Dcassandra.sai.version.selector.class` replaces the mode's choice, so it is not set during the upgrade. The mode does
four things.

**It speaks DSE's language.** An upgraded node knows a DSE peer by the release stored for it, by its handshake or by
the `NET_VERSION` it gossips. With DSE nodes it uses the pre-4.0 handshake and the Cassandra 3.0.14 dialect, messaging
version 11. With other HCD 2.0 nodes it uses the normal 4.0 handshake and framing. It never sends DSE a message type
that DSE does not know, and it translates gossip states into values DSE accepts. `nodetool compatstatus` lists the
DSE peers a node knows.

**It writes only what DSE can read.** This is what makes a rollback possible. While in the DSE 6 mode, an upgraded node:

- writes sstables in the `bti` format at version `bb`, DSE's own trie format;
- writes SAI index files at the version the DSE release writes, which the setting selects (`aa` for `DSE_6_8`, `ca`
  for `DSE_6_9`);
- runs Paxos v1 only (`paxos_variant: v1`), as DSE does.

In the other direction, HCD 2.0 reads what DSE left behind. At its first start it replays DSE's commit log and deletes
DSE's segments once what it replayed from them is flushed, and delivers DSE's hints files as they are, without
rewriting them: a file is deleted once delivered, and one that cannot be delivered stays in place for DSE.

**It freezes the cluster's shape.** Upgraded nodes refuse schema changes and role and permission statements (`GRANT`,
`REVOKE`, `CREATE`/`ALTER`/`DROP ROLE` or `USER`). They also refuse topology and on-disk changes, such as bootstrap,
replace, decommission, removenode, rebuild, repair, sstable import and bulk load, with one text:
`storage_compatibility_mode <mode> refuses <operation>: it is not available while the upgrade from DSE is in progress`.
A node that is gone for good is removed with `nodetool assassinate`, which streams nothing, and its ranges are repaired
after the upgrade (the runbook's section 6). The upgrade counts as in progress on a node in a DSE mode, and on any node
while a peer is known at a pre-4.0 messaging version (outside the DSE modes, only with a DSE 5.1 release in its gossip)
or gossips DSE's own `NET_VERSION`, unless it left the ring. DSE nodes cannot be changed, so they refuse none of these:
the operator must make sure nobody runs them through a DSE node. Upgraded nodes also refuse to start while some DSE
access controls they cannot enforce are in their own replica of `system_auth` or in the schema (`RESTRICT` and row-level
access control); the preflight tool, run on every node, covers the other replicas, and blocks on the controls a node
cannot see, or the node drops them, which removes access, never grants it ([SECURITY.md](SECURITY.md)). Upgraded nodes
also refuse to start while DSE features outside DSE core are in use on the node (its own workload, the keyspaces, search
indexes and `solr.data` directories of DSE's features, the materialized views); the workloads of the other nodes are
checked by the preflight tool only.

**It keeps the way back open, until the switch to `UPGRADING`.** Any upgraded node can go back to DSE on its own. The
rollback restores the node's system tables from a snapshot taken at its upgrade, and DSE's node metadata, if HCD 2.0
moved it, from a copy taken with the snapshot. Its data stays as HCD 2.0 left it, because DSE reads those sstables. The
node should be down for less than the other nodes' hint window (3 hours by default), or it misses writes until a repair.
DSE nodes may already have stopped storing hints for a node that ran HCD 2.0 for more than 3 hours. Rolling back the
last upgraded node returns the cluster to all DSE. The switch to `UPGRADING` is the point of no return: from the first
node restarted in `UPGRADING` on, no node goes back to DSE, and a node that started in `UPGRADING` refuses to start in
the DSE 6 mode again (it has written files DSE cannot read). A node refuses to start outside the mode while its upgrade
marker file is present; the switch to `UPGRADING` deletes it while the node is stopped, before its start in
`UPGRADING`.

The mixed cluster:

```mermaid
flowchart LR
    subgraph DSE["Nodes still on DSE 6.8/6.9"]
        D1["DSE node"]
        D2["DSE node"]
    end
    subgraph HCD["Upgraded nodes: HCD 2.0 in the DSE 6 mode"]
        H1["HCD 2.0 node"]
        H2["HCD 2.0 node"]
    end
    D1 <-->|"DSE's own protocol"| D2
    D1 <-->|"pre-4.0 dialect, messaging version 11"| H1
    D2 <-->|"pre-4.0 dialect, messaging version 11"| H2
    D1 <--> H2
    D2 <--> H1
    H1 <-->|"4.0 handshake and framing"| H2
    H2 -.->|"rollback: back to DSE on the same data"| DSE
    HCD ==>|"switch to UPGRADING, once no DSE node is left: point of no return"| N["Every node on HCD 2.0 in UPGRADING"]
    N ==>|"later: switch to NONE"| N2["Every node on HCD 2.0 in NONE"]
```

Every DSE node talks to every upgraded node in the pre-4.0 dialect.

## 4. The phases

```mermaid
flowchart LR
    P1["1. Prepare the cluster on DSE"] --> P2["2. Preflight on every DSE node"]
    P2 --> P3["3. Upgrade one node at a time"]
    P3 --> P4["4. Switch to UPGRADING, then a full repair; later, NONE"]
    P3 -.->|"rollback of a node"| P3
```

1. **Prepare the cluster, on DSE** ([RUNBOOK.md section 1](RUNBOOK.md#s1)). Bring every node to the latest DSE 6.8 or
   6.9 patch release. Remove what HCD 2.0 does not support: DSE features outside DSE core, the materialized views (their
   base tables keep their data), and the access controls listed in [SECURITY.md](SECURITY.md). Configure every client
   driver to use native protocol version 4, which both products accept. Turn off the NodeSync flag of every replicated
   table (the NodeSync service itself goes off after the preflight). Note the DSE release, 6.8 or 6.9: it gives the
   value of `storage_compatibility_mode` (`DSE_6_8` or `DSE_6_9`). Give `system_auth` replicas in every data center,
   enough for `LOCAL_QUORUM`, at which HCD 2.0 reads roles and permissions by default (the preflight blocks where a data
   center has none, or fewer nodes than its `LOCAL_QUORUM` needs; single-node and small development clusters can be
   upgraded as they are). With several data centers put the replicated system keyspaces in every data center. Then
   restart every DSE node once, so the
   changes take effect; with internode TLS on DSE 6.9, turn on DSE's legacy TLS port in that restart (required: the
   preflight blocks without it).
2. **Run the preflight tool on every DSE node** ([section 1, item 0](RUNBOOK.md#s1-item0)). Fix every blocking finding
   and run it again, until every node and the whole cluster report `READY`. Then run a full repair.
3. **Upgrade the nodes one at a time** ([section 3](RUNBOOK.md#s3)). With several data centers, finish one data center
   before the next, with its seeds last. For each node: checks before the node ([section 3a](RUNBOOK.md#s3a)), then the
   node itself ([section 3b](RUNBOOK.md#s3b)): take the clients off, snapshot and copy DSE's node metadata aside, drain,
   stop DSE, start HCD 2.0, check it and pass a gate before the next node. After a failure between the drain and HCD
   2.0's start, DSE is started again (section 3b). If anything else goes wrong, stop and report; a node can be rolled
   back ([section 4](RUNBOOK.md#s4)).
4. **Switch to `UPGRADING`** ([section 5](RUNBOOK.md#s5)). Once every node runs HCD 2.0, no DSE hints file is left on
   any node, and the checks pass, restart each node with `storage_compatibility_mode: UPGRADING`. The mode is read only
   when a node starts, so this is a rolling restart: it cannot be changed on a running node, and the files of the
   upgrade that keep a node from starting outside the mode are deleted while the node is stopped. From its first start
   in `UPGRADING` a node writes the formats of HCD 2.0 (commit log version 110, trie `cc`) and adds the system tables
   DSE lacks; it cannot go back. Then run a full repair. Each node with `CassandraAuthorizer` fills the reverse index of
   the permissions by itself at its first start in `UPGRADING`; no `DROP` runs before every node has done so and the
   repair has run. With authorization off (`AllowAllAuthorizer`) nothing reads the index: a `DROP` is allowed once every
   node runs `UPGRADING`, revokes nothing, and the fill waits for the restart that turns authorization on, from which
   the same rule applies. HCD 2.0 has no NodeSync, so schedule regular repairs from then on. Later, one more rolling
   restart sets `NONE`. Until every node runs `NONE`, no TTL may expire after 2038: such a write is refused (or capped,
   by configuration), and no data with such times is bulk-loaded. Two settings of the mode stay after the switch,
   `paxos_variant: v1` and `uuid_sstable_identifiers_enabled: false`, each changed later with its own rolling restart,
   outside this procedure. Remove any `-Dcassandra.trie_index_format_version` line left from an earlier procedure
   ([section 5](RUNBOOK.md#s5)): outside the mode it would apply again.

## 5. The upgrade from DSE 5.1

The same design, for DSE 5.1.51 (the Cassandra 3.11 based release), with its own procedure,
[RUNBOOK-DSE51.md](RUNBOOK-DSE51.md). What differs:

- **Its own setting.** Every upgraded node runs with `storage_compatibility_mode: DSE_5_1`, which alone turns on the
  *DSE 5.1 mode*. DSE 5.1.51 is the only DSE 5.1 release:
  the preflight blocks on any other, and a cluster never holds DSE 5.1 and DSE 6 nodes at once.
- **Its language.** With DSE 5.1 nodes an upgraded node speaks the pre-4.0 dialect at messaging version 11, as with
  DSE 6, with DSE 5.1's own gossip states; it gossips the DSE version 5.1.51, the release the other nodes run.
- **What it writes for DSE 5.1.** Big sstables of version `me` (the newest DSE 5.1 reads, with numeric generations),
  hints files of version 1, and the transaction logs and sstable statistics DSE 5.1 reads; Paxos v1 only. So the cluster
  starts with every sstable at `me` (`nodetool upgradesstables` on DSE 5.1 first), and a node runs `nodetool
  upgradesstables` in the mode before its rollback, which rewrites at `me` the newer big sstables a node may hold. The
  cells whose expiration time an earlier release overflowed (a TTL set past 2038) are rewritten on DSE 5.1 before the
  upgrade (`nodetool scrub --reinsert-overflowed-ttl`). A hint those files cannot hold (a time after 2038, or one larger
  than the hints buffer) is not stored, with a WARN, and its table is repaired after the switch to `UPGRADING`; a write
  at `ANY` whose hint is refused times out. No SAI: DSE 5.1 has none, so no SAI index is created before the switch to
  `UPGRADING`.
- **What it reads of DSE 5.1.** DSE 5.1's sstables, `system.local` and `system.peers` (DSE 5.1 has no node metadata
  files), commit log and hints files, at the first start.
- **More to remove first, on DSE 5.1.** Beyond what section 4 lists in its step 1: row-level access control on tables (a
  view is dropped like every view; never `UNRESTRICT ROWS` on it), SASI indexes, `COMPACT STORAGE`,
  `DateTieredCompactionStrategy`, compressors other than LZ4, Snappy and Deflate, columns of a type the mode does not
  write for DSE 5.1 (a custom type), Thrift (`start_rpc`, on as installed), and a second native port. Repairs are full
  repairs only until the `me` sstables are rewritten after the switch to `UPGRADING` (no incremental repair). Nodes are
  added or replaced only once a node of the upgrade has logged the fill of the reverse index of the permissions, at its
  first start in `UPGRADING`; with authorization off (`AllowAllAuthorizer`), once every node runs `UPGRADING`, and,
  from the restart that turns authorization on, once a node of the upgrade has logged the fill
  ([SECURITY.md](SECURITY.md) section 5).
- **The way back.** Any upgraded node goes back to DSE 5.1, a single-node cluster included, keeping its data. Before it,
  the preflight tool checks the node's files (`dsepreflight --rollback-check`) beside its open Paxos rounds and the
  commits its restore drops. The hints an upgraded node holds for other upgraded nodes are delivered before it goes back
  where their targets are up: DSE 5.1 sends hints only to a node with its own schema version, so those it keeps wait for
  their target's rollback or this node's next upgrade. The switch to `UPGRADING` sets `storage_compatibility_mode:
  UPGRADING` in one restart and is the point of no return; from then on the nodes write big `oa` (`nodetool
  upgradesstables` rewrites the `me` ones, for incremental repair). `NONE` follows later, as from DSE 6.
- **Validation.** The procedure was run end to end three times, each time on a test cluster of three DSE 5.1.51 nodes in
  one data center: the upgrade, the checks of the mixed phase, the rollback of one node to DSE 5.1, the full upgrade,
  the end of the mode and the repairs, with the data unchanged and no failed or wrong read or write, other than requests
  to a coordinator while it restarted. It was run once with `internode_encryption: all`, not with several data centers,
  with internode TLS `dc` or `rack`, or with compression between the two products, or with a rollback while other nodes
  ran HCD 2.0; its data set was small. The fill of the permissions index by the nodes and the refusal of a
  materialized view rest on unit and in-JVM tests only. It also rests on files and bytes captured on real DSE 5.1.51
  nodes, which the tests read, a trial on DSE 5.1.51 of the repair of the row a failed `UNRESTRICT ROWS` on a view
  leaves, and the tests of HCD 2.0 in the mode (section 7). Those runs used earlier builds of this work; the texts and
  behaviour this version changed rest on unit and in-JVM tests only.

## 6. Limits

The full list is [section 0 of RUNBOOK.md](RUNBOOK.md#s0); for DSE 5.1, [section 0 of
RUNBOOK-DSE51.md](RUNBOOK-DSE51.md#s0), with the differences of section 5 above.

- **Not for production.** The runbook is for review by the team of the upgrade owner, the person who decides
  for the upgrade.
- **DSE core only.** DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication are not supported.
- **Materialized views are dropped** on DSE before the upgrade; the base tables keep their data. The preflight tool
  blocks on them.
- **The latest DSE 6.8 or 6.9 patch release, or DSE 5.1.51, only.** Other releases must first be upgraded with DSE's
  own procedure.
- **No schema, role, grant or topology change** from the preflight to the switch to `UPGRADING`, and no repair except
  the full repair right before the first node. A grant changed after the preflight is not seen by the startup check of
  the upgraded nodes, which reads only their own replica.
- **A deadline.** The whole mixed phase, the switch to `UPGRADING` and its repair must finish within the smallest
  `gc_grace_seconds` of the tables that take deletes, counted from the start of the full repair before the first
  node.
- **Serial reads under contention.** A `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded node can fail with
  a `WriteTimeout` (write type `CAS`) where DSE answers a `ReadTimeout`. Applications that handle one must handle the
  other the same way.
- **No performance claim.** This work does not measure or claim performance parity between HCD 2.0 and DSE 6.8, 6.9 or
  5.1: throughput and latency may differ, in either direction, with the workload. Benchmark the workload on HCD 2.0,
  with the settings that stay after the switch to `UPGRADING` (phase 4), before the upgrade, and size the cluster from
  that.
- **The value of the mode is the operator's.** Nothing checks `DSE_6_8` or `DSE_6_9` against the DSE release of the
  cluster. `DSE_6_9` on a DSE 6.8 cluster writes SAI index files of a version DSE 6.8 is not known to read (not run): a
  node rolled back to DSE 6.8 is expected to rebuild those indexes at its start (SAI queries on that node are incomplete
  until it finishes). Between DSE 5.1 and DSE 6 the release is checked: once a node has started in a DSE mode, its
  upgrade marker names the release, and a start in the mode of the other release is refused.
- **DSE 5.1: one data center validated, without internode TLS and with `internode_encryption: all`**, and no SAI
  during its mixed phase (section 5).

## 7. Status

- **Runbook version 2.10**, **not for production**: [RUNBOOK.md](RUNBOOK.md), the short operator runbook, and
  [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md), its reference with the same section numbers: the full procedure, the
  rationale, the edge cases and what was validated.
- **Validated on DSE 6.9.26**: one data center of three nodes, and two data centers of three nodes each, with internode
  TLS off and with `internode_encryption` set to `dc`, `rack` and `all`. The full rolling upgrade, rollbacks and the end
  of the mode all ran. Also, with `system_auth` at DSE's default of one replica, a single node upgraded as it is, the
  end of the mode included, and a data center of three nodes upgraded node by node.
- **Validated on DSE 6.8.65**, in one data center: without internode TLS the full rolling upgrade, the end of the mode
  and rollbacks; with `internode_encryption: all`, the mixed phase with one node upgraded; on a smaller test cluster,
  the order of the restart and of the rewrite with `system_info_encryption` (as on DSE 6.9.26). In two data centers,
  development runs only.
- **The builds of those runs** were earlier builds of this work: they turned the mode on with a second setting beside
  `storage_compatibility_mode`, and ended the mode with another value; what they observed stands. The mode set by
  `storage_compatibility_mode` alone (`DSE_6_8` or `DSE_6_9`), the SAI version it selects, the end of the upgrade as
  this version makes it, `UPGRADING` then `NONE`, and the texts and behaviour this version changed (among them the
  delivery of DSE's hints files in place, the single startup check of the access controls, the removal of a lost node
  with `nodetool assassinate`) rest on unit and in-JVM tests only.
- **Not validated:** several data centers on DSE 6.8; some rollback cases with internode TLS; the fill of the
  permissions index by the nodes at the switch to `UPGRADING` and the refusal at startup of a materialized view (unit
  and in-JVM tests only). The runbook's header lists every item, under ["Not validated"](RUNBOOK.md#not-validated).
- **DSE 5.1.51**: [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md), version 1.7, **not for production**. **Validated** three times
  on one data center of three DSE 5.1.51 nodes, on a small data set, twice without internode TLS and once with
  `internode_encryption: all` (every internode connection encrypted at every phase): the full rolling upgrade, the
  checks of the mixed phase, the rollback of one node and the end of the mode all ran, with the data unchanged and no
  failed or wrong read or write, other than requests to a coordinator while it restarted. It also rests on the files and
  bytes DSE 5.1.51 writes, captured on real DSE 5.1.51 nodes and read by the tests of HCD 2.0 (sstables, system tables,
  schema and grants, commit log, hints, transaction logs, batches, Paxos rows, gossip and handshake bytes, DSE's
  configuration); a trial on a three-node DSE 5.1.51 cluster of the repair of the leftover row of a failed
  `UNRESTRICT ROWS` on a view; and the unit and in-JVM tests of HCD 2.0 in the DSE 5.1 mode and of the preflight tool's
  DSE 5.1 checks (those runs used earlier builds of this work; the mode set by `storage_compatibility_mode: DSE_5_1`
  alone, the end of the upgrade with `UPGRADING` then `NONE`, and the texts and behaviour this version changed rest on
  unit and in-JVM tests only). Not validated: several data centers, internode TLS `dc` and `rack`, client TLS and
  compression between the products, some rollback cases, and performance; the fill of the permissions index by the
  nodes and the refusal of a materialized view (unit and in-JVM tests only); the runbook's header lists every item,
  under ["Not validated"](RUNBOOK-DSE51.md#not-validated).
- **The build.** The runbooks require the HCD 2.0 release that contains the whole DSE compatibility work, its DSE 5.1
  part and its sync with the `main` code line included. The validated results above were taken with development builds
  of this work; no validation run has used that release yet.

## 8. Tools

- **`dsepreflight`** runs on a DSE node from the unpacked HCD 2.0 tarball, with JDK 17. It reads the node's files and
  never changes them. It reports `READY` (exit 0) or blocking findings (exit 1), each a code and one line, whose remedy
  [PREFLIGHT.md](PREFLIGHT.md) gives; exit 2 means it could not inspect the node. The live state of the cluster
  (`nodetool status`, `describecluster` and the like) is checked by the operator, as the runbook says. `dsepreflight
  --aggregate` checks the reports of every node together. `dsepreflight --paxos-rollback` lists the open Paxos rounds of
  a node being rolled back and the commits its restore drops. On a DSE 5.1.51 node it takes a DSE 5.1 inspection of its
  own, and `dsepreflight --rollback-check` checks the files of a node going back to DSE 5.1.
  [PREFLIGHT.md](PREFLIGHT.md) describes every check it makes, and what it leaves to the operator.
- **`nodetool compatstatus`** runs against an HCD 2.0 node. It prints the storage compatibility mode, the DSE peers
  the node knows (in every mode) and the requests refused during the upgrade, by what was refused.

## 9. Code areas

The code of this work, by area. Java classes are named by their path under `src/java/org/apache/cassandra/`, for
example `net/Message`; other files by their path from the top of the repository. The "shared path" entries are where a
reviewer should look hardest.

| Area | What it does | Main code | Risk outside the modes |
|---|---|---|---|
| Test fixtures | Files from real DSE 6.8.65, 6.9.26 and 5.1.51 nodes (sstables, schema, node files, commit log, hints, Paxos and gossip state, handshake bytes), the DSE configuration of the test clusters, and their loader. | `test/data/dse-compat/`, `test/unit/…/dsecompat/DseFixtures` | None: test files only. |
| The modes and their configuration | The `storage_compatibility_mode` values `DSE_6_8`, `DSE_6_9` and `DSE_5_1`, the checks of the configuration they need, the SAI on-disk version they select, the system properties of the modes, the shared DSE constants, and the counters of refused requests. | `utils/StorageCompatibilityMode`, `config/DseCompatibilityConfig`, `config/DatabaseDescriptor`, `config/CassandraRelevantProperties`, `index/sai/disk/format/Version`, `net/DseCompat`, `net/DseCompatRefusals`, `conf/cassandra.yaml`, `conf/cassandra_latest.yaml` | The checks act only in the DSE modes; the SAI version selector returns the stock version outside them. |
| Handshake and legacy framing | The pre-4.0 three-message handshake, the unframed and LZ4 frame codecs, the choice of dialect for each peer, the message types DSE knows, the TLS ports DSE uses and the refusal of a plain-text retry towards DSE peers, and the DSE peers a node knows. | `net/HandshakeProtocol`, `net/InboundConnectionInitiator`, `net/OutboundConnectionInitiator`, `net/FrameDecoderLegacy*`, `net/FrameEncoderLegacy*`, `net/MessagingService`, `net/Verb`, `net/DsePeers`, `net/DseDialectVersions`, `net/DseTlsPorts` | Shared path: connection setup, for messages and streams. The pre-4.0 branches and the refusal of the plain-text retry run only in the DSE modes. |
| Message codec and serializers | The pre-4.0 message header and parameters, and the version 11 branches of the serializers. | `net/Message`, `net/ParamType`, `db/ReadResponse`, `db/filter/ColumnFilter`, `db/filter/DataLimits`, `db/filter/RowFilter`, `db/SerializationHeader` | Shared path: the serializers. The version 11 branches run only for DSE peers. |
| DSE node files and features outside DSE core | The import of DSE's node metadata, and the refusal to start on this node's DSE workloads and on DSE's features outside DSE core and materialized views. | `nodes/CC4NodesFileReader`, `nodes/Nodes`, `nodes/Dse6UpgradeNodesPersistence`, `nodes/DseNodeWorkloads`, `service/DseNonCoreTraces` | Shared path: the reader of node files and the choice of their import, also used by upgrades from HCD 1.x, whose import is unchanged. In every mode, `CREATE INDEX` refuses DSE 6.8's SAI class name (it failed before as an unknown class), and a schema that holds it loads it as SAI (`cql3/statements/schema/CreateIndexStatement`, `schema/IndexMetadata`). |
| Data written by DSE, and logs and statistics DSE reads | Replays DSE's commit log, delivers DSE's hints files in place, replays DSE's batchlog and reads DSE's Paxos state; names and writes the sstable transaction logs as DSE reads them, so that a node rolled back to DSE completes them; writes the cell count histogram of new sstables with DSE 6's bucket count. | `hints/HintsDispatcher`, `hints/HintsDescriptor`, `hints/HintsService`, `db/commitlog/CommitLog`, `batchlog/BatchlogManager`, `service/paxos/uncommitted/PaxosRows`, `db/lifecycle/DseTransactionLogs`, `db/lifecycle/LogFile`, `db/lifecycle/LogRecord`, `io/sstable/metadata/MetadataCollector` | Shared paths: commit log replay, hints, batchlog, the sstable transaction logs and the sstable statistics. The DSE branches run only on DSE's files and records; the transaction logs get DSE's file names, and their remove records the stats file's time, and new sstables DSE 6's histogram size, only in the DSE modes (for the node and for the offline tools). In every mode, a transaction log record that names its sstable by a path, as DSE 5.1 writes it, is looked up by that path. |
| Streams received in a DSE mode | A partial stream is written at the format the mode writes (trie `bb` in the DSE 6 modes, big `me` in `DSE_5_1`), whatever the sender's; a whole sstable the DSE release of the mode does not read is refused before anything is written; a node in `DSE_5_1` sends no whole sstable. | `db/streaming/CassandraStreamReader`, `db/streaming/CassandraEntireSSTableStreamReader`, `db/streaming/CassandraOutgoingFile` | Shared path: the receive path of every stream. The format and the refusal act only in the DSE modes (`DseCompat.writesForDse()` and the mode); outside them a stream is written as before. |
| DSE keyspaces in the schema | Loads DSE's own keyspaces, those with `LocalStrategy` included, and defers the system-table additions DSE lacks. | `schema/DseSystemKeyspaces`, `schema/Schema`, `schema/SchemaConstants`, `schema/SchemaKeyspace`, `db/Keyspace`, `tracing/TraceKeyspace` | Shared path: a new list of the keyspaces that own token ranges, used by bootstrap, pending ranges, repair, size estimates and many `StorageService` operations, among them the effective ownership that `nodetool status`, `ring` and `describecluster` show without a keyspace. It is the same list as before when no keyspace uses `LocalStrategy`, and DSE's two such keyspaces are accepted in every mode. |
| Auth and DSE access controls | Reads DSE's permission names and resources, drops DSE-only grants, and refuses to start on `RESTRICT` and row-level access control in this node's replica and schema. | `auth/CassandraAuthorizer`, `auth/AuthConfig`, `auth/Resources`, `service/DseAccessControlCheck` | Shared path: `CassandraAuthorizer`. In every mode it skips, with a WARN, the permission names and resource types it does not know, where it raised an exception; reads `UPDATE` with `TRUNCATE` on a data resource as `MODIFY` and drops either one alone with a WARN; and its `REVOKE MODIFY` also removes a stored `UPDATE` and `TRUNCATE`. Only DSE writes those names. Outside the modes, on a `system_auth` that came from DSE, each node fills the reverse index of the permissions once (after DSE 5.1, each node that ran in the mode); a cluster that never ran DSE pays a metadata lookup and a file check at setup and at each drop of a resource. |
| Gossip | DSE's gossip states and their numbering, and the gossip exchange with DSE peers. | `gms/DseGossipStates`, `gms/EndpointState`, `gms/Gossiper`, `gms/GossipDigestSynVerbHandler`, `gms/GossipDigestAckVerbHandler` | Shared path: the gossip state serializer and the digest handlers. Outside the DSE 6 mode, a peer that gossips `NET_VERSION` 12 with DSE's gossip state (a node still in the mode, while the nodes leave it) keeps the higher messaging version negotiated with it; no node of a cluster that never ran DSE gossips that state. |
| Operational guards and the freeze | Refuses schema changes, role and permission statements, topology changes, repair, import, bulk loads and similar operations during the upgrade, and the reads DSE cannot serve. | `service/DseUpgradeGuards`, `service/DseReadGuard`, `service/StorageService`, `service/StorageProxy`, `cql3/statements/schema/AlterSchemaStatement`, `cql3/statements/schema/CreateViewStatement`, `cql3/statements/PermissionsManagementStatement`, `cql3/statements/AuthenticationStatement`, `streaming/StreamDeserializingTask` | Calls on shared entry points, among them the first message of every incoming stream session (`StreamDeserializingTask`), checked for a bulk load only. The guards also act outside the modes while a DSE peer is known; they are inert in a cluster that never ran DSE. Every DDL, role and permission statement evaluates the freeze test, in every mode. |
| Startup checks | Refuses a DSE mode on a node that already ran without it, or with a DSE version to gossip that it may not use; refuses a start outside the modes while the upgrade marker remains. | `service/DseStartupChecks`, `service/StartupChecks`, `service/DseUpgradeMarker`, `service/CassandraDaemon` | Runs outside the modes too. Inert on a node that never saw DSE; a marker that cannot be looked up gets a WARN, not a refusal. |
| The preflight tool | `dsepreflight`: the offline check of a DSE node, the cluster aggregate, the Paxos rollback listing and the rollback check of a node going back to DSE 5.1. | the `tools/dsepreflight/*` classes, the `tools/bin/dsepreflight` script | None: a new offline tool. |
| `nodetool compatstatus` | The operator's view of the mode, the DSE peers and the refusals, and the JMX attributes behind it. | `tools/nodetool/CompatStatus`, `tools/NodeProbe`, `net/MessagingServiceMBeanImpl` | None: a new command and new read-only attributes. |
| The DSE 5.1 mode | `storage_compatibility_mode: DSE_5_1`: the DSE 5.1 peers, their gossip and the TLS ports they use, `system.local` and `system.peers` as DSE 5.1 writes them, the writers of big `me` sstables and of hints version 1, the compressors and column types DSE 5.1 reads. The DSE 6 areas above gain their DSE 5.1 cases in the same classes. | `utils/StorageCompatibilityMode`, `gms/DseGossipStates`, `db/Dse51SystemTables`, `schema/Dse51Compressors`, `schema/Dse51ColumnTypes`, `hints/Dse51Hints`, `hints/Dse51HintsCompression`, `io/sstable/format/big/BigFormat`, `tools/dsepreflight/Dse51RollbackInspection`, `tools/dsepreflight/Dse51HintsFileCheck` | Shared paths: the big sstable writer and reader, hints, the system tables. Outside the DSE 5.1 mode, by design: DSE 5.1's five columns of `system.local` and `system.peers` are read as dropped columns, with their DSE 5.1 types, where an sstable or a commit log segment names them (the table definitions are unchanged), the rebuilt bloom filter of a legacy big or trie sstable is saved in the layout its version reads, and a hints file without its statistics companion logs a WARN. |
| In-JVM tests and build | Mixed-cluster tests with HCD 1.2 nodes standing in for DSE, their harness, and the build and CI targets that run them. | `test/distributed/…/dsecompat/`, `build.xml`, `.build/run-tests.sh`, `.build/build-rat.xml`, `test/bin/build-hcd12-dtest-jar.sh`, `.gitignore` (`build-hcd12/`) | Every in-JVM test node runs the DSE startup checks and waits for its queued sstable deletions at stop (`Instance`), and the existing `jvm-dtest` split leaves out the new tests that start HCD 1.2 nodes, which get their own target. |

**What runs outside the modes on a cluster that never ran DSE.** Outside the modes is the default (every value of
`storage_compatibility_mode` other than `DSE_6_8`, `DSE_6_9` and `DSE_5_1`), and every HCD 2.0 cluster that never ran
DSE runs there. The rule is that every guarded entry point of the node calls `DseCompat.enabled()` (the node's
`storage_compatibility_mode`), or `DseCompat.isDse6()` / `isDse51()` for what one release needs, and the on-disk
output of the node and the tools `DseCompat.writesForDse()` and its siblings; the guards also read the DSE peers the
node knows. These changes apply outside the modes, by area of the table above; the paths that stay inert on such a
cluster (gossip with DSE's states, the startup checks of the upgrade marker, the in-JVM test nodes) are in the table
only:

- Auth: unknown permission names and resource types in `system_auth.role_permissions` are skipped with a WARN instead
  of failing; `UPDATE` with `TRUNCATE` is read as `MODIFY`, either alone dropped with a WARN; `REVOKE MODIFY` also
  removes a stored `UPDATE` and `TRUNCATE`; on a `system_auth` that came from DSE, each node fills the reverse index of
  the permissions once.
- Index classes: `CREATE INDEX` refuses DSE 6.8's SAI class name with its own text.
- Batchlog and Paxos: rows stored with DSE 6's messaging versions are decoded at the layout DSE wrote.
- Schema and system tables: every DDL, role and permission statement evaluates the freeze test; the guards act while a
  DSE peer is known (outside the DSE modes, a peer at messaging version 10 or 11 counts as one only when its gossip
  shows a DSE 5.1 release, so a node of this software run at 10 or 11 does not); the new keyspace list; DSE 5.1's five
  columns of `system.local` and `system.peers` are read as dropped where an sstable or a commit log segment names them.
- Sstables and hints: the rebuilt bloom filter of a legacy-format sstable is saved in the layout its version reads; a
  hints file without its statistics companion logs a WARN; a transaction log record that names its sstable by a path,
  as DSE 5.1 writes it, is looked up by that path.
- `nodetool compatstatus` and its MBean attributes are new; it lists the DSE peers in every mode.

The unit tests of the packages each change touches run with the default configuration.
Changes to `net/` also run the existing in-JVM tests of message forwarding, gossip and mixed native protocol versions.

## 10. Where to read next

| You are | Read |
|---|---|
| A manager | This page, then [section 0 of RUNBOOK.md](RUNBOOK.md#s0) (the limits). |
| An operator upgrading from DSE 5.1 | [SECURITY.md](SECURITY.md) (section 5 for DSE 5.1), then [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md) from the top; [PREFLIGHT.md](PREFLIGHT.md) section 7 for the checks of the preflight tool. |
| An operator upgrading from DSE 6.8 or 6.9 | [SECURITY.md](SECURITY.md), then [RUNBOOK.md](RUNBOOK.md) from the top, with the "Details" links of each section to [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md); [PREFLIGHT.md](PREFLIGHT.md) for the checks of the preflight tool. |
| An engineer | Section 9 above for the code areas; [PREFLIGHT.md](PREFLIGHT.md) for what the preflight tool checks. |

## 11. Glossary

| Term | Meaning |
|---|---|
| DSE core | DSE's Cassandra workload, without Search, Graph, Analytics, DSEFS/CFS or Advanced Replication. |
| HCD 2.0 | The product built from the `main` code line (Cassandra 5.0 based). |
| Compatibility mode | The DSE 6 mode, `storage_compatibility_mode: DSE_6_8` or `DSE_6_9` (the value of the cluster's DSE release), or the DSE 5.1 mode, `storage_compatibility_mode: DSE_5_1`: what lets HCD 2.0 live with DSE nodes. |
| `me` | The newest version of the big sstable format DSE 5.1 reads and writes; HCD 2.0 writes it in the DSE 5.1 mode. |
| Mixed phase | The time when the cluster runs both DSE and HCD 2.0 nodes. |
| Pre-4.0 dialect | The Cassandra 3.0 internode protocol, messaging version 11, that DSE 6 uses with non-DSE nodes, and DSE 5.1 with every node. |
| Switch to `UPGRADING` | The rolling restart with `storage_compatibility_mode: UPGRADING`: the end of the mode. The point of no return. A later rolling restart sets `NONE`. |
| Rollback | Taking one upgraded node back to DSE, on the same data. |
| Upgrade marker | The file `dse-upgrade-in-progress` (from DSE 6 and from DSE 5.1) in an upgraded node's metadata directory; deleted at the switch to `UPGRADING`, while the node is stopped and before its start in `UPGRADING`. |
| Preflight | The `dsepreflight` check of a DSE node before the upgrade. |
| `bti` / `bb` | The trie-based sstable format, and the version of it that DSE reads and writes. |
| SAI | Storage-attached indexing, the secondary indexes stored next to each sstable; in the DSE 6 mode HCD 2.0 writes them in the version of the DSE release (`aa` for `DSE_6_8`, `ca` for `DSE_6_9`). |
| Paxos v1 | The lightweight-transaction protocol DSE uses; HCD 2.0 must use it in the mode. |
| Hint window | How long a node stores writes for a peer that is down (3 hours by default). |
| `gc_grace_seconds` | How long deletion markers are kept; repairs must run within it. |
