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
line removed that dialect (CASSANDRA-18314). So, out of the box, an HCD 2.0 node and a DSE node cannot talk, and a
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
checks the value against the DSE release: the operator sets the one of the release, which the preflight tool prints.
Every other value (`HCD_1` by default) leaves the DSE 6 mode off. At the end of the upgrade the setting goes to
`UPGRADING`, then, with a later rolling restart, to `NONE`, the last two steps of its usual lifecycle. Offline sstable
tools follow the setting of their `cassandra.yaml`; clients that read no `cassandra.yaml` (`CQLSSTableWriter`,
`sstableloader`) take it from the system property `cassandra.client.storage_compatibility_mode`. The mode does four
things.

**It speaks DSE's language.** An upgraded node recognises a DSE peer by its handshake or by gossip. With DSE nodes
it uses the pre-4.0 handshake and the Cassandra 3.0.14 dialect, messaging version 11. With other HCD 2.0 nodes it
uses the normal 4.0 handshake and framing. It never sends DSE a message type that DSE does not know, and it
translates gossip states into values DSE accepts.

**It writes only what DSE can read.** This is what makes a rollback possible. While in the DSE 6 mode, an upgraded node:

- writes sstables in the `bti` format at version `bb`, DSE's own trie format;
- writes SAI index files at the version the DSE release writes, which the setting selects (`aa` for `DSE_6_8`, `ca`
  for `DSE_6_9`);
- runs Paxos v1 only (`paxos_variant: v1`), as DSE does.

In the other direction, HCD 2.0 reads what DSE left behind. At its first start it replays DSE's commit log and deletes
DSE's segments once what it replayed from them is flushed, converts DSE's hints files and delivers those hints.

**It freezes the cluster's shape.** Upgraded nodes refuse schema changes. They also refuse topology and on-disk changes,
such as bootstrap, replace, decommission, removenode, rebuild, repair, sstable import and bulk load. One exception: a
node, DSE or HCD 2.0, that is gone for good can be removed from an upgraded node still in the compatibility mode, once
the operator has made sure it will not come back (the runbook's section 6, not validated). DSE nodes cannot be changed,
so they refuse none of these: the operator must make sure nobody runs them through a DSE node. Upgraded nodes also
refuse to start while some DSE access controls they cannot enforce still exist (`RESTRICT` and row-level access
control). The preflight tool blocks on the others, or the node drops them, which removes access, never grants it
([SECURITY.md](SECURITY.md)). Upgraded nodes also refuse to start while DSE features outside DSE core are in use, or
while the schema holds a materialized view, which the in-place upgrade does not support.

**It keeps the way back open, until the switch to `UPGRADING`.** Any upgraded node can go back to DSE on its own. The
rollback restores the node's system tables from a snapshot taken at its upgrade, and DSE's node metadata, if HCD 2.0
moved it, from a copy taken with the snapshot. Its data stays as HCD 2.0 left it, because DSE reads those sstables. The
node should be down for less than the other nodes' hint window (3 hours by default), or it misses writes until a repair.
DSE nodes may already have stopped storing hints for a node that ran HCD 2.0 for more than 3 hours. Rolling back the
last upgraded node returns the cluster to all DSE. The switch to `UPGRADING` is the point of no return: from the first
node restarted in `UPGRADING` on, no node goes back to DSE, and a node that started in `UPGRADING` refuses to start in
the DSE 6 mode again (it has written files DSE cannot read). A node refuses to start outside the mode while its upgrade
marker file is present or it still has a DSE peer on record; the switch to `UPGRADING` deletes both while the node is
stopped, before its start in `UPGRADING`.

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
   base tables keep their data), the access controls listed in [SECURITY.md](SECURITY.md), and the `VECTOR` columns of
   DSE 6.9. Configure every client driver to use native protocol version 4, which both products accept. Turn off the
   NodeSync flag of every replicated table (the NodeSync service itself goes off after the preflight). Note the DSE
   release, 6.8 or 6.9: it gives the value of `storage_compatibility_mode` (`DSE_6_8` or `DSE_6_9`). Give `system_auth`
   replicas in every data center; three (or as many as the nodes) are recommended, so that with three nodes or more an
   upgraded node can start while one node is down (the preflight blocks where an upgraded node could not start at all, a
   data center with no replica for example, and warns below the recommendation in a data center of three nodes or more;
   single-node and small development clusters can be upgraded as they are). With several data centers put the replicated
   system keyspaces in every data center (for those other than `system_auth`, the preflight warns where a data center
   lacks replicas, or, with three nodes or more, has fewer than recommended). Then restart every DSE node once, so the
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
4. **Switch to `UPGRADING`** ([section 5](RUNBOOK.md#s5)). Once every node runs HCD 2.0 and the checks pass,
   restart each node with `storage_compatibility_mode: UPGRADING`. The mode is read only when a node starts, so this is
   a rolling restart: it cannot be changed on a running node, and the files of the upgrade that keep a node from
   starting outside the mode are deleted while the node is stopped. From its first start in `UPGRADING` a node writes
   the formats of HCD 2.0 (commit log version 110, trie `cc`) and adds the system tables DSE lacks; it cannot go back.
   Then run a full repair. Each node fills the reverse index of the permissions by itself at its first start in
   `UPGRADING`; no `DROP` runs before every node has done so and the repair has run. HCD 2.0 has no NodeSync, so
   schedule regular repairs from then on. Later, one more rolling restart sets `NONE`. Until every node runs `NONE`, no
   TTL may expire after 2038: such a write is refused (or capped, by configuration), and no data with such times is
   bulk-loaded. Two settings of the mode stay after the switch, `paxos_variant: v1` and
   `uuid_sstable_identifiers_enabled: false`, each changed later with its own rolling restart, outside this procedure.
   Remove any `-Dcassandra.sai.latest.version` or `-Dcassandra.trie_index_format_version` line left from an earlier
   procedure ([section 2](RUNBOOK.md#s2), [section 5](RUNBOOK.md#s5)): outside the mode they would apply again.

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
  starts with every sstable at `me` (`nodetool upgradesstables` on DSE 5.1 first). A hint those files cannot hold (a
  time after 2038, or one larger than the hints buffer) is not stored, and its table is repaired after the switch to
  `UPGRADING`. No SAI: DSE 5.1 has none, and an upgraded node refuses to create an SAI index until the switch to
  `UPGRADING`, even with `allow_ddl`. A node that is refused on a compressor DSE 5.1 does not read can rewrite its
  sstables in the mode (`nodetool upgradesstables`), which the mode allows.
- **What it reads of DSE 5.1.** DSE 5.1's sstables, `system.local` and `system.peers` (DSE 5.1 has no node metadata
  files), commit log and hints files, at the first start.
- **More to remove first, on DSE 5.1.** Beyond what section 4 lists in its step 1: row-level access control on tables (a
  view is dropped like every view; never `UNRESTRICT ROWS` on it), SASI indexes, `COMPACT STORAGE`,
  `DateTieredCompactionStrategy`, compressors other than LZ4, Snappy and Deflate, columns of a type the mode does not
  write for DSE 5.1 (a custom type), Thrift (`start_rpc`, on as installed), a second native port, and incremental
  repair, which the `me` sstables cannot take until they are rewritten after the switch to `UPGRADING`.
- **The way back.** Any upgraded node goes back to DSE 5.1, a single-node cluster included, keeping its data. Before it,
  the preflight tool checks the node's files (`dsepreflight --rollback-check`) beside its open Paxos rounds. The hints
  an upgraded node holds for other upgraded nodes are delivered before it goes back where their targets are up: DSE 5.1
  sends hints only to a node with its own schema version, so those it keeps wait for their target's rollback or this
  node's next upgrade. The switch to `UPGRADING` sets `storage_compatibility_mode: UPGRADING` in one restart and is
  the point of no return; from then on the nodes write big `oa` (`nodetool upgradesstables` rewrites the `me` ones, for
  incremental repair). `NONE` follows later, as from DSE 6.
- **Validation.** The procedure was run end to end three times, each time on a test cluster of three DSE 5.1.51 nodes in
  one data center: the upgrade, the checks of the mixed phase, the rollback of one node to DSE 5.1, the full upgrade,
  the end of the mode and the repairs, with the data unchanged and no failed or wrong read or write, other than requests
  to a coordinator while it restarted. It was run once with `internode_encryption: all`, not with several data centers,
  with internode TLS `dc` or `rack`, or with compression between the two products, or with a rollback while other nodes
  ran HCD 2.0; its data set was small, and it was not a test of performance or of scale. The fill of the permissions
  index by the nodes and the refusal of an index class HCD 2.0 cannot load or of a materialized view rest on unit and
  in-JVM tests only. It also rests on files and bytes captured on real DSE 5.1.51 nodes, which the tests read, a trial
  on DSE 5.1.51 of the repair of the row a failed `UNRESTRICT ROWS` on a view leaves, and the tests of HCD 2.0 in the
  mode (section 7). Those runs had builds where the mode took a second setting beside `storage_compatibility_mode`; the
  mode set by `storage_compatibility_mode` alone rests on unit and in-JVM tests only.

## 6. Limits

The full list is [section 0 of RUNBOOK.md](RUNBOOK.md#s0); for DSE 5.1, [section 0 of
RUNBOOK-DSE51.md](RUNBOOK-DSE51.md#s0), with the differences of section 5 above.

- **Not for production.** The runbook is for review by the team of the upgrade owner, the person who decides
  for the upgrade.
- **DSE core only.** DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication are not supported.
- **No materialized views.** They are dropped on DSE before the upgrade; the base tables keep their data. The preflight
  tool blocks on them, and an upgraded node refuses to start while the schema holds one. Once every node runs
  `UPGRADING`, views can be created again as HCD 2.0 views.
- **No vector search.** ANN workloads and tables with `VECTOR` columns, which only DSE 6.9 has, are not supported by
  the in-place upgrade from DSE 6.9 to HCD 2.0: remove those columns or tables, or move that data by other means, before
  the upgrade. The preflight tool blocks on them.
- **The latest DSE 6.8 or 6.9 patch release, or DSE 5.1.51, only.** Other releases must first be upgraded with DSE's
  own procedure.
- **No encrypted (TDE) tables, and no KMIP key provider.** Out of scope of this version. The preflight tool
  blocks on TDE.
- **No schema, role, grant or topology change** from the preflight to the switch to `UPGRADING`, and no repair except
  the full repair right before the first node.
- **A deadline.** The whole mixed phase, the switch to `UPGRADING` and its repair must finish within the smallest
  `gc_grace_seconds` of the tables that take deletes, counted from the start of the full repair before the first
  node.
- **Serial reads under contention.** A `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded node can fail with
  a `WriteTimeout` (write type `CAS`) where DSE answers a `ReadTimeout`. Applications that handle one must handle the
  other the same way.
- **Not validated at scale.** The test clusters have three and six nodes; clusters of tens to hundreds of nodes are
  out of scope of this version.
- **No performance claim.** This work does not measure or claim performance parity between HCD 2.0 and DSE 6.8, 6.9 or
  5.1: throughput and latency may differ, in either direction, with the workload. Benchmark the workload on HCD 2.0,
  with the settings that stay after the switch to `UPGRADING` (phase 4), before the upgrade, and size the cluster from
  that.
- **The value of the mode is the operator's.** Nothing checks `DSE_6_8` or `DSE_6_9` against the DSE release of the
  cluster. `DSE_6_9` on a DSE 6.8 cluster writes SAI index files of a version DSE 6.8 is not known to read (not run): a
  node rolled back to DSE 6.8 is expected to rebuild those indexes at its start (SAI queries on that node are incomplete
  until it finishes).
- **DSE 5.1: one data center validated, without internode TLS and with `internode_encryption: all`**, and no SAI
  during its mixed phase (section 5).

## 7. Status

- **Runbook version 2.5**, **not for production**: [RUNBOOK.md](RUNBOOK.md), the short operator runbook, and
  [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md), its reference with the same section numbers: the full procedure, the
  rationale, the edge cases and what was validated. What each version changed is in the reference's
  [header history](RUNBOOK-REFERENCE.md#history).
- **Validated on DSE 6.9.26**: one data center of three nodes, and two data centers of three nodes each, with internode
  TLS off and with `internode_encryption` set to `dc`, `rack` and `all`. The full rolling upgrade, rollbacks and the end
  of the mode all ran. Also, with `system_auth` at DSE's default of one replica, a single node upgraded as it is, the
  end of the mode included, and a data center of three nodes upgraded node by node.
- **Validated on DSE 6.8.65**, in one data center: without internode TLS the full rolling upgrade, the end of the mode
  and rollbacks; with `internode_encryption: all`, the mixed phase with one node upgraded; on a smaller test cluster,
  the order of the restart and of the rewrite with `system_info_encryption` (as on DSE 6.9.26). In two data centers,
  development runs only.
- **The builds of those runs** turned the mode on with a second setting beside `storage_compatibility_mode: HCD_1`, and
  had the SAI on-disk version set by a JVM option, and ended the mode with `HCD_1`; what they observed stands. The mode
  set by `storage_compatibility_mode` alone (`DSE_6_8` or `DSE_6_9`), the SAI version it selects, and the end of the
  upgrade as this version makes it, `UPGRADING` then `NONE`, rest on unit and in-JVM tests only.
- **Not validated:** several data centers on DSE 6.8; some rollback cases with internode TLS; the fill of the
  permissions index by the nodes at the switch to `UPGRADING` and the refusal at startup of an index class HCD 2.0
  cannot load or of a materialized view (unit and in-JVM tests only). The runbook's header lists every item, under ["Not
  validated"](RUNBOOK.md#not-validated).
- **Out of scope of this version:** TDE (and KMIP), upgrade tests with docker images of DSE and HCD 2.0, and
  validation at scale (tens to hundreds of nodes).
- **DSE 5.1.51**: [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md), version 1.2, **not for production**. **Validated** three times
  on one data center of three DSE 5.1.51 nodes, on a small data set, twice without internode TLS and once with
  `internode_encryption: all` (every internode connection encrypted at every phase): the full rolling upgrade, the
  checks of the mixed phase, the rollback of one node and the end of the mode all ran, with the data unchanged and no
  failed or wrong read or write, other than requests to a coordinator while it restarted. It also rests on the files and
  bytes DSE 5.1.51 writes, captured on real DSE 5.1.51 nodes and read by the tests of HCD 2.0 (sstables, system tables,
  schema and grants, commit log, hints, transaction logs, batches, Paxos rows, gossip and handshake bytes, DSE's
  configuration); a trial on a three-node DSE 5.1.51 cluster of the repair of the leftover row of a failed
  `UNRESTRICT ROWS` on a view; and the unit and in-JVM tests of HCD 2.0 in the DSE 5.1 mode and of the preflight tool's
  DSE 5.1 checks (those runs had builds with a second setting beside `storage_compatibility_mode`; the mode set by
  `storage_compatibility_mode: DSE_5_1` alone, and the end of the upgrade with `UPGRADING` then `NONE`, rest on unit and
  in-JVM tests only). Not validated: several data centers, internode TLS `dc` and `rack`, client TLS and compression
  between the products, some rollback cases, larger clusters and data sets, and performance; the fill of the permissions
  index by the nodes and the refusal of an index class HCD 2.0 cannot load or of a materialized view (unit and in-JVM
  tests only); the runbook's header lists every item, under ["Not validated"](RUNBOOK-DSE51.md#not-validated).
- **The build.** The runbooks require the HCD 2.0 release that contains the whole DSE compatibility work, its DSE 5.1
  part and its sync with the `main` code line included. The validated results above were taken with development builds
  of this work; no validation run has used that release yet.

## 8. Tools

- **`dsepreflight`** runs on a DSE node from the unpacked HCD 2.0 tarball, with JDK 17. It reads the node's files and
  asks its `nodetool`, and never changes either. It reports `READY` (exit 0) or blocking findings (exit 1), each with a
  remedy, or `INCOMPLETE` (exit 3) when the live state could not be read completely; exit 2 means it could not inspect
  the node. `dsepreflight --aggregate` checks the reports of every node together, each written at most 24 hours before
  it. `dsepreflight --paxos-rollback` lists the open Paxos rounds of a node being rolled back. On a DSE 5.1.51 node it
  takes a DSE 5.1 inspection of its own, and `dsepreflight --rollback-check` checks the files of a node going back to
  DSE 5.1. [PREFLIGHT.md](PREFLIGHT.md) describes every check it makes, and what it leaves to the operator.
- **`nodetool compatstatus`** runs against an HCD 2.0 node. It prints the storage compatibility mode, the sstable
  format written, each peer's messaging version, the DSE peers seen, the DSE access controls not enforced and the
  requests refused during the upgrade, among others.

## 9. Code areas

The code of this work, by area. Java classes are named by their path under `src/java/org/apache/cassandra/`, for
example `net/Message`; other files by their path from the top of the repository. The "shared path" entries are where a
reviewer should look hardest.

| Area | What it does | Main code | Risk outside the modes |
|---|---|---|---|
| Test fixtures | Files from real DSE 6.8.65 and 6.9.26 nodes (sstables, schema, node files, commit log, hints, Paxos and gossip state, handshake bytes), the DSE configuration of the test clusters, and their loader. | `test/data/dse-compat/`, `test/unit/…/dsecompat/DseFixtures` | None: test files only. |
| The mode and its configuration | The `storage_compatibility_mode` values `DSE_6_8` and `DSE_6_9`, the mode they turn on and its checks, the SAI on-disk version they select, the system properties of the mode, the shared DSE constants, and the counters of refused requests. | `utils/StorageCompatibilityMode`, `config/InternodeCompatibilityMode`, `config/DatabaseDescriptor`, `config/CassandraRelevantProperties`, `index/sai/disk/format/Version`, `net/DseCompat`, `net/DseCompatRefusals`, `conf/cassandra.yaml`, `conf/cassandra_latest.yaml` | The checks act only in the DSE 6 mode; the SAI version selector returns the stock version outside it. |
| Handshake and legacy framing | The pre-4.0 three-message handshake, the unframed and LZ4 frame codecs, the choice of dialect for each peer, the message types DSE knows, the TLS ports DSE uses and the refusal of a plain-text retry towards DSE peers, and the record of the DSE peers seen. | `net/HandshakeProtocol`, `net/InboundConnectionInitiator`, `net/OutboundConnectionInitiator`, `net/FrameDecoderLegacy*`, `net/FrameEncoderLegacy*`, `net/MessagingService`, `net/Verb`, `net/DsePeers`, `net/DseDialectVersions`, `net/DseTlsPorts`, `service/DsePeersRecord` | Shared path: connection setup, for messages and streams. The pre-4.0 branches and the refusal of the plain-text retry run only in the DSE 6 mode. |
| Message codec and serializers | The pre-4.0 message header and parameters, and the version 11 branches of the serializers. | `net/Message`, `net/ParamType`, `db/ReadResponse`, `db/filter/ColumnFilter`, `db/filter/DataLimits`, `db/SerializationHeader`, `db/Columns` | Shared path: the serializers. The version 11 branches run only for DSE peers. |
| DSE node files and features outside DSE core | The import of DSE's node metadata, the traces of DSE workloads and features outside DSE core, and the refusal of the custom index classes this software cannot load and of materialized views. | `nodes/CC4NodesFileReader`, `nodes/Nodes`, `nodes/Dse6UpgradeNodesPersistence`, `nodes/DseNodesFiles`, `service/Dse6NonCoreTraces`, `index/SecondaryIndexManager` | Shared path: the reader of node files and the choice of their import, also used by upgrades from HCD 1.x, whose import is unchanged. |
| Data written by DSE, and logs and statistics DSE reads | Replays DSE's commit log, converts and delivers DSE's hints, replays DSE's batchlog and reads DSE's Paxos state; names and writes the sstable transaction logs as DSE 6 reads them, so that a node rolled back to DSE completes them; writes the cell count histogram of new sstables with DSE 6's bucket count. | `hints/DseHintsConverter`, `hints/HintsDispatcher`, `db/commitlog/CommitLog`, `batchlog/BatchlogManager`, `service/paxos/uncommitted/PaxosRows`, `db/lifecycle/DseTransactionLogs`, `db/lifecycle/LogFile`, `db/lifecycle/LogRecord`, `io/sstable/metadata/MetadataCollector` | Shared paths: commit log replay, hints, batchlog, the sstable transaction logs and the sstable statistics. The DSE branches run only on DSE's files and records; the transaction logs get DSE 6's file names, and their remove records the stats file's time, and new sstables DSE 6's histogram size, only in the DSE 6 mode (for the node and for the offline tools). |
| DSE keyspaces in the schema | Loads DSE's own keyspaces, those with `LocalStrategy` included, and defers the system-table additions DSE lacks. | `schema/DseSystemKeyspaces`, `schema/Schema`, `schema/SchemaConstants`, `schema/SchemaKeyspace`, `db/Keyspace`, `tracing/TraceKeyspace` | Shared path: a new list of the keyspaces that own token ranges, used by bootstrap, pending ranges, repair, size estimates and many `StorageService` operations, among them the effective ownership that `nodetool status`, `ring` and `describecluster` show without a keyspace. It is the same list as before when no keyspace uses `LocalStrategy`, and DSE's two such keyspaces are accepted in every mode. |
| Auth and DSE access controls | Reads DSE's permission names and resources, drops DSE-only grants, and refuses to start on `RESTRICT` and row-level access control. | `auth/CassandraAuthorizer`, `auth/AuthConfig`, `auth/Resources`, `service/Dse6AccessControlCheck` | Shared path: `CassandraAuthorizer`. In every mode it reads DSE's grants of `UPDATE` and `TRUNCATE` as `MODIFY`; only DSE writes them. Outside the modes, on a `system_auth` that came from DSE, each node fills the reverse index of the permissions once (after DSE 5.1, each node that ran in the mode); a cluster that never ran DSE pays a metadata lookup and one local read at setup and at each drop of a resource. |
| Gossip | DSE's gossip states and their numbering, the echo retries to DSE nodes, and the gossip exchange with DSE peers. | `gms/DseGossipStates`, `gms/DseEchoRetries`, `gms/EndpointState`, `gms/Gossiper`, `gms/GossipDigestAck` | Shared path: the gossip state serializer and the digest handlers. |
| Operational guards and the schema freeze | Refuses schema changes, topology changes, repair, import, bulk loads and similar operations during the upgrade, and the reads DSE cannot serve. | `service/DseUpgradeGuards`, `service/DseReadGuard`, `service/StorageService`, `service/StorageProxy`, `cql3/statements/schema/AlterSchemaStatement`, `cql3/statements/schema/CreateViewStatement`, `streaming/StreamDeserializingTask` | Calls on shared entry points, among them the first message of every incoming stream session (`StreamDeserializingTask`), checked for a bulk load only. The guards also act outside the mode while a DSE peer is known; they are inert in a cluster that never ran DSE. |
| Startup checks | Refuses the DSE 6 mode on a node that already ran without it, or with a DSE version to gossip that it may not use; warns about EC2 names that differ from DSE's; refuses a start outside the mode while a DSE peer or the upgrade marker remains. | `service/StartupChecks`, `service/DseUpgradeMarker`, `service/CassandraDaemon`, `locator/Ec2Snitch` | Runs outside the mode too. Inert on a node that never saw DSE. |
| The preflight tool | `dsepreflight`: the offline check of a DSE node, the cluster aggregate and the Paxos rollback listing. | the `tools/dsepreflight/*` classes, the `tools/bin/dsepreflight` script | None: a new offline tool. |
| `nodetool compatstatus` | The operator's view of the mode, the peers and the refusals, and the JMX attributes behind it. | `tools/nodetool/CompatStatus`, `tools/NodeProbe`, `net/MessagingServiceMBeanImpl` | None: a new command and new read-only attributes. |
| The DSE 5.1 mode | `storage_compatibility_mode: DSE_5_1`: the DSE 5.1 peers, their gossip and the TLS ports they use, `system.local` and `system.peers` as DSE 5.1 writes them, the writers of big `me` sstables and of hints version 1, the compressors and column types DSE 5.1 reads, and the preflight tool's DSE 5.1 inspection and rollback check. The DSE 6 areas above gain their DSE 5.1 cases in the same classes. | `config/InternodeCompatibilityMode`, `utils/StorageCompatibilityMode`, `gms/Dse51GossipStates`, `db/Dse51SystemTables`, `schema/Dse51Compressors`, `schema/Dse51ColumnTypes`, `hints/Dse51Hints`, `hints/Dse51HintsCompression`, `io/sstable/format/big/BigFormat`, `db/compaction/Upgrader`, the `tools/dsepreflight/Dse51*` classes | Shared paths: the big sstable writer and reader, hints, the system tables. Outside the DSE 5.1 mode, by design: DSE 5.1's five columns of `system.local` and `system.peers` are dropped columns in every mode, Paxos rows stored at messaging version 10 or 11 are decoded, the rebuilt bloom filter of a legacy big or trie sstable is saved in the layout its version reads, a hints file without its statistics companion logs a WARN, and a start outside the DSE 5.1 mode is refused while the files of the upgrade from DSE 5.1 are on the node. |
| In-JVM tests and build | Mixed-cluster tests with HCD 1.2 nodes standing in for DSE, their harness, and the build and CI targets that run them. | `test/distributed/…/dsecompat/`, `build.xml`, `.build/run-tests.sh`, `.build/build-rat.xml`, `test/bin/build-hcd12-dtest-jar.sh`, `.gitignore` (`build-hcd12/`) | Every in-JVM test node now runs two DSE startup checks and waits for its queued sstable deletions at stop (`Instance`), and the existing `jvm-dtest` split leaves out the new tests that start HCD 1.2 nodes, which get their own target. |

**How a node outside the modes stays unchanged.** Outside the modes is the default (every value of
`storage_compatibility_mode` other than `DSE_6_8`, `DSE_6_9` and `DSE_5_1`), and every HCD 2.0 cluster that never ran
DSE runs there. The rule is that every guarded entry point calls a static of `DatabaseDescriptor` derived from
`storage_compatibility_mode` (`isDse6CompatibilityMode()` and its siblings for the node, `isDse6SSTableOutput()` and its
siblings for the on-disk output of the node and the tools). Each change is tested with the existing unit tests of the
packages it touches, with the default configuration, and must not change them. Those that touch `net/` also run the
existing in-JVM tests of message forwarding, gossip and mixed native protocol versions. Some paths run outside the modes
too, by design: the guards and the startup checks while a DSE peer is known or recorded, the new keyspace list, the
reading of DSE's grants, the fill of the reverse index of the permissions on a `system_auth` that came from DSE, and the
bookkeeping of the DSE peer list in gossip. Without DSE data or DSE peers they change nothing.

## 10. Where to read next

| You are | Read |
|---|---|
| A manager | This page, then [section 0 of RUNBOOK.md](RUNBOOK.md#s0) (the limits). |
| An operator upgrading from DSE 5.1 | [SECURITY.md](SECURITY.md) (section 5 for DSE 5.1), then [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md) from the top; [PREFLIGHT.md](PREFLIGHT.md) section 7 for the checks of the preflight tool. |
| An operator upgrading from DSE 6.8 or 6.9 | [SECURITY.md](SECURITY.md), then [RUNBOOK.md](RUNBOOK.md) from the top, with the "Details" links of each section to [RUNBOOK-REFERENCE.md](RUNBOOK-REFERENCE.md); [PREFLIGHT.md](PREFLIGHT.md) for the checks of the preflight tool. |
| An engineer | Section 9 above for the code areas; [PREFLIGHT.md](PREFLIGHT.md) for what the preflight tool checks. |
| Curious about the history | Section 7 above (status) and the [header history](RUNBOOK-REFERENCE.md#history) of the runbook. |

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
| Upgrade marker | The file `dse-upgrade-in-progress` (`dse51-upgrade-in-progress` from DSE 5.1) in an upgraded node's metadata directory; deleted at the switch to `UPGRADING`, while the node is stopped and before its start in `UPGRADING`. |
| Preflight | The `dsepreflight` check of a DSE node before the upgrade. |
| `bti` / `bb` | The trie-based sstable format, and the version of it that DSE reads and writes. |
| SAI | Storage-attached indexing, the secondary indexes stored next to each sstable; in the DSE 6 mode HCD 2.0 writes them in the version of the DSE release (`aa` for `DSE_6_8`, `ca` for `DSE_6_9`). |
| Paxos v1 | The lightweight-transaction protocol DSE uses; HCD 2.0 must use it in the mode. |
| Hint window | How long a node stores writes for a peer that is down (3 hours by default). |
| `gc_grace_seconds` | How long deletion markers are kept; repairs must run within it. |
