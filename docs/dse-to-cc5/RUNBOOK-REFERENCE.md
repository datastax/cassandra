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

# <a id="header"></a>Runbook reference: in-place upgrade from DSE 6.8/6.9 to HCD 2.0 (for version 2.10)

> **This is the reference, not the operator runbook.** The operator runbook is [`RUNBOOK.md`](RUNBOOK.md), version 2.10,
> not for production, with only what the operator does; each of its sections links to the matching part of this file,
> and both files use the same anchor ids and the same section, item, step and check numbers. This file holds the full
> procedure with its rationale, the edge cases and the detail of what was validated and what was not. A reference in
> the text below to a section, item, step or check, or to "this runbook", is to this file. New results are added here
> first, and to `RUNBOOK.md` only when a step changes.
>
> **Upgrading from DSE 5.1?** This file and `RUNBOOK.md` cover the upgrade from DSE 6.8 and 6.9 only. The upgrade
> from DSE 5.1.51 has its own procedure, [`RUNBOOK-DSE51.md`](RUNBOOK-DSE51.md), with other settings, checks and
> rollback steps; it cites the sections of `RUNBOOK.md` where a step is the same.

| | |
|---|---|
| From | DataStax Enterprise 6.8 or 6.9 at the latest patch release at the time of the upgrade (as of this version DSE 6.8.66 or DSE 6.9.26; section 1, "Required DSE release"), DSE core only (the Cassandra workload), one DSE release on every node |
| To | HCD 2.0 (the `main` code line) with the DSE 6 compatibility mode, `storage_compatibility_mode: DSE_6_8` (from DSE 6.8) or `DSE_6_9` (from DSE 6.9) |
| Build required | The tarball of the HCD 2.0 release that contains the DSE 6 compatibility mode, run on JDK 17 (section 1, "Build requirement"). No validation run has used that release yet: the validated runs below used earlier builds. |
| Scope | One or more data centers. Several data centers are validated on DSE 6.9.26 without internode TLS and with `internode_encryption: dc`, `rack` and `all`, the last two each through the upgrade of the data center upgraded second and the switch to `HCD_1` of the earlier procedure; on DSE 6.8 several data centers ran only in development runs on DSE 6.8.65 and are not validated (DSE 6.9 is the target release); the procedure is the same. Racks as tested: three racks of one node each (one data center); two data centers of three nodes, each with a rack of two nodes and a rack of one (with three replicas per data center, so the rack rule itself did not run); one data center of two or three nodes in one rack, and a single node, in test runs. Clusters without encrypted (TDE) tables, and without a KMIP key provider. |

<a id="validated"></a>**Validated** (on test clusters of three nodes in three racks, or of two data centers of three
nodes, each with a rack of two nodes and a rack of one and one seed per data center, and, where said below, one data
center of two or three nodes in one rack, or a single node; with builds earlier than this
version's code: the texts quoted in this file are this version's, and what this version changed in the behaviour is in
the Not validated list below):

| DSE release, topology | No internode TLS | `internode_encryption: dc` | `rack` | `all` |
|---|---|---|---|---|
| 6.9.26, one data center | full upgrade, switch to `HCD_1`, rollback with the Paxos steps, NodeSync procedure | mixed phase, one node upgraded | mixed phase, one or two nodes upgraded; rollbacks with and without DSE's legacy TLS port | mixed phase, one node upgraded |
| 6.9.26, two data centers | full upgrade, a rollback, switch to `HCD_1`; writes at `EACH_QUORUM` and `ALL` through every node | one data center upgraded; two rollbacks with the Paxos steps, with and without DSE's legacy TLS port | full upgrade and switch to `HCD_1`, no rollback | full upgrade and switch to `HCD_1`, no rollback |
| 6.8.65, one data center | full upgrade, switch to `HCD_1`, rollback with the Paxos steps | not validated | not validated | mixed phase, one node upgraded |
| 6.8.65, two data centers | development runs only | development runs only | not validated | development runs only |

In detail:
- **DSE 6.8.65, one data center:** the mixed phase with one node upgraded; reads and writes through every coordinator
  (writers and readers at `ONE`/`ALL`, `QUORUM`/`QUORUM` and `ALL`/`ONE`, with paging); LWTs, counters, hints and
  batches; the full rolling upgrade and the switch to `HCD_1`; a rollback with `dsepreflight --paxos-rollback`.
  Internode TLS with `all` and both settings of `legacy_ssl_storage_port_enabled`, one node upgraded: the upgraded node
  connected to the DSE nodes' `ssl_storage_port`, and they to its own. On a single node with the SAI version `aa` pinned
  by hand: SAI-indexed tables written, deleted from, flushed and compacted on HCD 2.0, then the rollback, DSE answering
  from HCD 2.0's index files with no index build (section 2, "Validated").
- **DSE 6.9.26, one data center:** the mixed phase; reads and writes through every coordinator at the same levels, LWTs,
  counters, hints and batches; a rollback; the full rolling upgrade and the switch to `HCD_1` with F1 to F3; replica
  placement identical through DSE and HCD 2.0 for keyspaces with replication factor 1 and 2; the NodeSync procedure of
  section 1 item 6 (the flag off on every user table and every table of DSE's keyspaces, kept across a DSE restart, then
  the full repair, which covered them all; the statements typed out, not generated); the switch to `HCD_1` with the
  client traffic taken off before each drain (no refused and no failed request) and F3 with its `system_distributed`
  repair.
- **Internode TLS in one data center, DSE 6.9.26:** `all` with the configuration of section 3b step 3, and again with
  DSE's `enable_legacy_ssl_storage_port` and HCD 2.0's `legacy_ssl_storage_port_enabled` changed on the running nodes
  (DSE's `false` with HCD 2.0's `true`, then both `true`); `rack` (three racks of one node: every pair encrypted) and
  `dc` (one data center: nothing encrypted); each with one node upgraded, every node `UN` and no failed request. With
  `rack`: a rollback without DSE's legacy TLS port, in which the other DSE nodes saw the rolled-back node `DN` until
  each of them was restarted (it was the only upgraded node; section 4, "With internode TLS on DSE 6.9"); DSE's legacy
  TLS port set on every DSE node with a rolling restart before the upgrade, with HCD 2.0's
  `legacy_ssl_storage_port_enabled: false` (section 1, "Internode TLS on DSE 6.9"), through the mixed phase and a
  rollback, every node seeing the rolled-back node `UN` within half a minute, with no failed request; without that port,
  two upgraded nodes, then the rollback of one while the other stayed upgraded, with T1 and T3 by hand: no restart
  needed and no failed request; after the rollback of the only upgraded node with DSE's legacy TLS port, the repair on
  DSE, NodeSync turned on for one table and role changes through each DSE node: DSE refused NodeSync and repairs failed
  between one DSE node and the rolled-back node until every DSE node was restarted (the restart after the last rollback,
  section 4); without that port, a rollback with T1 and T3 in which the other DSE nodes saw the rolled-back node `DN`
  until one of them was restarted, the other recovering by itself about two minutes later.
- **The restart after the last rollback without internode TLS, DSE 6.9.27, one data center** (a patch release newer than
  the one this version names; three nodes, NodeSync off, a shortened ring delay): after the rollback of the only
  upgraded node, one DSE node kept refusing messages to the rolled-back node (`Cannot write message
  READS.MULTI_RANGE_READ … to legacy node` for minutes, `serializedSize() called with non-matching version OSS_30` in
  its dispatch of hints when the rolled-back node started, its writes to that node timing out and its hints for it
  written again every 10 s, reads at `ALL`, SAI counts included, timing out), while gossip looked normal and the other
  DSE node was not affected; restarting every DSE node behind the restart gate, the rolled-back node last, ended it: no
  such line afterwards, reads at `ALL` passed, and `nodetool repair -full -pr` and the repair of `system_distributed`
  passed. It did not happen on every run.
- **A node lost for good, DSE 6.9.26, one data center** (three nodes; a build with stricter rules for lost nodes than
  this version's): a DSE node stopped for good with one node upgraded, then an HCD 2.0 node stopped for good with two
  upgraded; in both, `removenode` of the lost node refused on an upgraded node and its assassination allowed, the node
  then gone from the ring of every node left (section 6).
- **Test runs, DSE 6.9.26, a single node and one data center of three nodes, `system_auth` at DSE's default** (one
  replica; authentication on, with DSE's shipped authenticator, authorizer and role manager; on one machine, the
  processes started by hand, without systemd units): the single node, on DSE's shipped configuration (`DseSimpleSnitch`,
  one token), upgraded as it is: HCD 2.0 started at the first try, the role logged in, a wrong password and the grants
  it lacks refused as on DSE, and the switch at the end of the upgrade (an earlier form of section 5) went through. The
  three nodes, `GossipingPropertyFileSnitch` in one rack: the aggregate `READY`; the rolling upgrade, one node at a time
  with the others up, the seed last, every node started at the first try, the gate of step 7 passed after each. Not
  run: section 1 item 6 on the three nodes (a fresh cluster, the NodeSync flags left on, so its full repair printed
  `Skipping anti-entropy repair` lines), the switch at the end of the three nodes, a rollback.
- **Test runs, DSE 6.8.65 and 6.9.26, one data center** (two or three nodes in one rack, on one machine): DSE's own
  hints files delivered to a DSE node (by a build that rewrote them at HCD 2.0's first start; section 3b step 4); with
  `system_info_encryption`, what DSE encrypts, the preflight's findings on it, and the order of the restart and of the
  rewrite, except the replay of encrypted commit log segments and the rewrite once every node runs with the setting off
  (section 1, "Required DSE release").
- **Two data centers, DSE 6.9.26** (`system_auth`, `system_distributed`, `system_traces`, `dse_security`, `dse_leases`
  and `dse_perf` on `NetworkTopologyStrategy` with three replicas in each data center, set when the cluster was created,
  before any data: section 1 item 7; `internode_compression: dc`):
  - without internode TLS, end to end: the preflight aggregate `READY`, listed by data center and rack; the full repair;
    one data center at a time, one node at a time, the seed last in each; writes at `EACH_QUORUM` and `ALL` and counter
    increments at `ALL` through every node, DSE ones included, with one data center fully upgraded and the other on DSE,
    then partly upgraded; a rollback of a node that is not a seed, with its data center's seed on HCD 2.0 and the other
    data center on DSE (section 4 without steps 5 and 6, and T0, T1 and T3 as a rehearsal), then its re-upgrade; the
    switch to `HCD_1`, F3 data center by data center; a client at `LOCAL_QUORUM` with conditional updates at
    `LOCAL_SERIAL` in each data center, through a data-center-aware policy, with no failed request and no wrong read;
    DSE's `system.peers` and HCD 2.0's `system.peers_v2` agreeing on every node's data center, rack, host id and tokens
    through the mixed phase;
  - `internode_encryption: dc` with DSE's legacy TLS port: the upgrade of the data center upgraded first, with TLS
    between the data centers (plain inside each); DSE's own forwarder sending forwarded writes to upgraded nodes of its
    data center; a rollback with steps 5 and 6 of section 4, another node staying upgraded, the `SERIAL` and
    `LOCAL_SERIAL` reads through a DSE node of the rolled-back node's data center, on open rounds made for the test
    (the value a quorum accepted kept, the proposals of the node alone and of its snapshot not back); with the port
    then turned off, a second rollback with steps 5 and 6, on the open rounds of the live workload, and T0 to T3 (T2
    restarted one DSE node of four, of the other data center); the data center upgraded first finished with the port
    still off (not the required setting); three clients, at `LOCAL_QUORUM`/`LOCAL_SERIAL`, `QUORUM`/`SERIAL` and
    `EACH_QUORUM`/`SERIAL`, with no failed request and no wrong read;
  - `internode_encryption: dc`, one data center on each product: reads and writes through the six coordinators at `ONE`,
    `QUORUM`, `ALL`, `LOCAL_QUORUM` and `EACH_QUORUM`, paging at `QUORUM` and `EACH_QUORUM` included; LWTs, counters,
    logged, unlogged and conditional batches through every coordinator, with section 0's write timeout of contended
    serial reads as the only failure; clients with no failed request and no wrong read;
  - `rack` with DSE's legacy TLS port and HCD 2.0's `legacy_ssl_storage_port_enabled: false`, on a new cluster: the
    preflight aggregate `READY`, `INTERNODE_TLS` a warning on every node; the data center upgraded first, then the two
    nodes of the other that are not seeds, then its seed, the last node, with DSE's legacy TLS port still on; the DSE
    nodes' connections to the upgraded nodes from outside their rack encrypted, on `ssl_storage_port` and on
    `storage_port` (plain only within a rack), and the upgraded nodes' own connections encrypted except within their
    rack and to themselves; writes at `EACH_QUORUM` and `ALL` through every node after each upgrade phase; with a data
    center running both products, the reads and writes at the five levels above, the LWTs, counters and batches as
    above; the switch to `HCD_1` and F3 under TLS, every node then listening on `storage_port` only, every outbound
    connection encrypted except to the node of the same rack and data center and to itself (section 0); three clients
    with no failed request and no wrong read;
  - `all` with the same settings, on a new cluster: the same upgrade steps and the switch to `HCD_1` with F3; every
    connection across data centers and within them encrypted, a node's connection to itself included after the switch to
    `HCD_1`; three clients with no failed request and no wrong read;
  - without internode TLS, before the `all` cluster: a DSE coordinator's write at `ALL` failing at once behind upgraded
    forwarders (every forwarder of the data center upgraded first on HCD 2.0 and one of its nodes refusing large
    mutations on purpose): `WriteFailure` at once through the DSE nodes, as with every node on DSE.
- **DSE's commit log at the first start, in every run of this list:** a build that renamed each DSE commit log segment
  read at the first start with the suffix `.replayed` instead of deleting it (section 3b step 4).
- **The settings of the mode, in every run of this list:** builds with two settings, and the SAI on-disk version
  pinned by hand with `-Dcassandra.sai.latest.version` (`aa` on DSE 6.8, `ca` on DSE 6.9), where this version has the
  one setting `storage_compatibility_mode: DSE_6_8` or `DSE_6_9`, which also selects that SAI version (section 2). The
  runs ended with a switch to `HCD_1`, where this version switches to `UPGRADING`, then `NONE` (section 5).
- **DSE 6.8.65, two data centers, development runs (not validated):** without internode TLS, the same steps as on DSE
  6.9.26, with no failed request; with `internode_encryption: dc`, then `all`, one data center partly upgraded and
  rollbacks with steps 5 and 6, no node showing the rolled-back node `DN` (DSE 6.8 listens on `ssl_storage_port`), and
  one `QUORUM` write timeout during a DSE restart, before the restart gate waited for the client port (section 4, the
  restart gate).

<a id="not-validated"></a>**Not validated** (each also marked where it applies; passages that apply only with several
data centers and were not validated are marked *(several data centers: not validated)*):
- More than three nodes in a data center or six in all, and scale: tens to hundreds of nodes (gossip and handshakes with
  hundreds of peers, the time per node against `gc_grace_seconds`, the hints held per DSE node), out of scope of this
  version.
- F4 (the fill of the permissions index by each node), and the refusal at startup of an index class HCD 2.0 cannot load
  or of a materialized view: unit and in-JVM tests only; the preflight's `MATERIALIZED_VIEW` and the refusal of
  `CREATE MATERIALIZED VIEW`: unit tests only.
- The single setting `storage_compatibility_mode: DSE_6_8` or `DSE_6_9`, the SAI on-disk version it selects (section
  2) and the client property `cassandra.client.storage_compatibility_mode`: unit and in-JVM tests only, the test runs
  having had builds with two settings and the SAI version pinned by hand.
- The rack rule (racks of two nodes ran with three replicas per data center, so every node held every key) and replica
  placement on keyspaces of replication factor 1 and 2 with several data centers (in-JVM tests only, with HCD 1.2
  standing in for DSE).
- `rack` on DSE 6.8, and `dc` and a rollback with internode TLS on DSE 6.8 beyond a two-data-center development run.
- A rollback with `all` on DSE 6.9, and with `rack` across data centers (the TLS rollbacks on DSE 6.9 ran with `rack` in
  one data center and with `dc` across two).
- T2 and the restart gate as written: T2's list from the rolled-back node's view after its `NORMAL` line and the wait
  for its echo reset ran end to end in a single test (two data centers with `dc`; the echo reset freed both DSE nodes of
  the list, nothing needed a restart); the gate of two views with the clients' errors never ran as written; an earlier
  T2, with every node's view as its list and with `dc` on two data centers, restarted one DSE node, which the
  rolled-back node's echo reset most likely freed anyway; T2 in one data center with that rule (it ran there with each
  node's own view as the gate).
- The restart of every DSE node after the last rollback as a routine step (it ran as the remedy after refusals in two
  tests, on DSE 6.9.26 with DSE's legacy TLS port and each node's own view as the gate, and on DSE 6.9.27, a newer patch
  release, without internode TLS; never after T2), with several data centers (no last rollback ran there), and on DSE
  6.8, where the state it ends was never looked for (a precaution there); NodeSync after the last rollback beyond the
  run with TLS, the repair on DSE after it beyond those two runs, and the cause of the state.
- Section 1 item 7's `ALTER KEYSPACE` and repair on a cluster that already holds roles and data (the test clusters were
  created with the replication in place, with nothing to copy).
- The `LOCAL_SERIAL` reads of section 4 step 6 through an HCD 2.0 coordinator (a rollback in a data center with no DSE
  node left, which section 3 allows for a re-upgrade there; the reads were validated through DSE nodes only).
- The echo request sent again after a failed or expired one (checked only on purpose, between two upgraded nodes).
- For a lost node, DSE or HCD 2.0 (section 6): this version's rules (`removenode` refused while the upgrade is in
  progress, the assassination allowed from any node with its WARN, `removenode force`), the replacement refused, the
  removal again on DSE after a rollback, several data centers and DSE 6.8.
- The Paxos steps of a rollback as this version has them: the reads of the commits the snapshot lacks, the `AFTER_START`
  reads of the after-start file, run through the node once DSE runs on it (section 4 step 5, "The reads after DSE
  starts"): in-JVM tests of the tool's reads only.
- The refusal of an incoming bulk load (`sstableloader`) during the upgrade (section 1 item 5, appendix A.7): unit and
  in-JVM tests only.
- The deletion of each DSE commit log segment read at the first start, after the flush of what it replayed, and its INFO
  line (section 3b step 4, appendix A.10): unit and in-JVM tests only, the test runs having had a build that renamed the
  segments instead.
- The preflight's `TDE_TABLE` on the four tables `system_info_encryption` encrypts with the setting off, and the
  remedies' texts on the key directory and its keytab (section 1, "Required DSE release"): unit tests only, the test run
  having had the earlier texts.
- The refusal of a plain-text retry of internode TLS towards DSE nodes (section 1, "Internode TLS: no plain-text retry
  towards DSE nodes"): unit tests with real sockets only.
- The preflight's blocking `INTERNODE_TLS` (unit tests only; where it ran it did not block: no internode TLS, or DSE's
  legacy TLS port set), the preflight's blocking `HINTS_COMPRESSION` on `hints_compression` (unit tests only; DSE was
  not run with it; on encrypted hints files it ran, DSE 6.8.65 and 6.9.26), and the preflight aggregate's blocking
  `MIXED_STORAGE_PORTS` (unit tests only); the `-Dcassandra.ssl_storage_port` part of appendix A.11's check by hand (1)
  (run with the `storage_port` pattern only).
- The preflight's `SYSTEM_AUTH_REPLICATION` (section 1 items 0 and 7): unit tests only, no test cluster having run the
  tool with `system_auth` short of the replication item 7 asks; the higher replication factor of item 7 bounded by the
  nodes of the data center, a rule of the runbook not exercised; not upgraded as they are: several data centers, or a
  data center of more than three nodes, below three replicas, a data center of two nodes, or of three nodes at two
  replicas, a single node that once had peers, or one with `system_auth` on `NetworkTopologyStrategy` or
  `EverywhereStrategy`; on DSE 6.8, none of it.
- The preflight's `UNREADABLE_INPUT` on a `nodes/peers` it cannot read, its info `NO_PEERS_FILE` on a missing
  `nodes/peers`, and the rollback mode with nodes files it cannot read (section 1 item 0, section 4 step 5): unit tests
  only.
- EC2 snitches (no test cluster ran on EC2; section 1 item 0), `Ec2MultiRegionSnitch` across regions with its private
  and broadcast addresses, and `prefer_local` reconnection to a private address (each test node had one address).
- TDE and KMIP: out of scope of this version (section 0).
- A rollback while every seed a DSE node lists runs HCD 2.0, and a DSE node that is not itself a seed in that state (a
  DSE node that is not a seed rolled back while its data center's seed ran HCD 2.0 and the other data center's seed
  ran DSE rejoined); a data center down or unreachable during the mixed phase (section 3 forbids any upgrade step
  meanwhile).
- The schema-pull counts per DSE node and per reason (counted per upgraded node only).
- An abandoned upgrade (section 0); the return to DSE when a step fails after the drain, before HCD 2.0 starts (section
  3b).
- The first start on an sstable DSE's zero-copy streaming wrote in part (an earlier build exited on it), and a batch
  of `system.batches` that cannot be decoded (section 6): unit tests only.
- The generator of section 1 item 6; the NodeSync procedure, the switch to `UPGRADING` with client traffic taken off
  before each drain and F3 with `system_distributed` on DSE 6.8.
- Several data centers on DSE 6.8 (development runs on DSE 6.8.65 only).
- How long DSE keeps endpoint grouping on after the first upgraded node appears (section 3b step 6b).
- The bytes of DSE's `internode_compression: dc` framing between data centers (it ran with no failed request; DSE asks
  for LZ4 across data centers and for none within one, and its first message carries the compression bit across data
  centers only).
- DSE 6.8.66, the required 6.8 release (DSE 6.8.65 and 6.9.26 ran; 6.8.65 is enough for this version).
- What this version changed, unit and in-JVM tests only (the test runs above had earlier builds): DSE's hints files
  delivered in place, a file cut short up to the cut (section 3b step 4); the check of DSE access controls once at
  startup on this node's replica and the schema (section "Security first"); the refusal of DSE features outside DSE
  core in one text, the workloads of the peers checked by the preflight only (section 1 item 1); every refusal in one
  form, without remedy, counted in `nodetool compatstatus`, and that command's shorter output; role and permission
  statements refused with the schema changes (section 1 item 5); `nodetool upgradesstables` allowed during the upgrade;
  the preflight without the live state of `nodetool` (section 3a), with findings without remedy; its rollback mode
  run only between the drain and the restore (section 4 step 5).


## <a id="brief"></a>The procedure in brief

This section is a short overview for a first reading. The numbered sections below hold every step, check and remedy;
follow them, not this summary, when doing the work.

**What it is.** A rolling, in-place upgrade: one node at a time stops DSE and starts HCD 2.0 on the same data, commit
log, hints and metadata directories, while the other nodes keep serving clients. Until the switch to `UPGRADING`, the
upgraded nodes run in the DSE 6 mode, `storage_compatibility_mode: DSE_6_8` or `DSE_6_9` (the DSE release of the
cluster): they talk to the DSE nodes in DSE's own (pre-4.0) internode dialect and keep their sstables and SAI index
files in formats DSE can read. So any upgraded node can be rolled back to DSE on its own (section 4). When every node
runs HCD 2.0, a rolling restart sets `storage_compatibility_mode: UPGRADING`: the *switch to `UPGRADING`* (section 5).
It is the point of no return: from the first node restarted in `UPGRADING` on, no node goes back to DSE, and a node that
started in `UPGRADING` refuses to start in the DSE 6 mode again. A later rolling restart sets `NONE`, which lifts the
limit of TTLs to 2038 (section 5). Read the limits
of section 0 first: this version is not for production, covers one or more data centers (several validated on DSE 6.9
without internode TLS and with `internode_encryption: dc`, `rack` and `all`) and DSE core only, the latest DSE 6.8 or
6.9 patch release only, and only clusters without encrypted (TDE) tables.

**The phases.**
1. **Prepare the cluster, on DSE** (section 1, with "Security first", appendix B and appendix C). First bring every node
   to the latest DSE 6.8 or 6.9 patch release, with DSE's own procedure (section 1, "Required DSE release"; as of this
   version 6.8.66 or 6.9.26). Then remove what HCD 2.0 does not support (DSE features outside DSE core, `RESTRICT`,
   row-level access controls and scheme permissions, materialized views, the `VECTOR` columns of DSE 6.9), pin the
   drivers to native protocol V4, turn off the NodeSync flag of every replicated table (user tables and DSE's own: HCD
   2.0 has no NodeSync and ignores the flag), and note the DSE release, which gives the value of
   `storage_compatibility_mode` (section 2). If these changes touched `dse.yaml` or `cassandra.yaml`, restart every DSE
   node once, one at a time, so that they take effect (section 1, "Order of work", step 2b; with no such change, no
   restart is needed). With internode TLS on DSE 6.9, turn on DSE's legacy TLS port in that restart (required: without
   it, a node rolled back to DSE can stay unreachable for the other DSE nodes until one of them is restarted; the
   preflight blocks without it; section 1, "Internode TLS on DSE 6.9"). Give `system_auth` replicas in every data center
   (three, or as many as the data center has nodes, recommended; single-node and small development clusters can stay as
   they are), with several data centers on `NetworkTopologyStrategy` with `system_distributed`, `system_traces` and
   DSE's replicated keyspaces, with replicas in every data center, and repair what changed (section 1 item 7).
2. **Run the preflight tool on every DSE node** (section 1, item 0). `dsepreflight` only reads the node's files and
   reports `READY` (exit 0) or blocking findings (exit 1), each a code and one line, whose remedy `PREFLIGHT.md` gives;
   exit 2 means it could not inspect the node. Fix the findings and run it again until every node and the aggregate of
   all the reports, of every data center, are `READY`. Write down the schema version. Then turn the NodeSync service off
   on every node, and run a full repair right before the first node (section 1, items 3 and 6).
3. **Upgrade the nodes one at a time** (section 3). With several data centers, one data center at a time, the seeds last
   in each; a data center with a rolled-back node is finished before the next, and no step is made while a data center
   is down (section 3, "Order across data centers"). For each node: the checks P0 to P9 (section 3a, the preflight again
   among them), with JDK 17 and the unpacked HCD 2.0 put on the node beforehand (section 3, "Staging, before 3a"), then
   the node itself (section 3b): take the clients off, snapshot, drain and stop DSE, start HCD 2.0 on the same data with
   the settings carried from DSE (section 3b step 3, internode TLS and EC2 names included), check it,
   and pass the gate of step 7 before the next node. If a step fails after the drain and HCD 2.0 has not started since,
   DSE is started again (section 3b, "A failure after the drain, before HCD 2.0 starts"). If something goes wrong, stop
   and report to the upgrade owner; a node can be rolled back to DSE (section 4; with internode TLS on DSE 6.9, if DSE's
   legacy TLS port was not turned on as section 1 requires, the rollback may also have to restart the DSE nodes that the
   rolled-back node itself shows `DN` and that its own echo reset does not free, one at a time, the next one only once
   the previous one shows every node `UN`, the rolled-back node shows it `UN` and its client port is open (stop and
   report if that takes more than 10 minutes); and after the last rollback, the one that leaves no node on HCD 2.0,
   every DSE node is restarted that way, with or without internode TLS, before any repair or other operation: section
   4).
4. **Switch to `UPGRADING`** (section 5) once every node runs HCD 2.0 and the checks of F1 pass: one more rolling
   restart with `storage_compatibility_mode: UPGRADING` (F2), then a full repair (F3, one data center after the other);
   no `DROP` until every node has filled the reverse index of the permissions by itself and F3 has run (F4). Nothing
   replaces NodeSync on HCD 2.0: from then on, schedule regular repairs (section 5). Later, once every node runs
   `UPGRADING` and F3 has finished, one more rolling restart with `storage_compatibility_mode: NONE`; until every node
   runs `NONE`, no TTL that expires after 2038 (section 5).

From the preflight (section 1 item 0) until the switch to `UPGRADING`: no schema change, no grant and no role change;
apart from the full repair right before the first node, no topology change (but the assassination of a node lost for
good, section 6) and no repair (section 1 item 5, "Security first" rule 4). Upgraded nodes refuse schema changes, grants
and role changes, topology changes and repair; DSE nodes refuse none of them: a change run through a DSE node is not
prevented (section 0). The whole mixed phase, the switch to `UPGRADING` and its repair must finish within
the smallest `gc_grace_seconds` of the tables that take deletes, counted from the start of that repair (section 1 item
6). Every planned node stop follows "Stopping a node".

The whole procedure:

```mermaid
flowchart TD
    A["Prepare the cluster on DSE (section 1, section 2); system_auth with replicas in every data center (three, or as many as the nodes, recommended), with several data centers the other replicated system keyspaces on NetworkTopologyStrategy, repaired once changed (section 1 item 7)"]
    A --> B["Run dsepreflight on every DSE node of every data center (section 1 item 0)"]
    B --> C{"Every node and the aggregate READY?"}
    C -- no --> D["Fix the findings on DSE"]
    D --> B
    C -- yes --> E["Record the schema version, NodeSync service off, full repair (section 1 items 0, 3, 6)"]
    E --> F["Next node: JDK 17 and HCD 2.0 staged on it (section 3), then checks P0 to P9 (section 3a); with several data centers, the next node of the data center being upgraded, its seeds last, and another data center only once this one is finished (section 3)"]
    F --> P{"P0 to P9 all pass?"}
    I["Stop and report; if the upgrade owner decides so, roll back upgraded nodes (section 4)"]
    P -- "no: do not upgrade this node" --> I
    P -- yes --> G["Upgrade the node (section 3b)"]
    G --> H{"Gate of step 7 passed?"}
    H -- no --> I
    H -- yes --> J{"Every node of every data center on HCD 2.0?"}
    J -- no --> F
    J -- yes --> K{"F1 checks pass? (section 5)"}
    K -- no --> I
    K -- yes --> M["Point of no return: F2, rolling restart in UPGRADING, one data center after the other"]
    M --> L["Every node on HCD 2.0 in UPGRADING"]
    L --> N["F3 repair, one data center after the other; F4 wait for the permissions index"]
    N --> L2["Later: rolling restart in NONE; TTLs past 2038 once every node runs NONE"]
```

One node (section 3b, simplified):

```mermaid
flowchart TD
    A0["Check system.batches (before step 0)"] --> A["disablebinary, wait 15 s, hints to DSE nodes delivered (step 0)"]
    A --> B["Flush, snapshot, save the DSE configuration (step 1)"]
    B --> C["Remaining hints delivered, drain and stop DSE (step 2)"]
    C --> D1["Block DSE on this node, create the unit of HCD 2.0 (step 3)"]
    D1 --> D2["Configure: the DSE 6 mode (DSE_6_8 or DSE_6_9), DSE's directories, the settings to carry (step 3)"]
    D2 --> E["Start HCD 2.0 (step 4)"]
    C -. "after the drain, HCD 2.0 not started since" .-> W["Start DSE again; upgrade the node again<br/>from the staging (section 3), then 3a;<br/>the way back: section 3b"]
    D1 -. "after the drain, HCD 2.0 not started since" .-> W
    D2 -. "after the drain, HCD 2.0 not started since" .-> W
    E --> E2["Check the logs, nodetool status, compatstatus, here and on DSE nodes (steps 4 to 6b)"]
    E2 --> F{"Gate of step 7 passed?"}
    F -- yes --> G["Wait at least one minute, then the next node"]
    F -- no --> H["Stop and report to the upgrade owner"]
    H --> I["If decided: roll back to DSE from the snapshot (section 4)"]
```

The cluster over time:

```mermaid
flowchart LR
    S1["All nodes on DSE: preparation (section 1)"] --> S2["Mixed: DSE and HCD 2.0 in the DSE 6 mode; with several data centers, one data center partly upgraded at a time"]
    S2 --> S3["All nodes on HCD 2.0 in the DSE 6 mode"]
    S3 -->|"switch to UPGRADING (section 5): point of no return"| S4["Switch to UPGRADING in progress: some nodes in UPGRADING"]
    S4 --> S5["All nodes on HCD 2.0 in UPGRADING"]
    S5 -->|"switch to NONE (section 5)"| S6["All nodes on HCD 2.0 in NONE"]
    S2 -.->|"rollback of a node (section 4)"| S2
    S2 -.->|"rollback of the last upgraded node (section 4, section 0)"| S1
    S3 -.->|"rollback of a node (section 4)"| S2
```

| State | Allowed | Not allowed |
|---|---|---|
| All nodes on DSE | the changes of section 1 in its order of work: schema and access-control changes before item 0, the full repair right before the first node | after item 0, any schema, access-control, role or topology change |
| Mixed, or all nodes on HCD 2.0 in the DSE 6 mode | rolling back any upgraded node (section 4; with every seed on HCD 2.0: not validated, section 3 "Seeds") | schema, topology, access-control and role changes, repair; DDL through a DSE node is not prevented, so make sure nobody runs it |
| Switch to `UPGRADING` started, and after it | schema changes (`DROP` only after F4), topology operations and grants again once every node runs in `UPGRADING`; F3 within the deadline of section 1 item 6; later, the switch to `NONE` | going back to DSE or to the DSE 6 mode; a TTL that expires after 2038, and a bulk load of data that does, until every node runs `NONE` |

## <a id="use"></a>How to use this runbook

* Every procedure is written for an operator working by hand on each node. Each step says what to do, how to check it
  worked, and what to do otherwise. On any deviation that a step does not cover: stop, keep the cluster as it is and
  report to the upgrade owner.
* Read, before planning: "The procedure in brief" (an overview), "Security first", "Stopping a node", section 0
  (known limitations), appendix B (the DSE features to remove) and appendix C (drivers). Appendix A lists every error
  and refusal text with its cause and remedy.
* Order of work: section 1 once, before the first node (its own order is at its top); then, for each node, section 3a
  (preflight) and section 3b (the node), with the check of section 2 (the SAI on-disk version, nothing to set) after
  the node's first flush; after the last node, section 5 (the switch to `UPGRADING`, later to `NONE`). Section 4 rolls
  one node back to DSE at any time before the switch to `UPGRADING`. Section 6 is troubleshooting.
* Section numbers, items, steps and P/T/F checks are stable. HCD 2.0's refusals carry no remedy: appendix A gives what
  to do for each. The preflight tool (`dsepreflight`) prints a code and one line per finding: `PREFLIGHT.md` gives the
  remedy of each code and the sections that cover it.
* Commands are for a package install of DSE (`/etc/dse`, `systemctl … dse`) and an HCD 2.0 tarball install; adapt the
  paths for a tarball install of DSE. HCD 2.0 logs in UTC. Keep every command output that a step asks to save.
* This reference gives the rationale, the edge cases and what was validated; the operator runbook, `RUNBOOK.md`, holds
  the steps alone.

Words used below: *DSE node* = a node still running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0 in the DSE 6
mode (`storage_compatibility_mode: DSE_6_8` or `DSE_6_9`); *mixed phase* = from the first node upgraded until the last
node restarts with `storage_compatibility_mode: UPGRADING` (the *switch to `UPGRADING`*); *the upgrade owner* = the
person who decides for the upgrade and to whom deviations are reported.

## <a id="security"></a>Security first: DSE access controls this software does not enforce, and internode TLS

This is the content of [SECURITY.md](SECURITY.md), which holds the same rules with their sources and open items.

DataStax Enterprise stores access controls that HCD 2.0 does not understand. Anything that *restricts* access in DSE
and is silently ignored here would **grant access after the upgrade**, so the upgrade fails fast on them:

1. **Refused (remove them on DSE before the first node):**
   * `RESTRICT` entries (`system_auth.role_permissions.restricted`): run `UNRESTRICT` for each.
   * Row-level access control: tables with the `DSE_RLACA` extension (`RESTRICT ROWS ON <ks>.<table> USING <column>`)
     and `rows/…` grants: run `UNRESTRICT ROWS ON <ks>.<table>` on each such table and `REVOKE` the row-level grants
     (an upgraded node refuses them whether or not `allow_row_level_security` is on), then set
     `authorization_options.allow_row_level_security: false` in `dse.yaml` (the preflight blocks while it is true).
   * `authentication_options.scheme_permissions: true` in `dse.yaml` (with authentication enabled): give the roles
     that must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`),
     then set `scheme_permissions: false`.

   The preflight tool blocks on all three (`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`). An upgraded node
   refuses to start on the first two (it does not read `dse.yaml`; a `dse.yaml` change needs a restart of each DSE
   node, section 1 "Order of work"): appendix A, "DSE access controls". The override
   `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true` drops them knowingly, logged at WARN at
   every start where it drops something (`Dropping DSE access controls this software does not enforce
   (cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): [<what>]`); use it only on the upgrade owner's
   decision.
2. **Dropped, removing access (fail closed; the node starts and warns, the preflight warns):** `AUTHORIZE FOR`
   delegations; `UPDATE` or `TRUNCATE` granted alone (the pair `UPDATE` + `TRUNCATE`, which is how DSE 6.8 and 6.9 store
   the permissions of a table's creator and a `GRANT ALL` on a table or a keyspace, is read as `MODIFY`; DSE's `GRANT
   MODIFY` stores `MODIFY` itself, read as is); proxy login and proxy execution (`PROXY.LOGIN`, `PROXY.EXECUTE`:
   applications that use them must log in as the role they need before the upgrade; the node warns once per permission
   name, `Ignoring the unknown permission 'PROXY.LOGIN' granted to role '<role>' on '<resource>' in
   system_auth.role_permissions; grant an equivalent if one exists (logged once per permission name)`, and the same for
   `PROXY.EXECUTE`); other DSE-only permissions and resources. Grants and role changes are refused in the DSE 6 mode
   (item 4); with the `allow_ddl` override, a `GRANT` on a table or keyspace leaves out the permissions DSE does not
   have (`UNMASK`, `SELECT_MASKED`), with the client warning `<permissions> not granted to role '<role>' on <resource>:
   storage_compatibility_mode <mode> writes only the permissions DSE has`, writes only the permissions the role does not
   hold yet (DSE's pair `UPDATE` + `TRUNCATE` counting as `MODIFY`), and an upgraded node's `REVOKE MODIFY` or `REVOKE
   ALL` also removes `UPDATE` and `TRUNCATE`, together or alone (`SECURITY.md` section 2).
3. **DSE authentication:** only the internal scheme is supported. LDAP and Kerberos schemes and
   `role_management_options.mode: ldap` block the upgrade; with the internal scheme the classes change to
   `PasswordAuthenticator`, `CassandraRoleManager` and `CassandraAuthorizer` (section 3b step 3).
4. **From the preflight to the end of the upgrade, run no `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`, `RESTRICT ROWS`
   or `UNRESTRICT ROWS` and no role change on any node.** An upgraded node checks the DSE access controls once, at its
   start, in the schema and in this node's own replica of `system_auth.role_permissions`; the preflight, run on every
   DSE node, covers the other replicas. A change made after the preflight is seen by neither: a `RESTRICT` made then on
   a DSE node would be ignored by the upgraded nodes. Upgraded nodes refuse `GRANT`, `REVOKE` and the role statements
   with the schema changes (`storage_compatibility_mode <mode> refuses role or permission change: it is not available
   while the upgrade from DSE is in progress`, lifted only by `-Dcassandra.storage_compatibility_mode.allow_ddl=true`);
   DSE nodes do not refuse them.
5. While DSE and upgraded nodes coexist, each node enforces its own rules: a request may be allowed by one coordinator
   and refused by another (an application that logs in by proxy, for example).
6. Internode TLS: in the DSE 6 mode an upgraded node never retries in plain text a connection its configuration encrypts
   to a DSE node or a node of unknown version, so TLS must work towards every DSE node it encrypts to (section 1,
   "Internode TLS: no plain-text retry towards DSE nodes"; `SECURITY.md` section 4).

## <a id="stop"></a>Stopping a node

Whenever one node stops or restarts while the others keep serving clients, in this procedure (the upgrade, a rollback,
the switch to `UPGRADING`, the restarts of section 1 item 1b, a rolling restart) and at any later restart:
1. `nodetool disablebinary`.
2. Once it has returned, wait 15 s. If you give up the stop here, run `nodetool enablebinary`.
3. `nodetool drain`; check that it succeeded (it exits 0 and `system.log` shows `DRAINED`); stop the node.

Sections 3b and 4 have more steps between the wait and the drain; there the 15 s are also longer than
`hints_flush_period` (10 s). When the whole cluster stops, the clients have no other node to move to and the wait is
useless: drain each node and stop it.

*Why, and what clients see.* On HCD 2.0, `disablebinary` closes the client port as a drain does: the requests in flight
get up to `native_transport_timeout` (12 s by default) to finish, which `disablebinary` waits for before it returns, and
a request that arrives while the port closes is answered `Server is shutting down` (Overloaded, code 1001) without being
run. A DSE 6.9.26 node restarted this way under client load had no refused and no failed request (DSE's handling of
`disablebinary` inferred from that, not read). Taking the traffic off first does not avoid that error, it moves it from
the drain to `disablebinary`. What the wait gives: for its length the node no longer coordinates client requests but is
still a live replica and gossip member (on HCD 2.0 a drain closes the client port and stops gossip right after), so the
clients' moves to other nodes do not coincide with the node going down for its peers; at a validated switch to `HCD_1`
of the earlier procedure (three HCD 2.0 drains, in a cluster upgraded from DSE 6.9.26, under client load) no request was
refused and none failed. At `disablebinary` the peers do not tell the drivers that the node is down (a drain does): the
drivers notice their closed connections. The refused statement was not run, so retrying it on another node is safe even
when it is not idempotent. The Python driver 3.29 (checked; earlier 3.x not checked) with its default `RetryPolicy`
retries it on the next host of the query plan; the Java driver 4.x (checked on 4.17) with its `DefaultRetryPolicy` only
for statements marked idempotent (`basic.request.default-idempotence` is false by default); other drivers (Java driver
3.x, the DSE drivers) were not checked (appendix C). With no other host in the query plan (one contact point, a
whitelist, a statement sent to that host), the application gets the error. With the HCD 2.0 nodes of a two-data-center
cluster drained and restarted this way one at a time under client load, one read was refused at `disablebinary` as
described above, and at one drain one `EACH_QUORUM` read coordinated by another HCD 2.0 node, most likely sent during
the drain, timed out just after it (`ReadTimeout`, 3 of the 4 responses; its cause was not traced). A replica that
drains can still let a request already sent to it time out (most likely what happened there). A timed-out request,
unlike a refused one, may have run, so retrying it is safe only for an idempotent statement.

## <a id="s0"></a>0. Known limitations

* **Not for production; one or more data centers.** This version is for review by the upgrade owner's team and must not
  be used on a production cluster. Validated: one data center with three racks of one node each, on DSE 6.8.65 and DSE
  6.9.26; two data centers of three nodes, each with a rack of two nodes and a rack of one, on DSE 6.9.26, without
  internode TLS, with `internode_encryption: dc` (the rollback's Paxos steps on two data centers included, section 4
  steps 5 and 6), and with `rack` and `all` through the upgrade of the data center upgraded second, the last node with
  DSE's legacy TLS port on, and the switch to `UPGRADING`; reads and writes at `ONE`, `QUORUM`, `ALL`, `LOCAL_QUORUM`
  and `EACH_QUORUM`, LWTs, counters and batches across the two data centers, with one product in each and with a data
  center running both. On DSE 6.8.65 the same ran as development runs only (header). Several data centers on DSE 6.8
  stay unvalidated (DSE 6.9 is the target release); the procedure is the same. `system_auth` must have replicas in every
  data center (three, or as many as the nodes, recommended; single-node and small development clusters as they are),
  and, with several data centers, `system_auth`, `system_distributed`, `system_traces` and DSE's replicated keyspaces
  must be on `NetworkTopologyStrategy` with replicas in every data center, and what changed repaired, before the
  preflight (section 1 item 7). With several data centers the upgrade goes one data center at a time, the seeds last in
  each, a data center with a rolled-back node is finished before any other node is upgraded, and no upgrade step is made
  while a data center is down (section 3, "Order across data centers"). Not validated with several data centers (the
  header lists every item): a rollback with `rack` or `all` between data centers, section 1 item 7 on a cluster that
  already holds roles and data, replica placement on keyspaces of replication factor 1 and 2, a DSE node started or
  rolled back while every seed it lists runs HCD 2.0, `prefer_local`, `Ec2MultiRegionSnitch`, and scale. Validation at
  scale (the validated clusters have three and six nodes; production clusters have tens to hundreds) is out of scope of
  this version. Racks of more than one node have not exercised the rack rule in a validated run (with three racks of one
  node a rack-aware placement takes the same replicas as `SimpleStrategy`; with three replicas in a data center of three
  nodes every node holds every key); in-JVM tests exercise it, with HCD 1.2 standing in for DSE, on two replicas per
  data center in racks of two nodes and of one, and also cover replication factor 2 on `SimpleStrategy` and replication
  factor 1 in a data center. Passages that apply only with several data centers and were not validated are marked
  *(several data centers: not validated)*.

* **Only DSE core.** DSE Search, Graph, Analytics, DSEFS/CFS and Advanced Replication are not supported by HCD 2.0 and
  never will be: appendix B lists what must be removed or disabled on DSE before the upgrade.

* **No materialized views.** The in-place upgrade from DSE does not support them: section 1 item 2 drops every view on
  DSE; the base tables keep their data. The preflight tool blocks on them (`MATERIALIZED_VIEW`), an upgraded node
  refuses to start while its schema holds one (appendix A.4), and the DSE modes refuse `CREATE MATERIALIZED VIEW`, even
  with `allow_ddl` (appendix A.7). A view created on DSE in the mixed phase, against section 1 item 5, is caught by the
  preflight run before the next node (section 3a, P0). Updates of a dropped view still in DSE's commit log, hints files
  or batchlog are skipped as those of an unknown table (expected: no repair).

* **No vector search.** ANN workloads and tables with `VECTOR` columns, which only DSE 6.9 has among the supported
  releases, are not supported by the in-place upgrade from DSE 6.9 to HCD 2.0: no step of this procedure upgrades them.
  Before section 1 item 0, remove those columns or tables, or move that data by other means (appendix B). The preflight
  tool blocks on every table with a vector column, at any depth of its type (a collection, a tuple, a field of a user
  type), and names the indexes on those columns (`VECTOR_COLUMN` in [PREFLIGHT.md](PREFLIGHT.md)).

* **Only the latest DSE 6.8 or 6.9 patch release.** The cluster must run the latest DSE 6.8 or 6.9 patch release at
  the time of the upgrade: as of this version DSE 6.8.66 or DSE 6.9.26 (section 1, "Required DSE release"). The
  procedure was validated on DSE 6.8.65 and 6.9.26 (header). Older releases are out of scope. In particular DSE 6.8
  before 6.8.65 and 6.9 before 6.9.23 have no persistent hint window: a DSE node never stops writing hints for an
  upgraded node that is up and keeps them all until it is itself upgraded, so its hints directory can grow for the
  whole mixed phase. The preflight tool does not check the patch release; the operator does (`dse -v`).

* **Encrypted (TDE) tables are out of scope of this version.** The upgrade of a cluster with TDE was not tested. This
  procedure applies only to clusters without encrypted tables, with `transparent_data_encryption_options` disabled and
  with `system_info_encryption` disabled in `dse.yaml` (with it DSE also encrypts the tables `system.batches`,
  `system.paxos`, `system_backups.backup_stores` and `system_backups.backup_configurations`, its commit log, saved
  caches and hints files: section 1, "Required DSE release"); the preflight tool blocks on all three (`TDE_TABLE`,
  `TDE_COMMITLOG`). Check on a DSE node that no table uses the `Encryptor` compression class, or any class whose name
  contains `Encrypt` (`SELECT keyspace_name, table_name, compression FROM system_schema.tables;`). **In particular, a
  DSE cluster that uses a KMIP key provider for TDE is out of scope of this version**: HCD 2.0 has no KMIP
  key provider. The checks above find every encrypted table, whatever its key provider.

* **Internode TLS and compression.** The validated runs used `internode_compression: dc` (the default of both products;
  HCD 2.0 compresses nothing inside one data center with it; DSE asks for LZ4 across data centers and for none within
  one) or `all` on every node. Internode TLS (`server_encryption_options`, any `internode_encryption` but `none`) is
  **validated in one data center** with one or two nodes upgraded (header): on DSE 6.9.26 with `all`, `rack` and `dc`;
  with `rack` and DSE's `enable_legacy_ssl_storage_port: true` together with HCD 2.0's `legacy_ssl_storage_port_enabled:
  false` (the combination required below), one node upgraded; with `rack` and two upgraded nodes, without DSE's legacy
  TLS port; on DSE 6.8.65 with `all`, one node upgraded. It is **validated between two data centers with `dc`** (DSE
  6.9.26, one data center on DSE throughout: the other data center's first two nodes upgraded and a rollback with the
  combination required below; then, with DSE's legacy TLS port turned off, a rollback without it, with T0 to T3, and
  that data center's last node upgraded with the port still off, not the required setting), and **with `rack`** (DSE
  6.9.26, two racks in each data center, with the combination required below: one data center upgraded, then two of the
  other data center's three nodes, then its last node with DSE's legacy TLS port still on, then the switch to
  `UPGRADING`; the upgraded nodes' own connections across racks and data centers encrypted; the DSE nodes' connections
  to the upgraded nodes from another rack encrypted too, on `storage_port` as well as on `ssl_storage_port`), and **with
  `all`** (DSE 6.9.26, the same topology and upgrade steps, with the combination required below: every connection across
  data centers and within them encrypted; the DSE nodes' connections to the upgraded nodes on `storage_port` as well as
  on `ssl_storage_port`). Not validated: a rollback with `rack` or `all` between data centers; `rack` on DSE 6.8, and
  `dc` and a rollback with TLS on DSE 6.8 beyond a development run on two data centers (`dc` and `all`). Turning
  internode TLS on, or changing `internode_encryption`, is DSE's own procedure, finished before section 1 item 0 (on DSE
  6.8 a node switched to `all` alone does not join the others, so it cannot be done one node at a time). The
  configuration:
  * Every DSE node of the required releases (section 1, "Required DSE release") encrypting a connection to an upgraded
    node dials its `ssl_storage_port`: DSE 6.8 always uses that port for TLS (6.8.66 inferred, not validated), and DSE
    6.9.26, like every 6.9 release from 6.9.7, uses it for every peer whose stored messaging version is below that of
    DSE 6.9.7 (once it has stored one, from a handshake or from gossip), which an upgraded node always is, whatever
    DSE's `enable_legacy_ssl_storage_port`. In the DSE 6 mode an upgraded node with internode encryption on
    therefore listens with TLS on `ssl_storage_port` as well as on `storage_port`, even with
    `legacy_ssl_storage_port_enabled: false` (unless the two ports are equal: then `storage_port` is the port DSE
    dials). The DSE nodes connect to the upgraded node's `ssl_storage_port`.
  * An upgraded node dials each DSE node with TLS on the port its release listens on, as DSE 6.9.7+ does with its own
    peers: `ssl_storage_port` for DSE 6.8, `storage_port` for DSE 6.9.26 (the build decides by release: below 6.9.7 the
    first, from 6.9.7 the second). It reads the DSE version from the node's gossip, or from the release stored for it
    before the first gossip exchange. DSE 6.9.26 accepts TLS on `storage_port` with `all` and `rack`; `dc` encrypts
    nothing in one data center (plain text on `storage_port` both ways). With several data centers, `dc` encrypts the
    connections between data centers only: the DSE nodes of one data center connect to the upgraded nodes of the other
    with TLS on their `ssl_storage_port`, and the DSE nodes of the upgraded nodes' own data center connect to them in
    plain on `storage_port`.
  * So, for both required releases: on HCD 2.0, carry the keys of DSE's `server_encryption_options` and its
    `ssl_storage_port` and keep `legacy_ssl_storage_port_enabled: false` (section 3b step 3). On DSE 6.9, set
    `enable_legacy_ssl_storage_port: true` on every DSE node before the first upgrade: **required**, because of the
    rollback, although the upgrade itself works without it (section 1, "Internode TLS on DSE 6.9"); on DSE 6.8 nothing
    changes. The mixed phase was validated with it and HCD 2.0's `legacy_ssl_storage_port_enabled: true`, and with
    HCD 2.0's `false`, through a rollback. Every node, DSE and upgraded, must use the same `ssl_storage_port` (a node
    that dials a peer's `ssl_storage_port`, as the two items above say, dials the port number its own
    `ssl_storage_port` sets) and the same `storage_port`, with or without TLS (section 3b step 3), and every DSE node
    the same `internode_encryption`, in every data center. The preflight reports `INTERNODE_TLS` with these settings: a
    warning, or a blocking finding on DSE 6.9.7 and later when DSE's `enable_legacy_ssl_storage_port` is not set to a
    value DSE reads as true (section 1). After the switch to `UPGRADING` the upgraded nodes talk on `storage_port` only
    (with `rack` across two data centers every node then listened on `storage_port` only, and every outbound connection
    was encrypted except those to the node of its rack and data center and to itself; a message addressed to the node
    itself goes over a connection to its own address, which `rack` leaves plain, as for its own rack, and which never
    leaves the host; with `all`, every outbound connection of every node was encrypted, the one to itself included).
  * **A rollback with TLS on DSE 6.9** without DSE's legacy TLS port (the setting section 1 requires was not applied,
    for example on a cluster where internode encryption was turned on later without it, or where the step was skipped):
    the restored DSE node listens on `storage_port` only, while the other DSE nodes dialed it on `ssl_storage_port`, the
    port it listened on while it ran HCD 2.0. They can go on dialing that port and see it `DN` until one of them is
    restarted (then the other recovered by itself about two minutes later); every request it coordinates fails
    meanwhile. This happened on DSE 6.9.26 with `rack` when it was the only upgraded node. With another node still
    upgraded, the other DSE node saw it `UN` about 30 s after the rollback, without a restart (one run; why the runs
    differ is inferred: section 6). With two data centers and `dc` (without that port, another node still upgraded),
    every other node showed the rolled-back node `DN` until it had joined (its own `NORMAL`), and all but one showed it
    `UN` seconds after that, by themselves; one DSE node of the other data center, the first the rolled-back node dialed
    at its start, stayed `DN` until it was restarted. Section 4 ("With internode TLS on DSE 6.9") takes its clients off
    and restarts, one at a time, the DSE nodes that the rolled-back node itself shows `DN` and that still show it `DN`
    at their turn, each behind a gate of two views and its client port; section 6 describes the symptom. With DSE's
    legacy TLS port, every node saw the rolled-back node `UN` within half a minute of the rollback; but in one run DSE
    then refused NodeSync and repairs failed between one DSE node and the rolled-back node until every DSE node was
    restarted; the same state was later seen without internode TLS. So after the last rollback (no node left on HCD 2.0)
    section 4 restarts every DSE node, with or without internode TLS, before any repair or other operation ("After the
    last rollback"). DSE 6.8 always listens with TLS on `ssl_storage_port`, so a rolled-back DSE 6.8 node is expected to
    be reachable (not validated).

  `internode_compression: dc` between data centers ran without internode TLS and with it (`internode_encryption: dc`,
  `rack` and `all` on DSE 6.9.26; `dc` and `all` in a development run on DSE 6.8.65), with no failed request; its bytes
  were not checked (DSE asks for LZ4 across data centers and for none within one; the first messages, DSE's and HCD
  2.0's, have the compression bit set across data centers only). Internode TLS between data centers is validated on
  DSE 6.9.26 with `dc`, `rack` and `all`.

* **Serial reads under contention fail with a write timeout, not a read timeout.** HCD is converging to Apache
  Cassandra 5 and then trunk, so HCD 2.0 keeps the upstream behaviour and does not mimic DSE. Under Paxos v1
  (`paxos_variant: v1`, required in the DSE 6 mode) contention, a `SERIAL` or `LOCAL_SERIAL` read coordinated by an
  upgraded node can fail with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on V5,
  where a DSE coordinator answered `ReadTimeout`: the read's Paxos round got its proposal accepted by some replicas but
  fewer than a quorum, and the coordinator reports an unknown result (a few in a hundred serial reads under contention
  in the validated runs, in one and in two data centers). In every case the client gets an error and no data. The
  drivers' default retry policies rethrow both; an application that handles a `ReadTimeout` of a serial read (by
  retrying the read, for example) must handle this `WriteTimeout` the same way. It stays after the switch to `UPGRADING`
  while `paxos_variant` is `v1`; no change of this software converts it.

* **A schema change run through a DSE node during the mixed phase is not prevented, and nothing reports it
  automatically.** Upgraded nodes refuse DDL, but DSE cannot be changed: a schema statement (`CREATE`, `ALTER` or `DROP`
  of a keyspace, table, type, index, view or function) run through a DSE node is applied by the DSE nodes and changes
  DSE's schema version. The nodes already upgraded do not take it (their schema is frozen against DSE); a node upgraded,
  or rolled back and upgraded again, after it starts from DSE's new schema, and the upgraded nodes then exchange it
  among themselves (not tested). Observed for a `CREATE TABLE` with one upgraded node: reads and writes of the new table
  fail through an upgraded coordinator (`table <keyspace>.<table> does not exist`) and, through DSE, at `ALL`
  (`ReadFailure`/`WriteFailure`). Derived, not tested: at `QUORUM` they fail whenever DSE needs an upgraded replica;
  writes that succeed store nothing on upgraded replicas and, by the Apache Cassandra 3.0 rule (not checked on DSE),
  leave no hint for them, so only the repair after the switch to `UPGRADING` brings them; a batch that writes the new
  table and other tables of the same keyspace with the same partition key fails on upgraded replicas for all of them
  (inferred, not tested). The effects of `ALTER` and `DROP` are only partly known and not tested. A custom index of a
  class HCD 2.0 cannot load (SASI among them) created that way is reported by the next node's preflight (P0,
  `UNLOADABLE_CLASS`) when it ran after the creation; otherwise that node refuses to start in the DSE 6 mode, after it
  has written its first files, and is rolled back (appendix A.4); a materialized view created that way the same, with
  `MATERIALIZED_VIEW`. Signs to watch: a `schema push (ignored)` line in `nodetool compatstatus` on an upgraded node (it
  appears with the first ignored push; the count covers only the time since the node's last start), the WARN `Ignoring
  the schema pushes of peers not at this node's messaging version (first: <peer>): in the DSE modes a DSE node's schema
  change does not reach this node`, and P9 (section 3a), which compares DSE's
  schema version with the one recorded before the first node (section 1 item 0). The only protection is the rule of
  section 1 item 5. If it happens: upgrade no further node (the next upgrade would spread DSE's new schema to the
  upgraded nodes; expected, not tested) and report it to the upgrade owner. Rolling back every upgraded node (section 4;
  the restart of every DSE node after the last rollback comes before the repair), then a repair on DSE, is the known way
  back to one schema; it has not been tested after a schema change on DSE, and it must finish within the smallest
  `gc_grace_seconds` of the tables that take deletes, counted from the start of the repair before the first node
  (section 1 item 6; repair is refused during the mixed phase). Run that repair on DSE with the NodeSync flags still off
  (section 1 item 6 says when to put them back): DSE's repair skips every table whose flag is on. Then start again from
  section 1 item 0 (new preflight reports, a new recorded schema version).
* **Frozen UDT values written before an `ALTER TYPE ... ADD`: digest mismatches.** In the DSE 6 modes, as on DSE, a
  frozen UDT value written before an `ALTER TYPE ... ADD` and still in an sstable written before that ALTER digests
  differently on replicas that read it from that sstable and on coordinators that receive it from another replica, so
  reads above ONE through a coordinator that is not a replica (or whose own read is the digest read) see a digest
  mismatch and a second read round on every such read. Read repair does not clear it, because the values are equal.
  It ends when those sstables are rewritten: run `nodetool upgradesstables -a` (or let compaction rewrite them) on
  tables whose frozen UDT types were altered.

## <a id="s1"></a>1. Before the first node

<a id="s1-release"></a>**Required DSE release.** Every node must run the latest DSE 6.8 or 6.9 patch release at the time
of the upgrade: as of this version of the runbook, **DSE 6.8.66 or DSE 6.9.26** (the newest 6.8 and 6.9 releases as of
this version; check DataStax's release notes for a newer patch release). The procedure is validated on DSE 6.8.65 and
6.9.26 (header); one test of section 4 also ran on DSE 6.9.27, a later patch release ("After the last rollback"). The
preflight does not check the patch release: it accepts every DSE 6.8 and 6.9 release with the note `DSE_RELEASE` (`DSE
<version> is accepted`), which is no check of this requirement. If the cluster runs an older release, first upgrade DSE
to that release with DSE's own procedure, and finish it (every node on the same release, `dse -v`) before anything
below. These releases have DSE's persistent hint window, which section 3b ("Expected load") and section 4 ("Time limit")
rely on; leave `hint_window_persistent_enabled` unset or `true` in DSE's `cassandra.yaml` (if it is set to `false`,
remove the line with the changes of step 2b of the order of work). Leave `hints_compression` unset in DSE's
`cassandra.yaml` too. When it names a compressor, DSE writes its hints files compressed, and HCD 2.0 does not dispatch a
compressed DSE hints file: it leaves the file in place with the WARN `Left DSE 6 hints file <path> in place, it cannot
be dispatched: <reason>` (appendix A.10), the same way at every start, and P7 fails while the file is there. Check on
every node that `grep -nE '^\s*hints_compression:' /etc/dse/cassandra/cassandra.yaml` prints nothing. If it prints a
line, remove the key and the indented lines below it (the compressor's `class_name` and `parameters`) with the changes
of step 2b, and on that node, as root, run `touch /root/hints-uncompressed-since` between DSE's stop and its start of
step 2b. A hints file records its compression in its own header and keeps it: DSE writes the files it opens after that
restart uncompressed, and reads and delivers those written before as usual. Those older files must all be delivered
before the first upgrade: they are for DSE nodes then, but a file still there when its target node is upgraded becomes a
file for an upgraded node, which the DSE node holding it keeps until that node is itself upgraded (section 3b, "Expected
load"), and section 3b step 0 leaves it for HCD 2.0, which cannot dispatch it. So before item 0, on each node where the
key was removed, with every node up, wait until `find <hints_dir> -name '*-v*.hints' ! -name '*-Statistics.hints' !
-newer /root/hints-uncompressed-since` prints nothing (no DSE hints file older than the restart is left), then remove
the marker (`rm /root/hints-uncompressed-since`); a file that stays, with every node up, is reported to the upgrade
owner. Every hints file DSE writes after the restart is uncompressed. Do not set `hints_compression` again on DSE during
the upgrade. DSE also encrypts its hints files while `dse.yaml` sets `enabled: true` under `system_info_encryption`, and
not through `transparent_data_encryption_options`: it then writes them through an encrypting compressor, which the
file's header records as its compression, and reads them back with the key the header names, from DSE's key provider
(read in the code of DSE 6.8.65 and 6.9.26 and seen in a test run of both, later patch releases taken to do the same; an
earlier, less certain reading of DSE's code had named transparent data encryption for the hints). The same setting
encrypts the tables `system.batches`, `system.paxos`, `system_backups.backup_configurations` and
`system_backups.backup_stores` (their compression becomes `EncryptingLZ4Compressor`; no other table changes), the commit
log (through the same compressor) and the saved caches (DSE's start logs `Saved cache encryption configured`; no saved
cache file was inspected); `transparent_data_encryption_options` encrypts only the commit log, the hints header staying
`{}`. DSE applies the setting only at its start: turned off, it keeps writing the same encrypted hints file and
encrypted commit log segments until it restarts; after the restart the new hints files and segments are plain, and the
schema of the four tables is back to `LZ4Compressor`, set by DSE itself (so these tables are not altered by hand), but
their sstables stay encrypted until they are rewritten. Section 0 rules the setting out: set `enabled: false` under
`system_info_encryption` with the same restart of step 2b, on every node, with DSE's whole `system_key_directory` still
in place, its `system/system_table_keytab` included (the restart replays the older commit log segments); then, once DSE
runs with it off on every node, run `nodetool upgradesstables -a system batches paxos` and `nodetool upgradesstables -a
system_backups` on every node (section 0, appendix B), and wait for the older hints files in the same way, with that
directory still in place, since DSE needs it to read the older sstables and to deliver the older files. The table key
DSE encrypts with is `system/system_table_keytab`, which DSE writes next to `system_key` at its first start with the
setting: a start without it writes a new one with no WARN or ERROR, and the older encrypted hints files then fail
(`Failed to dispatch hints file <file>: file is corrupted`, caused by `javax.crypto.BadPaddingException`) and, with
`disk_failure_policy: stop` (DSE's default), the node stops its native transport and gossip; with only `system_key` put
back and the new keytab left, the next start exits (`Exiting forcefully due to file system exception on startup, disk
failure policy "stop"`); with the original keytab back, DSE delivered the file (seen on DSE 6.8.65; the key's absence
was not tried on DSE 6.9.26, and no encrypted sstable or segment was read without it). *(The order, confirmed by a test
run of DSE 6.8.65 and 6.9.26: the setting applied only at a start; the restart making the new hints files and segments
plain and leaving the sstables encrypted; the two commands rewriting them; the older encrypted files delivered with the
directory in place, and not without it. Not run: the replay of encrypted commit log segments at the restart, both
restarts following a drain; the rewrite once every node runs with the setting off, which ran with a node down; a rewrite
before the restart.)* The preflight blocks with `TDE_TABLE` while `dse.yaml` enables `system_info_encryption`, naming
the four tables in that finding only, and, with the setting off, while the schema still records those four tables
encrypted (DSE not restarted since, or `system_schema` not flushed since); and with `HINTS_COMPRESSION` while DSE's
`cassandra.yaml` sets `hints_compression` and while a DSE hints file on the node records parameters in its header,
compressed or encrypted, so a run after the restart shows whether the older files are gone. `PREFLIGHT.md` gives the
remedy of each, in the order above (the restart, then the rewrite, never an `ALTER TABLE`). With the setting off, the
tool checks the rewrite: `TDE_TABLE` blocks while a live sstable of one of the four tables has a `CompressionInfo.db`
that names an encrypting compressor or cannot be read (`sstables of the tables system_info_encryption encrypts, still
encrypted or with a CompressionInfo.db that cannot be read, while the setting is off in dse.yaml: …`). A DSE hints file
whose header it cannot read is the warning `HINTS_UNREADABLE` (`DSE hints files whose header cannot be read: …`; run the
tool again: DSE may have been writing it; a file that stays unreadable is reported, as HCD 2.0 cannot dispatch a damaged
file either). *(`hints_compression`: not validated, DSE was not run with the setting, the preflight's check of it unit
tests only. With `system_info_encryption` on, the preflight's `TDE_TABLE` and `HINTS_COMPRESSION` fired on DSE 6.8.65
and 6.9.26 on the encrypted hints files and tables, and with `transparent_data_encryption_options` `TDE_COMMITLOG`, the
screen report and the JSON holding no key or password, with earlier texts of the findings.)* No tool checks the patch
release: check `dse -v` on every node.

<a id="s1-build"></a>**Build requirement.** Use the HCD 2.0 release that contains the whole DSE 6 compatibility work,
including its sync with the `main` code line, run on JDK 17 (header, "Build required"; the required build below): every
text, check, override and `nodetool compatstatus` line that this runbook quotes comes from it.

A quick check of a tarball: the output of `tools/bin/dsepreflight --help` lists `--paxos-rollback` and
`--rollback-check`. This does not identify the release. Every node report of
the required build has the note `DSE_RELEASE` `DSE <version> is accepted`. On a started upgraded node with internode
encryption (with `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other than `storage_port`), its log
shows the extra TLS socket: `DSE compatibility mode: also listening with TLS only on <address> (ssl_storage_port) for
DSE nodes` (section 3b step 4). The preflight reads DSE's `cassandra.yaml` only, while DSE honours a
`-Dcassandra.storage_port` or `-Dcassandra.ssl_storage_port` of its JVM options over it: with internode encryption,
check by hand that the command line of the running DSE process has neither, or that each gives the port of the node's
`cassandra.yaml` (appendix A.11, check by hand (1); `PREFLIGHT.md`, `INTERNODE_TLS` and `MIXED_STORAGE_PORTS`).

<a id="s1-tls69"></a>**Internode TLS on DSE 6.9: DSE's legacy TLS port** (required). With internode TLS (DSE's
`server_encryption_options.internode_encryption` other than `none`) on DSE 6.9 (6.9.26, the required release, like
every 6.9 release from 6.9.7), set on every DSE node, in DSE's `cassandra.yaml` under `server_encryption_options`:
```
server_encryption_options:
    # the other keys of the block unchanged
    enable_legacy_ssl_storage_port: true
```
DSE 6.9.26 ships the key set to `false` in that block: change that line, do not add a second one. It takes effect at the
DSE restarts of step 2b of the order of work below, before the first upgrade. After each node's restart, check on it
that DSE listens on `ssl_storage_port` as well as on `storage_port` (`ss -tln` lists both ports, 7001 and 7000 by
default) and that `nodetool status` shows every node `UN` (P1). The preflight tool checks the setting in DSE's
`cassandra.yaml`: with internode encryption on DSE 6.9.7 or later (the release `nodes/local` records), it reports
`INTERNODE_TLS` as a blocking finding when the key is not set to a value DSE reads as true (`false`, empty, absent, or
anything else), so neither the node nor the aggregate of section 1 item 0 is `READY` until it is set (a warning when it
is set to a value DSE reads as true, on DSE 6.8 and 6.9.0 to 6.9.6, which do not have the key, or for a release whose
ports the tool does not know; the blocking finding is validated in unit tests only). The tool reads the file, not what
the running DSE uses: keep the check by hand as a cross-check. Before the first upgrade and before each node (section
3a, P3), check on every DSE node that `grep -nE '^\s*enable_legacy_ssl_storage_port:' /etc/dse/cassandra/cassandra.yaml`
(the path of a package install) prints exactly one line, ending in `true` (the tool also takes `yes` or `on`, as DSE
does: write `true` instead), and that `ss -tln '( sport = :7000 or sport = :7001 )'` lists both ports (with the default
`storage_port` and `ssl_storage_port`). If internode encryption is turned on after step 2b, before the first upgrade,
set this key in that same rolling restart (turning internode TLS on is DSE's own procedure, finished before item 0:
section 0). *Why:* each DSE node dials an upgraded node on its `ssl_storage_port` (section 0) and, after that node is
rolled back to DSE, can go on dialing that port. Without this setting a rolled-back node listens on `storage_port` only:
the other DSE nodes can see it `DN` until one of them is restarted, and every client request it coordinates fails
meanwhile (section 4, "With internode TLS on DSE 6.9"; observed on DSE 6.9.26 with `rack`). With it, the rolled-back
node also listens on `ssl_storage_port`, and the other DSE nodes reconnect to it there: every node saw it `UN` within
half a minute of its return, with no failed request (validated on DSE 6.9.26 with `rack`); the checks after the last
rollback can still find refusals until every DSE node is restarted, which section 4 therefore does after the last
rollback in every case. *Nothing else changes:* HCD 2.0's configuration stays as section 3b step 3 says
(`legacy_ssl_storage_port_enabled: false`); the DSE nodes still dial the upgraded nodes on their `ssl_storage_port`, and
the upgraded nodes still dial DSE 6.9.26 on its `storage_port`. Validated: the mixed phase with DSE's setting `true` on
every DSE node and one upgraded node, with HCD 2.0's `legacy_ssl_storage_port_enabled` `true` and `false`, with no
failed request, and, with `rack` and `all` across two data centers and HCD 2.0's `false`, the whole upgrade to the
switch to `UPGRADING`. Without the setting, the upgrade itself works (validated with one and two upgraded nodes), but a
rollback then needs the steps of section 4, which can cost DSE restarts and failed requests: that is why the setting is
required. DSE 6.8 has no such setting and needs none: it always listens with TLS on `ssl_storage_port`.

<a id="s1-tls-fallback"></a>**Internode TLS: no plain-text retry towards DSE nodes** (required, DSE 6.8 and 6.9).
Upstream, with optional internode encryption, a node retries a failed TLS connection with each SSL fallback strategy
in turn, the last one in plain text, for its message connections and its streams alike. `internode_encryption: dc` and
`rack` make the encryption optional whatever `optional` in `server_encryption_options` says (so that the unencrypted
connections within the data center or rack can be made), so under `dc` or `rack` a failed TLS connection to a node of
another data center or rack could be retried in plain text, towards the optional `storage_port` of a DSE 6.9.7 or later
node or a node of unknown version. In the DSE 6 mode an upgraded node never does that towards a peer it does not know at
messaging version 4.0 or later, that is a DSE node (DSE 6 nodes are at 11) or a node whose version it has not learned
yet, when its configuration encrypts the connection (`all`, or `dc` and `rack` towards another data center or rack):
message connections are retried with the configured TLS connection instead, and a stream stops after its encrypted
attempts. Nodes known at 4.0 or later (the other upgraded nodes), the connections the configuration does not encrypt,
and a node outside the mode keep the upstream behaviour. What it asks of the cluster:
* TLS works between the upgraded nodes and every DSE node they encrypt to: with `all` every DSE node, with `dc` those
  of the other data centers, with `rack` those of the other racks; the same truststores and certificates as between
  the DSE nodes (section 3b step 3), DSE listening with TLS on the port it is dialled on (section 0).
* `optional: false` in HCD 2.0's `server_encryption_options` changes nothing with `dc` or `rack` (HCD 2.0 still takes
  the encryption as optional); it only keeps `all` from retrying without TLS at all. With `all`, an `optional` left
  unset counts as `true` when a keystore is set (`EncryptionOptions`), so the retries happen there too.
* A DSE node that accepts only plain text where the upgraded node encrypts stays unreachable from the upgraded nodes
  until it accepts TLS: messages to it are retried with TLS, with the usual delays and failure lines, and streams to it
  fail. The case to look for is a cluster set to `all` without `optional: false` (unset, or `true`) in which a DSE node
  has no internode TLS yet: upstream, an upgraded node would reach it in plain text; in the DSE 6 mode it does not.
  Turning internode TLS on is DSE's own procedure, finished before section 1 item 0 (section 0).
* The upgraded node logs, at most once a minute per peer: `DSE compatibility mode: not retrying the encrypted internode
  connections to <peer> in plain text; check that it accepts TLS on port <port>` (appendix A.9). Check the peer's
  `internode_encryption` and `ssl_storage_port`, and the certificates and truststores of both nodes.
*(Not validated: unit tests with real sockets against a node that accepts only plain text, in both modes; no
test-cluster run.)*

<a id="s1-order"></a>**Order of work.** The items below keep their numbers, which are not the order in which they are
done. Do them in this order:
0. The required DSE release, above, on every node.
1. Appendix B and items 1, 1b and 2: remove or disable on DSE what this software does not support. Every removal is a
   schema or access-control change, so it comes before item 0.
2. Appendix C: driver settings (P8).
2b. <a id="s1-order-2b"></a>The `dse.yaml` and `cassandra.yaml` changes of steps 0 and 1 (`allow_row_level_security`,
    `scheme_permissions`, `transitional_mode`, `transparent_data_encryption_options`, `dsefs_options`,
    `advanced_replication_options`, and `hint_window_persistent_enabled: false` and `hints_compression` if they had to
    be removed: "Required DSE release" above; with internode TLS on DSE 6.9, `enable_legacy_ssl_storage_port: true`,
    required: "Internode TLS on DSE 6.9" above) take effect at DSE's next start (not the NodeSync key: it is added at
    item 3, step 6 below, together with `nodesyncservice disable`, which turns the service off without a restart):
    restart every DSE node, one at a time ("Stopping a node"), with every other node up, and check P1 between nodes. On
    a node where `hints_compression` was removed, as root, `touch /root/hints-uncompressed-since` between DSE's stop and
    its start, then, before step 5 (item 0), the wait of "Required DSE release" above. If none of the changes listed
    here was needed on any node, no restart is needed: write that down.
3. Item 6, first part: read the deadlines, decide on the short `gc_grace_seconds`, save the `nodesync` maps and turn
   the NodeSync flag off on every table of the replicated keyspaces, user tables and DSE's own (schema changes, before
   item 0).
3b. Item 7, the replication of the replicated system keyspaces (with one data center, `system_auth` only), the
   `ALTER KEYSPACE`s and the repair right after them (schema changes, before item 0).
4. Item 4: note the DSE release and the value of `storage_compatibility_mode` it gives (section 2).
4b. With several data centers: write down the order of the data centers (the operator's choice) and, in each, the
   nodes that are not seeds, then the seeds (section 3, "Order across data centers"); check every node's seed list,
   and report one that names only seeds of data centers that come earlier in that order to the upgrade owner before
   the first upgrade (section 3, "Seeds").
5. Item 0: the preflight on every DSE node, the aggregate, and the DSE schema version written down.
6. Item 3: NodeSync off on every DSE node; write down the date and time.
7. Item 5 applies from now on until the switch to `UPGRADING`.
8. Item 6, second part: the full repair, right before the first node, and the check of what it covered.
Then section 3 for the first node.

0. <a id="s1-item0"></a>**Run the preflight inspection on every DSE node** (after any schema change of items 6 and 7).
   Unpack the HCD 2.0 tarball anywhere on the node (for example `/tmp/hcd`) without installing it; give it a JDK 17 if
   the node has none (unpack one and set `JAVA_HOME` for the tool only). On a running node, first run
   `nodetool flush system_schema && nodetool flush system_auth` (one keyspace per command: nodetool reads a second
   argument as a table). Then, as root or as the DSE user:
   ```
   JAVA_HOME=<jdk17> /tmp/hcd/tools/bin/dsepreflight --json /tmp/preflight-<broadcast address>.json
   ```
   Package installations are found under `/etc/dse`, tarball installations under `DSE_HOME`, `/opt/dse` or
   `/usr/share/dse`; otherwise pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options. The tool only
   reads the node's files: it does not ask the running DSE anything, so the live checks of section 3a (P1, P2, P4, P6:
   `nodetool status`, `describecluster`, `nodesyncservice status`, `compactionstats`, `netstats`) stay checks by hand.
   It exits 1 on a blocking finding, 0 when the node can be upgraded (warnings included), 2 when it could not inspect
   the node. Each finding is a code and one line with the values found; `PREFLIGHT.md` gives the remedy of each code.
   Collect every node's JSON report into one directory and run `dsepreflight --aggregate <directory>` with the same
   release of the tool: it exits 1 unless every report is ready, the cluster runs one DSE release and one schema
   version, and there is a report for every DSE node listed in any `nodes/peers`. It does not check how old the reports
   are nor which release of the tool wrote them: a report describes its node as long as nothing it reads changes, and
   the rules of one release are those the aggregate applies. So, with no time limit (on hundreds of nodes the
   collection takes days): one release of the tool for every report and the aggregate (`software_version` of each
   JSON report); the reports taken once the change freeze has begun (no schema, role or permission, topology or
   configuration change from the first report to the end of the upgrade); a node's report taken again if the node was
   restarted with a changed configuration, or if the schema, the permissions or the topology changed after its report;
   one file per node named by its address; the aggregate on the complete set just before the first node is upgraded
   (on a partial set it lists the nodes still without a report as `MISSING_REPORT`; `PREFLIGHT.md`, "Collecting the
   reports of a large cluster"). Write that schema version down (each JSON report's `node.schema_version`, or the single version `nodetool describecluster`
   shows; P9 compares against it). Do not start the upgrade while any node or the aggregate reports a blocking finding;
   resolve each as `PREFLIGHT.md` says (items 1 to 5 below and appendix B are what the tool checks). Read every warning,
   in particular lone UPDATE/TRUNCATE grants, proxy grants (applications must stop using proxy login), pending hints,
   and the snitch and security classes to carry. A table whose sstables lack a `TOC.txt` file **blocks**
   (`SSTABLE_WITHOUT_TOC`, one sstable named per table; `for f in <table directory>/*-Data.db; do [ -e
   "${f%Data.db}TOC.txt" ] || echo "$f"; done` lists them). After a repair or another streaming operation the usual
   cause is DSE's zero-copy streaming, which writes the sstables it receives without `TOC.txt`. DSE's `system.log` or
   its archives name the sstable's `Data.db` file in one of two lines, one per way of streaming:
   - `ZeroCopySSTableWriter … Writing entire component Data.db to <that sstable's Data.db file>`, after one such line
     for each other component: the whole sstable was streamed, every component is there but `TOC.txt`. HCD 2.0 opened
     such an sstable at its start and read its rows (it does not add the `TOC.txt` either) *(seen on DSE 6.9.26 in one
     data center)*;
   - `ZeroCopySSTableWriter … Writing partial component DATA to <that sstable's Data.db file>`, followed by `Writing
     STATS to <its Statistics.db file>`: part of the sstable was streamed, and `Digest.crc32` is missing too;
     `Filter.db` is missing as well when DSE could not build the filter (the WARN `Cannot recreate bloom filter due to
     lack of estimate for SSTable keys` follows). HCD 2.0 rebuilds the missing bloom filter from the part streamed
     *(unit tests only)*; the first start of an earlier build failed on such an sstable (section 6, "The first start
     exits").

   Both kinds come from the full repairs of items 6 and 7. DSE's compactions can replace such sstables soon after (the
   log then names more files than the finding), but some stay. DSE does not add the missing `TOC.txt` at its start, and
   the preflight blocks on both kinds. Remedy, for both: on that DSE node, `nodetool upgradesstables -a <keyspace>
   <table>` for each table named, then the inspection again, until the finding is gone. The inspection runs after
   these repairs: again after the full repair of item 6 (section 1, "Order of work", step 8), and at P0 before every
   node. With neither line for the file (an incomplete copy or restore, a damaged disk), report it. Keep each node's
   report: its line `storage_compatibility_mode to set: <mode>` is the input to section 3b step 3, with the table of the
   settings to carry there. Two checks the tool does not make: the per-table NodeSync flag and the short
   `gc_grace_seconds` of item 6 (do them by hand, item 6). Of the replication of item 7 it checks `system_auth`'s only
   (`SYSTEM_AUTH_REPLICATION`, blocking): a data center without a replica, a replication HCD 2.0 cannot use, or a data
   center with fewer nodes than its `LOCAL_QUORUM` needs, an upgraded node then unable to read the roles and
   permissions, which HCD 2.0 reads at `auth_read_consistency_level` (`LOCAL_QUORUM` by default). The data centers come
   from `nodes/local` and `nodes/peers`: a missing `nodes/peers` (DSE 6.9.26 did not write it on a node that never had a
   peer) is the info `NO_PEERS_FILE`, the node counted alone: if `nodetool status` lists other nodes, the file is lost:
   report to the upgrade owner; a `nodes/peers` that cannot be read is a blocking `UNREADABLE_INPUT` *(blocking: not
   validated, unit tests only)*. The other replicated system keyspaces of item 7 are checked by hand (item 7). With
   several data centers, run the tool on every node of every data center and aggregate all the reports together: every
   node line of the aggregate gives the node's data center and rack, which must be the ones `nodetool status` shows.

   **EC2 snitches** (not validated: never run on EC2). If DSE runs `Ec2Snitch` or `Ec2MultiRegionSnitch` (as
   `endpoint_snitch` in `cassandra.yaml`, or as the `delegated_snitch` of `dse.yaml` behind `DseDelegateSnitch`),
   whatever names `nodetool status` shows: DSE has no `ec2_naming_scheme` and always uses the legacy EC2 names (data
   center `us-east` and rack `1a` for the zone `us-east-1a`), while HCD 2.0 defaults to `ec2_naming_scheme=standard`
   (`us-east-1` and `us-east-1a`). In HCD 2.0's `cassandra-rackdc.properties` on every node set
   `ec2_naming_scheme=legacy`, and carry `dc_suffix` with the value of DSE's `cassandra-rackdc.properties` when it sets
   one (copy the line as it is: trailing spaces are part of the data center name); otherwise the node comes back in
   another data center and rack, and refuses to start. The preflight warns `EC2_NAMING` with the values it read (section
   3b step 3 has the line to set); it is the only check: HCD 2.0 logs nothing of its own before the refusal of a node
   whose data center or rack changed (appendix A.2). A snitch class of the same name in another package than
   `org.apache.cassandra.locator` is not taken for these snitches: check how it names data centers.
1. <a id="s1-item1"></a>**Security checks** ("Security first" above, `SECURITY.md` section 1): no `RESTRICT`, no
   row-level access control. Run `UNRESTRICT` for every restriction, `UNRESTRICT ROWS ON <ks>.<table>` on every table
   restricted to rows and `REVOKE` the row-level grants before upgrading the first node; an upgraded node refuses to
   start otherwise. Then set `authorization_options.allow_row_level_security: false` in `dse.yaml` (the preflight blocks
   on it). From the preflight (item 0) to the end of the upgrade, run no `GRANT`, `REVOKE`, `RESTRICT`, `UNRESTRICT`,
   `RESTRICT ROWS`, `UNRESTRICT ROWS` or role change on any node: an upgraded node checks the access controls once, at
   its start, in the schema and its own replica of `system_auth.role_permissions`, and the preflight of every DSE node
   covers the other replicas, so a change after the preflight is checked by neither ("Security first", rule 4).
1b. <a id="s1-item1b"></a>**Only DSE core is supported: no Search (Solr), Graph, Analytics (Spark, Hive), DSEFS/CFS or
    Advanced Replication, now or later.** Before the upgrade, on DSE: drop every search index
    (`DROP SEARCH INDEX ON <ks>.<table>`) and delete the `solr.data` directories; migrate elsewhere and drop the graph
    keyspaces (non-null `graph_engine`) and `dse_analytics`, `HiveMetaStore`, `dsefs` (or your
    `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, `dse_advrep`, empty or not; restart every Search, Analytics
    and Graph node as a plain Cassandra node (no `-s`/`-k`/`-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to
    0) while every other node is up, so that each node's `nodes/peers` records the new workload. Leave `solr_admin` and
    DSE core's own keyspaces (`dse_system`, `dse_security`, `dse_perf`, `dse_leases`, `dse_insights`, `dse_audit`,
    `dse_system_local` and `dse_insights_local`): DSE core creates them on every node. An upgraded node refuses to start
    while any trace remains on that node (`storage_compatibility_mode <mode> refuses starting with DSE features: this
    software does not support them; remove them on DSE as the preflight report says; found: [<traces>]`, appendix A.4):
    the workloads this node recorded in `nodes/local`, keyspaces, search indexes, materialized views and `solr.data`
    directories. It does not read the workloads of its peers: the preflight on every DSE node reports each node's own
    (`NON_CORE_WORKLOAD`), so a node restarted as a plain Cassandra node is checked by its own report, run after the
    restart. Appendix B lists the rest of what must go.
2. <a id="s1-item2"></a>**Materialized views**: run `SELECT keyspace_name, view_name FROM system_schema.views;` on a DSE
   node, and `DROP MATERIALIZED VIEW <keyspace>.<view>` for every view outside the system keyspaces (the preflight
   blocks on them: `MATERIALIZED_VIEW`; section 0, "No materialized views"). The base tables keep their data. With
   `auto_snapshot` on, DSE keeps a snapshot of each dropped view (`nodetool listsnapshots`); remove only that one, by
   its tag, with `nodetool clearsnapshot -t <tag> -- <keyspace>`, never `nodetool clearsnapshot` without a tag, which
   removes every snapshot of the node.
3. <a id="s1-item3"></a>**NodeSync off on every DSE node, for good**: add `enabled: false` under the `nodesync:` block
   of the DSE `cassandra.yaml` (it keeps the service off across restarts), and run `nodetool nodesyncservice disable` so
   no restart is needed now; `nodetool nodesyncservice status` must say it is not running. Without the yaml key DSE
   turns NodeSync back on at every start. While it runs, DSE closes and reopens its own connections to upgraded nodes
   (`Cannot write message READS.NODESYNC ... to legacy node`; about 400 reconnections a minute seen on DSE 6.9.26). DSE
   sends its acknowledgements of the hints an upgraded node delivers on one of those connections, so they are lost while
   it keeps closing it: the hints reach the DSE node, but the upgraded node logs for the same file, every 10 seconds in
   a test run, `Finished hinted handoff of file <file> to endpoint /<peer>: <host id>, partially`, and the WARN `Hints
   not acknowledged by DSE node <node>: <n> in file <file>; see RUNBOOK-REFERENCE.md "Hints to DSE nodes"` at most every
   10 minutes per node (section 3b, "Hints to DSE nodes"), and the DSE node logs over and over `Encountered error on
   connection SMALL_MESSAGE with id <n> from /<dse> to /<upgraded> …, the state might be unrecoverable, closing the
   connection` with `java.lang.IllegalStateException: Cannot write message READS.NODESYNC (<n>): /<dse> -> /<upgraded>
   to legacy node`. Remedy: this item on every DSE node, the yaml key included (or DSE turns NodeSync back on at its
   next start); the file then finishes, with no `partially` (seen on DSE 6.9.26: 11 seconds after `nodetool
   nodesyncservice disable` on the DSE nodes). The same flood without the symptom on the hints happened in other test
   runs: the deliveries went through. Write down the date and time (item 6).
4. <a id="s1-item4"></a>**The value of `storage_compatibility_mode`**: `DSE_6_8` for a cluster on DSE 6.8, `DSE_6_9`
   for one on DSE 6.9 (one DSE release on every node, "Required DSE release"); the preflight prints it. It goes into the
   configuration of every node before its first start on HCD 2.0 (section 3b step 3) and also selects the SAI on-disk
   version; there is no SAI version to pin (section 2).
5. <a id="s1-item5"></a>**No topology or schema changes** for the whole mixed phase: no node added, replaced,
   decommissioned, removed or moved (a node lost for good is assassinated, section 6), no repair, no `import` or
   `refresh`, no `sstableloader`, no DDL, no grant and no role change. Upgraded nodes refuse these (appendix A,
   "Operations refused during the upgrade"; the schema, role and permission statements unless the node runs with
   `-Dcassandra.storage_compatibility_mode.allow_ddl=true`, which is only for the upgrade owner's decision); `nodetool
   upgradesstables` and `nodetool recompress_sstables` are allowed: they write sstables DSE reads, as compaction does;
   DDL run on a DSE node does not reach the upgraded nodes and is not prevented (section 0): make sure no application,
   tool or person runs DDL through any node until the switch to `UPGRADING`. Adding a data center is forbidden too: a
   new HCD 2.0 data center cannot be filled from DSE nodes, and a new DSE data center would stream from upgraded nodes
   as well, which is refused; the token allocation of new nodes does not matter since the topology is frozen.
6. <a id="s1-item6"></a>**A full repair first, and a time limit.** Read the deadline first: `SELECT keyspace_name,
   table_name, gc_grace_seconds, nodesync FROM system_schema.tables;` on a DSE node, with `SELECT keyspace_name,
   replication FROM system_schema.keyspaces;` (tables of `LocalStrategy` keyspaces are never repaired and need no
   decision). Tables with `gc_grace_seconds` 0 or very short need a decision (they take no deletes, or raise the value);
   a default DSE 6.9 cluster has some among DSE's own tables (on a fresh 6.9.26 cluster: `dse_insights.insights_config`
   and `dse_insights.tokens` at 0, `system_traces.events` and `system_traces.sessions` at 0, `dse_perf.node_slow_log` at
   60), all of them tables of DSE's keyspaces. This version leaves `gc_grace_seconds` of DSE's tables unchanged (DSE
   accepts a `gc_grace_seconds` change on its own tables except on those of `system_traces`, where it refuses it; the
   `nodesync` change below it accepts on all of them, `system_traces` included): with 0 or 60 seconds a repair cannot
   protect a delete, so for those tables the only decision available is that they take no deletes; otherwise report it
   to the upgrade owner. If the plan below does not fit, raise `gc_grace_seconds` of user tables on DSE before item 0 (a
   change after item 0 breaks the schema version P9 compares with). In this item, **DSE's keyspaces** are the replicated
   `system_*` keyspaces (`system_auth`, `system_distributed`, `system_traces`, `system_backups`), the `dse_*` keyspaces
   and `solr_admin`; **user tables** are the tables of the other replicated keyspaces. **DSE's repair skips the tables
   with NodeSync enabled (DSE 6.9.26).** By DSE's source, a table created on DSE 6.8 or later has NodeSync enabled in
   its schema by default (`nodesync = {'enabled': 'true', …}`). Observed on 6.9.26 only: on a fresh 6.9.26 cluster every
   table has it, user tables and the tables of DSE's keyspaces alike. DSE 6.8 sets it the same way on new tables, by its
   source (6.8.65, 6.8.66): check the `nodesync` column of the first query above. A repair of a keyspace or of every
   keyspace skips every table with the flag: it prints `Skipping anti-entropy repair on tables with NodeSync enabled:
   [<keyspace>.<table>, …]` (in the `nodetool repair` output and in `system.log`), finishes "successfully" and repairs
   only the other tables; a repair that names a flagged table is refused (`Cannot run anti-entropy repair on tables with
   NodeSync enabled`). By DSE's source the stored flag alone decides: the skip holds whether the NodeSync service runs
   or not, and no repair option includes flagged tables. A full repair of every node covered only the tables whose flag
   is off in the validated runs. For the same reason, on a default DSE 6.9 cluster the usual repair after raising a
   keyspace's replication (`ALTER KEYSPACE system_auth …`, then `nodetool repair system_auth`) repairs no table: it does
   not fill the new replicas while the flag is on (the repair below, with the flags off, does). **NodeSync and HCD
   2.0.** HCD 2.0 has no NodeSync service. It tolerates the flag and ignores it: it accepts the `nodesync` table option
   (a `CREATE TABLE` with it succeeds with the warning `The unsupported 'nodesync' table option was ignored.`), keeps
   DSE's `nodesync` maps in its schema without acting on them, reads the NodeSync information DSE leaves in its
   sstables, and repairs every table whatever its flag (F3). During the upgrade the NodeSync service stays off on the
   DSE nodes (item 3: DSE cannot send its NodeSync requests to an upgraded node), so from item 3 until F3 the only
   repair is the full repair below, which on DSE covers a table only when its flag is off. So turn the flag off on
   **every table of the replicated keyspaces, user tables and the tables of DSE's keyspaces alike**. After the upgrade
   nothing replaces NodeSync: schedule regular repairs on HCD 2.0 (section 5, "NodeSync after the upgrade"). Therefore,
   before item 0 (the change must be in the schema version the preflight records), on any machine with `cqlsh`, `<node>`
   being one DSE node (add `-u <superuser> -p <password>` to each `cqlsh` line when authentication is on; every
   statement goes through that node):
   - save every table's `nodesync` map and every keyspace's replication, kept with the preflight reports (the `ALTER`
     below replaces the whole map, so this file is the only record of the old maps). The `grep` must print 2 or more
     (`system` and `system_schema` are always `LocalStrategy`); otherwise the file is not right and the next step
     would generate nothing:
     ```
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-before.txt
     cqlsh <node> -e "SELECT keyspace_name, replication FROM system_schema.keyspaces;" > keyspaces.txt
     grep -c LocalStrategy keyspaces.txt
     ```
   - generate one `ALTER TABLE` for each table whose map has `'enabled': 'true'`, except in the `LocalStrategy`
     keyspaces (never repaired). The first line defines the generator as a shell function (`nsoff`, for the shell
     session in which you run these lines), the second writes the statements and prints how many:
     ```
     nsoff() { awk -F'|' -v q="'" 'FNR == NR { if (index($2, "LocalStrategy")) { k = $1; gsub(/ /, "", k); local[k] = 1 }; next } NF == 3 && index($3, q "enabled" q ": " q "true" q) { k = $1; t = $2; gsub(/ /, "", k); gsub(/ /, "", t); if (!(k in local)) printf "ALTER TABLE \"%s\".\"%s\" WITH nodesync = {%senabled%s: %sfalse%s};\n", k, t, q, q, q, q }' "$@"; }
     nsoff keyspaces.txt nodesync-before.txt > nodesync-off.cql; wc -l < nodesync-off.cql; cat nodesync-off.cql
     ```
     Each line reads `ALTER TABLE "<keyspace>"."<table>" WITH nodesync = {'enabled': 'false'};`. Read the list: it
     holds the user tables and the tables of DSE's keyspaces (on a fresh DSE 6.9.26 cluster, 25 of DSE's: 3 in
     `system_auth`, 8 in `system_distributed`, 2 in `system_traces`, 2 in `system_backups`, 1 in `dse_system`, 2 in
     `dse_leases`, 2 in `dse_insights`, 1 in `dse_perf`, 3 in `dse_security`, 1 in `solr_admin`);
   - run it, then check that no flag is left on. `cqlsh -f` goes on after a failed statement and prints its error as a
     line `nodesync-off.cql:<n>:<error>`: the first `grep -c` counts those lines and must print `0`, and
     `nodesync-off-output.txt` must hold nothing but `Warnings :` blocks and, with `-p`, cqlsh's warning that a password
     on the command line can be insecure (a `Connection error` means nothing ran). `Warnings :` blocks are not errors.
     In the check, the next number must be `0` and the last at least the line count of `nodesync-off.cql`. Keep the
     files of this item with the preflight reports: they record what was altered and checked:
     ```
     cqlsh <node> -f nodesync-off.cql > nodesync-off-output.txt 2>&1; grep -c '^nodesync-off\.cql:[0-9]*:' nodesync-off-output.txt
     cqlsh <node> -e "SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" > nodesync-after.txt
     nsoff keyspaces.txt nodesync-after.txt | wc -l; grep -c "'enabled': 'false'" nodesync-after.txt
     ```
     Validated on DSE 6.9.26 with the statements typed out (the generator: not validated), on every user table, a
     counter table and an SAI-indexed table among them, and on the 25 tables of DSE's keyspaces of a fresh cluster: DSE
     accepted every one, kept them across a rolling restart, and the full repair below then covered every one of those
     tables. If DSE refuses a statement (the first `grep -c` is not `0`), or a flag is left on (the `nsoff … | wc -l` of
     the check is not `0`; neither observed): for a user table, do not start the upgrade and report it to the upgrade
     owner; for a table of DSE's keyspaces, report it to the upgrade owner before going on: the repair below skips that
     table, its first repair is then F3, and its time limit runs from item 3 (or from NodeSync's last full pass over it,
     if NodeSync was not keeping up), not from the repair below;
   - **The gap before the repair.** NodeSync validates only the tables whose flag is on: from these `ALTER`s on, nothing
     repairs those tables until the full repair below (and item 3 then stops the service). The time limit runs from that
     repair, which covers the gap; keep the gap short (the `ALTER`s, item 0 and the repair within a few days at most,
     well under the smallest `gc_grace_seconds` of the tables that take deletes). If NodeSync was not keeping up before
     the `ALTER`s, report it to the upgrade owner before going on (NodeSync records, per table and range, its last
     successful validation in `system_distributed.nodesync_status`, column `last_successful_validation`; DSE has no
     command that shows it per table): the repair below catches up, but deletes older than a table's
     `gc_grace_seconds` that a replica missed may already have come back. A NodeSync user validation repairs what it
     finds whatever the table's flag, but runs only while the NodeSync service runs: it is not part of this procedure;
   - every `ALTER` is a schema change. If the upgrade is abandoned, in this order, once every node runs DSE again (after
     the restart of every DSE node that section 4 requires after the last rollback): run the repair on DSE (section 0)
     with the flags still off, and check it as below; to start again from item 0, leave the flags off; only when the
     upgrade is abandoned for good, set on each altered table exactly the map saved in `nodesync-before.txt`, through
     one DSE node (the maps differ: on a fresh 6.9.26 cluster most tables had
     `{'enabled': 'true', 'incremental': 'true'}`, the `dse_insights` tables
     `{'deadline_target_sec': '1200', 'enabled': 'true'}`), turn NodeSync back on on every node (the reverse of item 3),
     and delete `<metadata_directory>/dse-upgrade-in-progress` on every node that ran HCD 2.0 (DSE does not read it;
     while it exists HCD 2.0 refuses to start on the node outside the mode). Not tested. Then, right before the first
     node, run on every node in turn (with several data centers, every node of every data center, one data center after
     the other) `nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed` (a repair without a
     keyspace skips it; on DSE it repairs only the `system_distributed` tables whose flag is off, every one after the
     step above, and F3 runs it again), and save the output of each run (`| tee`). From the start of that repair (the
     first node's run), the whole mixed phase, the switch to `UPGRADING` and its repair (section 5, F3, slow on a large
     cluster) included, must finish within the smallest `gc_grace_seconds` of the tables that take deletes: repair is
     refused during the mixed phase, and DSE keeps the hints it holds for upgraded nodes until it is upgraded itself
     (section 3, "Expected load"). Past that limit those hints expire and a delete an upgraded node missed can come back
     once the other replicas purge their tombstones. Plan the order and the pace of the nodes (with several data
     centers, of every data center, one after the other) to fit. Reads at `QUORUM` after writes at `QUORUM` see the last
     acknowledged write (except the filtered reads of section 3, "Reads during the mixed phase"); whether read repair
     between a DSE coordinator and an upgraded replica fixes the replica has not been tested. Reads at `ONE` or
     `LOCAL_ONE` served by an upgraded node can miss writes it took no hint for until the DSE node holding them is
     upgraded. Right after this repair, check which tables it covered: the
     `Skipping anti-entropy repair on tables with NodeSync enabled` lines of the saved `nodetool repair` outputs (also
     in each node's `system.log`), and, in `cqlsh` on a DSE node, `CONSISTENCY ALL;` (DSE writes the table below at
     `ONE`, and the repair being checked is the first to cover it) then `SELECT keyspace_name, columnfamily_names,
     started_at, finished_at FROM system_distributed.parent_repair_history;`, keeping only the rows whose `started_at`
     is after the start of this repair. DSE writes one row per keyspace for each node's run, even when every table of
     the keyspace was skipped: `columnfamily_names` `{''}` then means that no table was repaired. A keyspace with one
     replica gets no row (`Replication factor is 1. No repair is needed`). In the `nodetool` output only the keyspaces
     with a repaired table print `Repair session … finished`. In each keyspace with more than one replica, every table
     of `nodesync-off.cql` (user tables and tables of DSE's keyspaces) must be in the `columnfamily_names` of its
     keyspace's row for every node's run (`system_distributed`'s rows come from the `system_distributed` runs; every
     keyspace of DSE whose tables have the flag off had its rows in the validated runs). If a user table was skipped, do
     not start the upgrade: turn its flag off as above, then run item 0 (new preflight reports, a new recorded schema
     version) and this repair again. If a table of DSE's keyspaces was skipped, do not start the upgrade: report it to
     the upgrade owner.
7. <a id="s1-item7"></a>**The replication of the replicated system keyspaces** (with one data center, `system_auth`
   only). Done at step 3b of the order of work, after item 6's first part and before item 0. Every data center must
   hold replicas of `system_auth`: with several data centers, on `NetworkTopologyStrategy` listing each; with one,
   `SimpleStrategy` will do, and so will DSE's `EverywhereStrategy`, a replica on every node (over several data centers
   it never will: `LOCAL_QUORUM` counts the replicas of the whole ring, which only a data center holding more than half
   of the nodes meets, and at most one can). No data center may have more replicas than its nodes can make a
   `LOCAL_QUORUM` of (the quorum is half the replication factor, rounded down, plus one, whatever the nodes: two
   replicas or more on one node, four or more on two, six or more on three never meet it). Three replicas in each data
   center, or as many as it has nodes if fewer, are recommended: in a data center of three nodes or more they keep
   logins and permission checks working while a node is down. Keep a higher replication factor as it is, up to the
   nodes of the data center (more replicas than nodes can raise `LOCAL_QUORUM`: five replicas on three nodes need all
   three up). Single-node and small development clusters can be upgraded as they are. To change it with one data
   center: `ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3};` (three, or
   as many as its nodes if fewer), then the repair of sub-step 3. Why: HCD 2.0 reads roles and permissions at
   `auth_read_consistency_level`, `LOCAL_QUORUM` by default, so each part of `system_auth` needs a quorum of its
   replicas in the node's data center up; with one or two replicas the quorum is every replica. Where a data center has
   no replica, or more than its nodes can make a quorum of, or with `SimpleStrategy` across several data centers (it
   does not place replicas in each data center), an upgraded node there cannot read the roles, even with every node up.
   The preflight (item 0, run after this item) blocks on these with `SYSTEM_AUTH_REPLICATION`, counted against the data
   centers that the node's `nodes/local` and `nodes/peers` record (`the replication of system_auth is <map>:
   <problem>[; <problem>]`; `PREFLIGHT.md` lists the problems and their remedy). Once a node runs HCD 2.0 the
   replication can no longer be changed (no schema change in the mixed phase, and the upgraded nodes do not receive
   DSE's schema changes): a blocking finding then means to upgrade no further node and report to the upgrade owner.
   With several data centers, in `keyspaces.txt` (item 6), each of `system_distributed`, `system_traces` and DSE's
   keyspaces replicated per data center (`dse_security`, `dse_leases`, `dse_perf`, and any other `system_*` or `dse_*`
   keyspace, or `solr_admin`, on `SimpleStrategy` or `NetworkTopologyStrategy`; leave those on `EverywhereStrategy` or
   `LocalStrategy` as they are) follows the rule of `system_auth`: on `NetworkTopologyStrategy` with every data center
   listed and replicas in each, three recommended, or as many as the data center has nodes if fewer, a higher
   replication factor kept as it is, up to the nodes of the data center. The preflight does not check them: check them
   by hand in `keyspaces.txt`. An upgraded node needs none of them to start or to work (HCD 2.0 writes the traces of
   queries to `system_traces` at `ANY`, does not use DSE's keyspaces, and refuses repairs during the upgrade;
   afterwards it writes the repair history at `ANY`), but logins and permission checks at the local consistency levels,
   and F3's repair of `system_distributed`, one data center after the other, need replicas in every data center. With
   one data center too, check `dse_security` there: DSE 5.1 reads a role's options from it at each new login (a login
   through a DSE 5.1 node fails while the only replica of the role's row is down, sessions already open go on), and a
   DSE 6 node may do the same; with one replica, bring it to the rule of `system_auth` with the steps of this item. If
   no keyspace is to change, write it down and go on. Otherwise, as DSE's own guidance for several data centers says, in
   this order:
   1. the NodeSync flag is off on every table of these keyspaces: item 6's first part did it (its check printed `0`):
      DSE's repair skips a table whose flag is on;
   2. through one DSE node, as a superuser, once per keyspace to change, `system_auth` last: `ALTER KEYSPACE <keyspace>
      WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3, '<dc2>': 3};` (every data center, with its
      exact name as `nodetool status` shows it, three replicas, or as many as its nodes if fewer, a higher replication
      factor kept up to its nodes); then `DESCRIBE KEYSPACE <keyspace>` shows the new map, and `nodetool
      describecluster` one schema version. `system_auth` comes last because, on DSE 5.1, its `ALTER` made the role
      running the statements unknown on some nodes until the repair of step 3 (below); on DSE 6 the same order is kept
      as a precaution;
   3. right after, on every node of every data center, one node at a time, `nodetool repair -full system_auth`; then,
      the same way, `nodetool repair -full <keyspace>` for each other altered keyspace; saving each output (`| tee`).
      Every command must exit 0 and print no `Skipping anti-entropy repair on tables with NodeSync enabled` line; a
      failed command is run again, whole, on its node, with P1 on every node. An `ALTER KEYSPACE` moves no data: until
      this repair, an authentication or permission read can land on a new replica that does not hold the role yet and
      fail, so do the `ALTER`s and this repair in a quiet period, without a pause between them. DSE 5.1 reads a role at
      `LOCAL_ONE`, the role `cassandra` alone at `QUORUM`: through a node whose read reaches a new replica, a role other
      than `cassandra` is then refused, also in a session already open once the authentication caches expire (2 s by
      default on DSE 5.1), with the `Unauthorized` error `User <role> has no <permission> permission on <resource> or
      any of its parents` (for these statements, `ALTER` on `<keyspace <keyspace>>`), and a new login with `Failed to
      login. Please re-try.`; the same superuser ran the `ALTER`s of the other keyspaces before that of `system_auth`
      without error, and every statement and login again after `nodetool repair -full system_auth` on every node, which
      is the remedy: finish it, then retry what was refused. The role `cassandra` ran the same statements through every
      node in that window. *(Seen on DSE 5.1.51 with three nodes in one data center, raising `system_auth` from one
      replica to three; not seen on DSE 6.9.26 in the same test, a minute long.)*
   4. then the order of work goes on (step 4). These are schema changes, so they come before item 0: the recorded schema
      version includes them, and the full repair of item 6 runs on them again. The validated runs with two data centers
      set this replication when the cluster was created, before any data, and ran `nodetool repair -full <keyspace>` on
      every node right after (with the NodeSync flags still on, so that repair copied nothing) *(with one data center or
      several: not validated on a cluster that already holds roles and data)*.

## <a id="s2"></a>2. The SAI on-disk version: nothing to pin

**Why it matters.** An SAI index is stored in files next to each sstable, in a versioned on-disk format. HCD 2.0's
default format (`ec`) is newer than DSE reads. If an upgraded node flushed or compacted an SAI-indexed table in that
format and were then rolled back, DSE would not read those index files: at startup it would rebuild the index of every
sstable the upgraded node wrote, and the files in the newer format would stay behind. On a real data set that rebuild
can take long, with IO and CPU load on the node that was just rolled back. With the version the DSE release writes, DSE
reads the files as they are and no rebuild happens.

**The version the node writes.** In the DSE 6 mode the node writes new SAI index files in the version of the DSE
release that `storage_compatibility_mode` names (the default SAI version selector takes it from the storage mode):

| DSE release (`dse -v`) | `storage_compatibility_mode` | SAI version written | index file names DSE writes |
|---|---|---|---|
| 6.8.x | `DSE_6_8` | `aa` | `<sstable>-SAI_<index>_<component>.db`, `<sstable>-SAI_<component>.db` |
| 6.9.x | `DSE_6_9` | `ca` | `<sstable>-SAI+ca+<index>+<component>.db` |

Check the release on one DSE node before the upgrade: `ls <data_dir>/<keyspace>/<table>-*/ | grep SAI` on an
SAI-indexed table shows one of the two name patterns. Every node of the cluster runs the same DSE release before the
first upgrade. The preflight report gives the value to set (`storage_compatibility_mode to set: DSE_6_8`, or
`DSE_6_9`).

**Nothing to set.** No JVM option is needed. In the DSE 6 mode `-Dcassandra.sai.latest.version` is ignored: do not add
it to `conf/jvm-server.options` (or `JVM_EXTRA_OPTS`), because after the switch to `UPGRADING` the property is read
again and would keep the node writing `aa` or `ca`. Do not set `-Dcassandra.sai.version.selector.class` either: a
selector class of its own replaces the default selector, and with it the version the mode selects. No startup check
looks at the SAI version. The offline sstable tools run with HCD 2.0's `conf/cassandra.yaml` write the same version
(section 3b, "Offline sstable tools").

**Check.** After the first flush of an SAI-indexed table on an upgraded node (`nodetool flush <keyspace> <table>` is
fine), the new sstable's index files have the DSE name pattern of the table above, not `SAI+ec+`.

**The value is not checked against the DSE release.** Nothing compares `DSE_6_8` or `DSE_6_9` with the DSE release
recorded in the node's `nodes/local`: set the value of the cluster's release. `DSE_6_9` on a DSE 6.8 cluster writes `ca`
index files, a version DSE 6.8 is not known to read: a node rolled back to DSE 6.8 is then expected to rebuild at
startup the indexes of the sstables HCD 2.0 wrote, as a test run saw it do for files of another version (`ec`, below;
with `ca`: not run; the log shows `Submitting N parallel initial index builds`), and SAI queries on that node are
incomplete until the build finishes. If a node ran with the wrong value, do not delete index files by hand (DSE lists
the leftover files in the sstable's `TOC.txt`, as it did for `ec` files), and do not restart it with the other value:
the node keeps its value until the end of the mode, or is rolled back to DSE (section 4) and rebuilds those indexes as
above. The value is the one of the DSE release the cluster ran: a switch between `DSE_6_8` and `DSE_6_9` is not a valid
change, and nothing checks it; one to or from `DSE_5_1` is refused at startup once the node has started in a DSE mode,
its upgrade marker naming the DSE release of that mode (appendix A.1). The other mismatch, `DSE_6_8` on a DSE 6.9
cluster, writes `aa`, the version of DSE 6.8 (a rollback to DSE 6.9 with it: not run).

**After the switch to `UPGRADING`.** No node goes back to DSE: the node writes new index files in the default format;
the files written in the DSE 6 mode stay readable. No index rebuild is needed.

**Validated**, with builds in which the SAI version was pinned by hand with `-Dcassandra.sai.latest.version` (the
version the storage mode now selects; the selection itself: unit and in-JVM tests only). On DSE 6.8.65, with `aa`: rows
written through the upgraded node and flushed there, then the node rolled back: DSE left the index files untouched, and
index queries at CONSISTENCY ALL returned the rows. With the default (`ec`): DSE ignored the `SAI+ec+` files, logged
`Submitting 1 parallel initial index builds over 1 total sstables`, wrote its own `aa` files next to them and kept both
sets in `TOC.txt`. On DSE 6.9.26 a rollback with `ca` needed no SAI rebuild either. On DSE 6.8.65, a single node, with
`aa`: upgraded as this runbook says, more writes and deletions of ranges, rows, cells and partitions through HCD 2.0,
flushes of two indexed tables and a compaction of one of them there, then the rollback of section 4. DSE started on the
index files HCD 2.0 had written by the flushes and by the compaction with no index build (no build line in its logs; the
checksums of all 60 sstable and index files of the keyspace the same before and after DSE's start), and answered 1759 of
the 1760 index queries of each table exactly as a full scan; the one other, `v IN (...)`, DSE 6.8 refuses as an operator
its index does not support, before the upgrade as after. HCD 2.0 and DSE gave the same answers to the 3502 queries
compared (the 16 with a `LIMIT` and the 2 DSE refuses left out). HCD 2.0's flush wrote one entry per partition into the
text index, where DSE writes one per row; DSE's answers from those files were right.

## <a id="s3"></a>3. Per node

<a id="s3-order-dc"></a>**Order across data centers** (with one data center, skip this paragraph). With several data
centers, upgrade one data center at a time, in the order written down in section 1 (step 4b of the order of work), one
node at a time, the seeds of that data center last. Never upgrade a node of another data center while one is partly
upgraded. After a rollback (section 4), the data center of the rolled-back node is finished first, the node upgraded
again or the data center's other upgraded nodes rolled back, before any node of another data center is upgraded; this
takes precedence over the previous rule: the re-upgrade of a node rolled back in a data center already finished is
allowed while another data center is partly upgraded, and nothing else is upgraded until it is done *(an
interpretation of the rule, not confirmed)*. Make no upgrade step while a data center is down or unreachable (its nodes
`DN` in `nodetool status`): wait until every node of every data center is `UN`, then check the hints (below) before
going on (a data center down was never tested *(several data centers: not validated)*). The checks of 3a and the gate
of step 7 cover every node of every data center. Nothing depends on which data center goes first.

<a id="s3-staging"></a>**Staging, before 3a.** For each node, put JDK 17 and HCD 2.0 on it while DSE still runs, so
that nothing is downloaded or installed between the drain (section 3b step 2) and HCD 2.0's start (step 4); P0 uses
them too. First write down the JDK DSE runs with: `java -version` as DSE's OS user, and DSE's `JAVA_HOME` if its
configuration sets one. Prefer JDK 17 as an unpacked tarball (for example in `/opt/jdk17`), which changes nothing for
DSE. A distribution's OpenJDK 17 package can instead take over the system's `java` alternative (in auto mode the
highest version wins), and DSE would then start on JDK 17 on the way back of section 3b or at a rollback (section 4);
if it did, set DSE's JDK back (`update-alternatives --set java <DSE's java>` on Debian and Ubuntu,
`alternatives --set java <DSE's java>` on RHEL and its derivatives) and DSE's `JAVA_HOME` to the value written down.
Then check `<jdk17>/bin/java -version`, and that `java -version` as DSE's OS user and DSE's `JAVA_HOME` still give the
JDK written down. The HCD 2.0 tarball unpacked, for example into `/opt/hcd`, owned by the OS user DSE runs as
(`cassandra` for a package install): HCD 2.0 runs as that user, which owns the data directories. Neither changes DSE's
files or settings. Keep the tarball file on the node until the node is upgraded: the way back of section 3b may need it.
Why: a package download that times out after the drain leaves the node down, with DSE disabled and nothing to start.

### <a id="s3a"></a>3a. Preflight, before every node (stop on any deviation)

- <a id="s3a-p0"></a>P0. Run `dsepreflight` on the next node, as in section 1 item 0. Only `READY` (exit 0) is allowed:
  a blocking finding stops; `SSTABLE_WITHOUT_TOC`, which the full repair of item 6 can cause, is rewritten as section 1
  item 0 says, then P0 runs again. In the mixed phase a `PENDING_HINTS` warning
  for DSE's hints files held for upgraded nodes (section 3b step 0 leaves them for HCD 2.0 to deliver) and the
  `UPGRADED_PEERS` note are expected (the aggregate of section 1 item 0 shows `UPGRADED_PEERS` too). The tool does not
  read the live state: P1, P2, P4 and P6 are the checks of the running cluster. A `PENDING_HINTS` warning `cannot list
  the hints directory <dir>: <error>` is not expected: the report can still be `READY`, but the hints files were not
  checked for `HINTS_COMPRESSION` (compressed or encrypted DSE hints files, which HCD 2.0 leaves in place undelivered);
  make the directory readable by the user running the tool and run it again before the upgrade.
- <a id="s3a-p1"></a>P1. `nodetool status` on every node of every data center, DSE and upgraded alike: every node `UN`
  in every node's view.
- <a id="s3a-p2"></a>P2. `nodetool describecluster` on every node of every data center, DSE's `nodetool` on a DSE node
  and HCD 2.0's on an upgraded node: under `Schema versions`, one version listing every node before the first upgrade.
  In the mixed phase every node, DSE or upgraded, prints the same two lines: the DSE schema version written down at
  section 1 item 0, listing exactly the DSE nodes (of every data center), and another version listing exactly the
  upgraded nodes, which have a schema of their own and do not take DSE's (section 0); a DSE node restarted in the mixed
  phase prints the same two. Once every node is upgraded, still in the DSE mode, one version, the upgraded nodes', lists
  every node. Each node asks every live node for its schema version and groups the nodes by the answer; a node that does
  not answer within the RPC timeout, or that gossip already sees as down, is listed under `UNREACHABLE: [<addresses>]`,
  which fails this check: stop and find out why. *(The same two seen on DSE 6.9.26 with NodeSync stopped, and on DSE
  5.1.51 with internode TLS, three nodes in one data center, with one and two upgraded nodes, from about 20 s to 5
  minutes after the upgraded node's start.)* With DSE 6.9's NodeSync service left running (against P4), with two
  upgraded nodes, the DSE node listed the upgraded nodes, and each upgraded node the DSE node, under `UNREACHABLE`,
  while DSE logged `Cannot write message READS.NODESYNC … to legacy node`. *(Seen on DSE 6.9.26 only.)*
- <a id="s3a-p3"></a>P3. `dse -v` gives the same release on every DSE node of every data center, the required one
  (section 1, "Required DSE release"). With internode TLS on DSE 6.9: on every DSE node, the check by hand of section 1,
  "Internode TLS on DSE 6.9" (DSE's legacy TLS port on, both ports listening). In the mixed phase, this is the only
  check of the key on the DSE nodes other than the next one: P0 checks only the next node, where `INTERNODE_TLS` blocks
  on DSE 6.9.7 or later when the key is not set to a value DSE reads as true, and the aggregate of section 1 item 0
  checked them all before the first upgrade.
- <a id="s3a-p4"></a>P4. `nodetool nodesyncservice status` says `The NodeSync service is not running`, and DSE's
  `cassandra.yaml` has `enabled: false` under `nodesync:`.
- <a id="s3a-p5"></a>P5.
  `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -- '-big-'`
  prints nothing; otherwise run `nodetool upgradesstables` on DSE first.
- <a id="s3a-p6"></a>P6. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- <a id="s3a-p7"></a>P7. `nodetool compatstatus` on every upgraded node: `Storage compatibility mode   : DSE_6_8`
  (`DSE_6_9` on DSE 6.9), and under `DSE peers                    : <n>` one line per DSE node of every data center,
  `<address> release <release>, NET_VERSION <n>, DSE <version>` (`NET_VERSION unknown` for a DSE node known at the
  pre-4.0 version whose gossip has not given it yet); no DSE hints file (`<host id>-<timestamp>-v1.hints`) left in its
  hints directory but one for a host not in the ring, which `nodetool truncatehints` removes (section 3b step 4).
- <a id="s3a-p8"></a>P8. Every driver pins native protocol V4 (appendix C).
- <a id="s3a-p9"></a>P9. The application's monitoring is green: no failed request, no wrong read; the DSE schema
  version (`nodetool describecluster` on a DSE node) is the one written down before the first node (section 1 item 0),
  and no upgraded node shows a `schema push (ignored)` line in `nodetool compatstatus` (section 0).
- A DSE node restarted during the mixed phase shows the same two schema versions as the other nodes (P2).

### <a id="s3b"></a>3b. The node itself

<a id="s3b-batches"></a>**Batches, before step 0.** With cqlsh connected to this node:
`SELECT id, toTimestamp(id), version FROM system.batches;` must show no row older than about two minutes (rows of
batches in flight come and go; if older ones stay, run `nodetool replaybatchlog` if DSE's nodetool has it (DSE 6.9.26
has it), otherwise wait, and check again). Rows from other coordinators can still arrive until the drain; HCD 2.0
replays any it finds, including those DSE stored in its own format (section 6 if one cannot be decoded). Do this before
step 1, so that the snapshot holds as few batches as possible (section 4 step 0 says why any left are harmless).

<a id="s3b-wayback"></a>**A failure after the drain, before HCD 2.0 starts** (*not validated*). If a step fails after
the drain (step 2) and HCD 2.0 has not started on this node since that drain, the node has not run HCD 2.0 on its
current files: its commit log, sstables and hints are still DSE's, and DSE can start again. Tie every check to the
drain's UTC time written down at step 2 (`YYYY-MM-DD HH:MM:SS`): on a node upgraded again after a rollback (section 4),
the unit's journal, HCD 2.0's logs and the upgrade marker still show the earlier upgrade's start, which proves nothing
about this one. HCD 2.0's `system.log` (its `logback.xml` writes UTC) and the marker give UTC times in ISO form, with a
`T` between the date and the time instead of a space (`YYYY-MM-DDTHH:MM:SS…`, the marker's with a final `Z`): compare
them with the drain time on the same UTC clock. In this order:

**1.** If DSE still runs after its drain (step 2 failed before stopping it), stop it first (`systemctl stop dse`). Write
nothing onto the node yet. Is HCD 2.0 on the node at all: the directory the staging unpacked it into (`<hcd>`, for
example `/opt/hcd`), whole or in part, or `/etc/systemd/system/hcd.service`? A copy unpacked elsewhere for a preflight
run only (such as section 1 item 0's `/tmp/hcd`) does not count, and an unpacked directory alone is not a start. If
neither is there, HCD 2.0 cannot have started since the drain: go to sub-step 4.

**2.** The evidence, before anything is copied onto the node. HCD 2.0 has not started since the drain when all of these
hold:
- as root, `TZ=UTC journalctl -u hcd --since "<drain time>"` shows no start of the unit: no `Started` line for it
  (`Started HCD 2.0.` or, on recent systemd, `Started hcd.service - HCD 2.0.`, from the unit's `Description` of step 3);
  `-- No entries --` is the expected output, and any other line needs a look. `journalctl` reads `--since` in the local
  time zone unless `TZ` says otherwise, and a user outside the `adm` and `systemd-journal` groups sees no entry of a
  system unit. A journal kept only in memory (no `/var/log/journal`) loses its entries at a reboot: if the node rebooted
  since the drain, rely on the other checks;
- `find <directories> -name 'system.log*' -newermt '<drain time> UTC'` lists no file, the directories being those of
  `CASSANDRA_LOG_DIR` (as step 3 set it) and `<hcd>/logs` (where a start outside systemd logs) that exist: leave out a
  directory that does not exist, and count only the file names `find` prints on its standard output (GNU `find` reads
  that time as a UTC date). Only HCD 2.0 should write these files: a file listed shows a start, unless its last dated
  line (`grep -E '^(ERROR|WARN|INFO|DEBUG|TRACE) ' <file> | tail -n 1`; for a `.zip`,
  `unzip -p <file> | grep -E '^(ERROR|WARN|INFO|DEBUG|TRACE) ' | tail -n 1`, or `gzip -dc` in place of `unzip -p`) is
  older than the drain, as a log rotation or a copy changes a file's modification time but not its lines;
- `<metadata_directory>/dse-upgrade-in-progress` is absent, holds no text, or says `since <timestamp>` with a timestamp
  earlier than the drain. HCD 2.0 writes it at its first start, with the text
  `DSE 6 in-place upgrade in progress on this node since <timestamp> …`, but only when the file does not exist yet: an
  empty one created by hand in step 3 stays empty after HCD 2.0 started, and one left by an earlier upgrade (section 4
  keeps it while any node runs HCD 2.0, and after the last rollback while the node may be upgraded again) keeps its
  earlier timestamp; so only a marker dated at or after the drain shows that HCD 2.0 started, and the other cases prove
  nothing by themselves.

If one of these shows a start, copy nothing for sub-step 3: go to the paragraph after it.

**3.** The preflight check, on the stopped node: `dsepreflight`, run as in section 1 item 0 (the tool only reads the
node's files), with `--json /tmp/preflight-wayback-$(hostname).json` (section
1 item 0's report is kept as it is), reports no `NODE_RAN_HCD` and no `COMMITLOG_VERSION`. Ignore the other findings,
but the check could not be made, and does not count, when the tool exits 2 (nothing inspected: a usage error, or
`the inspection failed: …`) or reports a `COMMITLOG_VERSION` that says `cannot list the commit log directory`, a
`COMMITLOG` note `no commit log directory at …` (a wrong commit log path), a `NOT_A_DSE_NODE` (a wrong or missing
metadata directory), an `INSPECTION_ERROR` of the commit log or the metadata directory, or an `UNREADABLE_INPUT`: fix
the tool's options (for example `--conf-dir`) or the permissions (run it as root or as DSE's OS user) and run it again;
if it still cannot inspect the node, stop and report. A rollback removes the files behind the two findings (section 4:
HCD 2.0's commit log segments and the import marker `metadata/nodes/.imported-by-hcd`), so they hold
on a node upgraded again too. Run the tool from a scratch directory with room for the unpacked tarball: the HCD 2.0
tarball file, which the staging keeps on the node, unpacked into, for example, `/tmp/hcd-check`, with
`JAVA_HOME=<jdk17> /tmp/hcd-check/tools/bin/dsepreflight`. If the node lacks the tarball file or JDK 17, copy them into
a scratch directory, JDK 17 as its tarball or its unpacked tree: from the staging host, or from another node through the
jump host, with `scp -rp <staging host>:<path> <scratch directory>` run on this node, pushed from a jump host, or
`tar -c … | ssh <this node> tar -x …` (do not assume `rsync`, or ssh between production nodes). Never copy another
node's `<hcd>`: an upgraded node's `logs/`, its `conf/` with its addresses, data center and rack, and its `data/` would
come along. Never write into `<hcd>` or `CASSANDRA_LOG_DIR`: they hold the evidence of sub-step 2, kept for the report,
and `<hcd>` is the staging.

**If sub-step 2 or 3 shows that HCD 2.0 started since the drain**, DSE must not start on this node (it refuses HCD 2.0's
commit log, step 3): a refusal at startup is handled as step 4 says (its text in appendix A; fix the setting and start
HCD 2.0 again); only if HCD 2.0 cannot be brought up, stop and report: section 4's steps 0 to 4 need a running HCD 2.0,
so the way back is then the upgrade owner's decision.

**4.** Then, as HCD 2.0 has not started since the drain: remove the marker if it holds no text and this node never ran
HCD 2.0 before this attempt (no `pre-hcd-<timestamp>` snapshot older than step 1's, and the upgrade owner's records of
earlier upgrades name no earlier upgrade of it). Keep it if it says `since <timestamp>` earlier than the drain (left by
an earlier upgrade), or if it is empty and the node ran HCD 2.0 at an earlier upgrade: such an empty marker was made by
hand after `Unable to write the DSE 6 upgrade marker` (appendix A.2), and HCD 2.0 does not fill it later. If
`/etc/systemd/system/hcd.service` exists, make sure HCD 2.0 cannot start on this node until it is upgraded again (with
`Conflicts=dse.service`, a `systemctl start hcd` would stop DSE without a drain and start HCD 2.0 on DSE's files): put
`/etc/systemd/system/hcd.service.d/rolled-back.conf` in place, containing `[Unit]` and `RefuseManualStart=yes` on two
lines, and run `systemctl disable hcd`, as section 4 step 4 does. Remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf` and run `systemctl daemon-reload`;
`systemctl show -p RefuseManualStart dse` must now print `RefuseManualStart=no`, and, if HCD 2.0's unit exists,
`systemctl is-enabled hcd` must answer `disabled` and `systemctl show -p RefuseManualStart hcd` must print
`RefuseManualStart=yes` (check it that way: never by starting it). Remove `/tmp/hcd-check` and any JDK copied for
sub-step 3 (keep the tarball file: the staging needs it). Check that `java -version` as DSE's OS user, and DSE's
`JAVA_HOME`, give the JDK and the value written down at the staging; otherwise set the `java` alternative back as the
staging says and restore DSE's `JAVA_HOME` to the value written down. Then `systemctl enable dse` and
`systemctl start dse`; wait until every node shows this node `UN` (P1) and its client port is open
(`nodetool statusbinary`; `nodetool enablebinary` if it is not running). Then remove the snapshot of step 1
(`nodetool clearsnapshot -t pre-hcd-<UTC timestamp>`), so that this attempt adds no second snapshot of its own (section
4 restores from the newest), and, as root, the copy of DSE's node metadata directory step 1 made with it
(`rm -r -- <copies>/pre-hcd-<UTC timestamp>`). The node was down from its drain: if that went past section 4's "Time
limit" (the hint window), say so in the report. Report to the upgrade owner, fix the cause, and upgrade the node again
from the staging (section 3), then 3a.

0. <a id="s3b-step0"></a>`nodetool disablebinary`, then wait 15 s (longer than `hints_flush_period`). List
   `<hints_dir>/*-v*.hints` and map the host id at the start of each name with `nodetool status`: files for DSE nodes —
   wait until they disappear (`Finished hinted handoff of file`); files for a host id not in the ring — stop; files for
   upgraded nodes — leave them for step 3b (DSE keeps them open: `nodetool truncatehints` cannot remove them). If you
   stop here, run `nodetool enablebinary`.
1. <a id="s3b-step1"></a>`nodetool flush`, then `nodetool snapshot -t pre-hcd-<UTC timestamp>` (the rollback restores
   `system` and `system_schema` from it); copy `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` aside. Then
   copy DSE's node metadata directory, `<metadata_directory>/nodes` (`nodes/local` and `nodes/peers`, and the
   `local.old`, `peers.old`, `local.txn` or `peers.txn` that an interrupted DSE write left), aside under the snapshot's
   name: the snapshot holds only the tables' sstables, and section 4 step 5 puts this copy back when `nodes/local` is
   missing, after a start outside the mode moved the directory to `nodes.migrated` (step 3). As root, in bash, with `m`
   DSE's metadata directory (`metadata_directory` in step 3) and `<copies>` an absolute path on the node's own disk,
   outside DSE's data, commit log, hints, saved caches and metadata directories (neither DSE, nor HCD 2.0, nor the
   removals of section 4 touch it), apart from section 4's `<quarantine>` (neither inside the other: the restore of
   section 4 takes a `pre-hcd-<timestamp>` directory in `<quarantine>` for an interrupted restore), the same for every
   upgrade of the node, so that section 4 finds the copy of the snapshot it restores *(not validated)*:
   ```
   snap=pre-hcd-<UTC timestamp>; m=<metadata_directory>; c=<copies>/$snap
   l() { (cd "$1" && find . \( -type d -printf '%p %y %m %u:%g\n' \) -o -printf '%p %y %m %u:%g %s\n' | sort); }
   same() { [ "$(l "$m/nodes")" = "$(l "$c/nodes")" ] && diff -r "$m/nodes" "$c/nodes"; }
   if [ -e "$c" ]; then if same; then echo "copied: $c/nodes"; l "$c/nodes"; else echo "STOP: $c exists and differs"; fi
   elif [ ! -f "$m/nodes/local" ]; then echo "STOP: no $m/nodes/local"
   elif ! { (umask 077; mkdir -p "$c") && cp -a "$m/nodes" "$c/nodes"; }; then echo "STOP: the copy failed: $c"
   elif ! same; then echo "STOP: the copy differs: $c"
   else echo "copied: $c/nodes"; l "$c/nodes"; fi
   ```
   `cp -a` keeps each file's mode, owner and times (run as root, it keeps the owner DSE runs as); the check compares the
   two directories' listings (path, type, mode, owner and group, and the size of each file; a directory's size depends
   on the file system, so it is left out) and their contents (`diff -r`). The block creates `<copies>` and each copy
   readable by root only (`umask 077`); an existing `<copies>` keeps its mode: make it readable by root only. It must
   print `copied:` and list `./local` and `./peers` with the owner DSE runs as; run once more, it compares the copy
   again and prints `copied:` if it still matches. The copy is taken while DSE runs, at the same point as the snapshot,
   so it matches the `system` tables the rollback restores; DSE may still rewrite a file of `nodes/` until its drain,
   and one rewritten during the copy fails the check. On "the copy failed", "the copy differs" or "exists and differs",
   `rm -r -- "$c"` (the copy only) and run it again. If it stops again, or on "no … nodes/local" (a wrong `m`, or DSE's
   node metadata elsewhere), undo step 1 and step 0 before reporting: `nodetool enablebinary`,
   `nodetool clearsnapshot -t "$snap"` (a snapshot left behind would count as an earlier upgrade in way back 4 and in
   section 4 step 5) and `rm -r -- "$c"` if it exists; then stop and report. Keep the copy as long as the snapshot: way
   back 4 above removes both.
2. <a id="s3b-step2"></a>DSE's hints for other nodes delivered (no `*-v*.hints` file left in the hints directory but
   those of step 0 for upgraded nodes), then `nodetool drain`, check that it succeeded (it exits 0 and `system.log`
   shows `DRAINED`), write down its UTC time with `date -u '+%Y-%m-%d %H:%M:%S'` once it returns and keep it with this
   step's notes ("A failure after the drain, before HCD 2.0 starts" above needs it; do not take it from DSE's `DRAINED`
   line, as DSE's log may use local time), and stop DSE.
3. <a id="s3b-step3"></a>Make sure DSE cannot start on this node again: `systemctl disable dse`, then create
   `/etc/systemd/system/dse.service.d/hcd-upgraded.conf` containing
   ```
   [Unit]
   RefuseManualStart=yes
   ```
   and run `systemctl daemon-reload`; `systemctl show -p RefuseManualStart dse` must now print `RefuseManualStart=yes`
   (check it that way, not by starting DSE). DSE must never start on a node that runs HCD 2.0: it refuses HCD 2.0's
   commit log (`Unsupported commit log version 7`) and the two processes would share the data directories.
   (`systemctl mask dse` fails when the unit file lives in `/etc/systemd/system`, as with tarball installs; the drop-in
   works for any install.) HCD 2.0 is already unpacked, owned by the OS user DSE runs as, and JDK 17 is on the node
   (section 3, "Staging, before 3a"); check again `<jdk17>/bin/java -version`. If either is missing, put it there now
   from the sources the way back's sub-step 3 names (the HCD 2.0 tarball file from another node or the staging host,
   unpacked into `<hcd>` and owned by the OS user DSE runs as, as the staging says; JDK 17 as its tarball or unpacked
   tree, never as a package, which can change DSE's JDK: see the staging); only if that fails, see "A failure after the
   drain, before HCD 2.0 starts" above. Create a systemd unit `/etc/systemd/system/hcd.service` (change `User`, `Group`,
   `JAVA_HOME` and the paths to the node's; `MAX_HEAP_SIZE` and `HEAP_NEWSIZE` as DSE's heap settings, or leave them out
   and HCD 2.0 sizes the heap itself; `system.log` is written to `CASSANDRA_LOG_DIR`, `/opt/hcd/logs` when it is not
   set; create the directory, a directory of its own, not DSE's, owned by that user). If an earlier rollback or the way
   back above left `/etc/systemd/system/hcd.service.d/rolled-back.conf`, remove it first. The unit:
   ```
   [Unit]
   Description=HCD 2.0
   After=network-online.target
   Wants=network-online.target
   Conflicts=dse.service

   [Service]
   Type=simple
   User=cassandra
   Group=cassandra
   Environment=JAVA_HOME=<jdk17>
   Environment=CASSANDRA_LOG_DIR=/var/log/hcd
   Environment=MAX_HEAP_SIZE=<DSE's -Xmx, e.g. 8G>
   Environment=HEAP_NEWSIZE=<DSE's -Xmn, e.g. 2G>
   ExecStart=/opt/hcd/bin/cassandra -f
   SuccessExitStatus=143
   KillMode=mixed
   TimeoutStopSec=600
   LimitNOFILE=100000
   LimitMEMLOCK=infinity

   [Install]
   WantedBy=multi-user.target
   ```
   then `systemctl daemon-reload`. Do not enable the unit yet: a reboot would start HCD 2.0 before its configuration
   below is done. Step 4 enables and starts it (`systemctl enable --now hcd`); it is stopped, after a successful drain,
   with `systemctl stop hcd`. In HCD 2.0's `conf/cassandra.yaml`, carry the node's settings from DSE's (the table
   "DSE yaml -> HCD yaml" below: `cluster_name`, `num_tokens`, the addresses and ports (`storage_port` as DSE's, the
   same on every node, with or without internode TLS: an upgraded node gives every address of a pre-4.0 message, which
   carries no port, its own `storage_port`, the coordinator of a forwarded write included), the seeds, the snitch and
   `cassandra-rackdc.properties` (with an EC2 snitch: `ec2_naming_scheme=legacy` and DSE's `dc_suffix`, section 1 item
   0), the security classes, `internode_compression`, `client_encryption_options`, `cdc_raw_directory`, and with
   internode TLS `server_encryption_options` and `ssl_storage_port`, see "Internode TLS" below) and set these keys where
   the shipped file has them (do not add a second copy: some are already set, `uuid_sstable_identifiers_enabled: true`
   and `storage_compatibility_mode` among them, so change them in place; others are commented out, among them the
   directories below, `cdc_raw_directory` and the `sstable:` block, so uncomment them;
   the shipped file names `paxos_variant` only in a comment: add `paxos_variant: v1`, or leave it out, v1 being the
   default):
   ```
   storage_compatibility_mode: DSE_6_9
   sstable:
     selected_format: bti
   uuid_sstable_identifiers_enabled: false
   paxos_variant: v1
   data_file_directories: [<DSE's data directories>]
   commitlog_directory: <DSE's commit log directory>
   hints_directory: <DSE's hints directory>
   saved_caches_directory: <DSE's saved caches directory>
   metadata_directory: <DSE's metadata directory, the one holding nodes/local and nodes/peers>
   ```
   (`DSE_6_8` on DSE 6.8, `DSE_6_9` on DSE 6.9: the preflight's `storage_compatibility_mode to set`, section 2; nothing
   checks it against the DSE release). That one setting turns the DSE 6 mode on; there is no other mode setting. In the
   DSE 6 mode the node refuses any Paxos variant other than v1 (section 6). Leave `flush_compression` unset (commented
   out in the shipped file, which means `fast`), or set it to `fast` or `table`: in the DSE 6 mode the node refuses
   `adaptive` and `none`, which flush some tables' sstables with compressors DSE 6 is not known to read (appendix A.1).
   Nothing to add in `conf/jvm-server.options`: no `-Dcassandra.trie_index_format_version` (no SAI line either: section
   2). The DSE 6 mode sets `bb` itself when the property is absent (an INFO says so) and refuses any other value
   (appendix A.1). The validated runs set the property to `bb`, as an earlier version of this runbook asked; such a line
   is harmless while the mode is on and is removed at the switch to `UPGRADING` (F2), after which new sstables take the
   default trie version: a node that started in `UPGRADING` cannot go back to the DSE 6 mode anyway (section 5). The
   node writes `<metadata_directory>/dse-upgrade-in-progress` at its first start in the DSE 6 mode (`Wrote the DSE 6
   upgrade marker <path>`); it may also be created by hand before the start, with the line `DSE 6 upgrade in progress`,
   which the release check of appendix A.1 reads. Set `storage_compatibility_mode` to `DSE_6_8` or `DSE_6_9` before the
   first start: a start without it (`HCD_1`, the shipped value, or any other) imports DSE's `nodes/local` and
   `nodes/peers` like the files of an HCD 1.x node and then moves `<metadata_directory>/nodes` to
   `<metadata_directory>/nodes.migrated` (early in the start, during its startup checks, so also when the start fails
   later); DSE, after a rollback, does not find its node metadata there, and section 4 step 5 puts back the copy of step
   1. Nothing refuses such a start unless the upgrade marker exists (made by hand, or left by an earlier upgrade): then
   it is refused with `storage_compatibility_mode is HCD_1 but the DSE upgrade marker <path> exists: …` (appendix
   A.2) before it imports or moves anything. Otherwise the next start in the DSE 6 mode is refused
   once that start wrote files DSE cannot read (appendix A.2). Do not change the seed list (section 3, "Seeds"). With
   several data centers: the node keeps the data center and rack DSE recorded in its `nodes/local`
   (`cassandra-rackdc.properties` as DSE had it, `prefer_local` included, with `GossipingPropertyFileSnitch`: the snitch
   the preflight names); with `Ec2Snitch` or `Ec2MultiRegionSnitch`, `ec2_naming_scheme=legacy` and DSE's `dc_suffix`
   (section 1 item 0), and with `Ec2MultiRegionSnitch` the private and broadcast addresses as DSE had them *(several
   data centers: not validated; never run on EC2, nor with `prefer_local` and two addresses per node)*.

   **DSE yaml -> HCD yaml.** The preflight prints only `storage_compatibility_mode to set: <mode>`; the rest of the
   configuration is carried by hand from DSE's `cassandra.yaml`, `dse.yaml` and `cassandra-rackdc.properties`:

   | DSE | HCD 2.0 `conf/cassandra.yaml` (or `cassandra-rackdc.properties`) |
   |---|---|
   | `cluster_name`, `num_tokens`, `initial_token`, `allocate_tokens_for_local_replication_factor`, `partitioner`, `seed_provider`, `listen_address`, `listen_interface`, `broadcast_address`, `rpc_address`, `storage_port`, `ssl_storage_port`, `native_transport_port`, `saved_caches_directory`, `cdc_raw_directory`, `internode_compression`, `client_encryption_options.enabled` | the same keys, the same values |
   | no `num_tokens` | `num_tokens:` the number of tokens the node owns (`nodetool info -T` on DSE): a node does not start with another number (`IDENTITY_MISMATCH`) |
   | `data_file_directories`, `commitlog_directory`, `hints_directory`, `metadata_directory` (DSE's defaults when unset: `/var/lib/cassandra/data`, `…/commitlog`, `…/hints`, `…/metadata`) | the same directories, as in the block above |
   | `native_transport_address`, `native_transport_broadcast_address` | `rpc_address`, `broadcast_rpc_address` |
   | `authenticator: …DseAuthenticator` with `authentication_options.enabled: true` (internal scheme) / `false` | `PasswordAuthenticator` / `AllowAllAuthenticator` |
   | `authorizer: …DseAuthorizer` with `authorization_options.enabled: true` / `false` | `CassandraAuthorizer` / `AllowAllAuthorizer` |
   | `role_manager: …DseRoleManager` (mode internal) | `CassandraRoleManager` |
   | another authenticator, authorizer or role manager | the same class, its jar built against HCD 2.0 in `lib/` (`UNSUPPORTED_AUTH_CLASS`) |
   | no `endpoint_snitch` (DSE runs `DseSimpleSnitch`), `DseSimpleSnitch`, another `com.datastax.bdp` snitch, or `DseDelegateSnitch` without `delegated_snitch` | `GossipingPropertyFileSnitch`, with `dc=` and `rack=` of `nodes/local` (`nodetool status`) in `cassandra-rackdc.properties` |
   | `DseDelegateSnitch` with `delegated_snitch: X` in `dse.yaml` | `X` |
   | a snitch HCD 2.0 has | the same, with DSE's `cassandra-rackdc.properties`, whose `dc`/`rack` must be those of `nodes/local` |
   | `Ec2Snitch`, `Ec2MultiRegionSnitch` (directly or delegated) | the same; in `cassandra-rackdc.properties` `ec2_naming_scheme=legacy` and DSE's `dc_suffix` line copied as it is |
   | `audit_logging_options` enabled in `dse.yaml` | `audit_logging_options` in `cassandra.yaml` (`AUDIT_LOGGING`) |
   | values encrypted by `config_encryption_active: true` | the decrypted values (`CONFIG_ENCRYPTION`) |
   | `server_encryption_options` | see "Internode TLS" below |

   **Internode TLS** (DSE's `server_encryption_options.internode_encryption` other than `none`; validated in one data
   center, and in two with `dc`, `rack` and `all`, section 0; the same settings on every node of every data center):
   carry the keys DSE sets in `server_encryption_options` under the names HCD 2.0 accepts (`internode_encryption`,
   `optional`, `require_client_auth`, `require_endpoint_verification`, `keystore`, `keystore_password`, `truststore`,
   `truststore_password`, `store_type`, `protocol`, `accepted_protocols`, `cipher_suites`, `algorithm`), not the block
   as it is: HCD 2.0 refuses to start on a key it does not have, with its configuration loader's own message. DSE's
   `keystore_type` and `truststore_type` become one `store_type` for both stores: both set and equal (case ignored), set
   `store_type` to that type; set and different, or only one set while the other store is of another type, convert one
   store to the type of the other first. Leave out `enable_legacy_ssl_storage_port` (HCD 2.0 would read it as
   `legacy_ssl_storage_port_enabled`), and every key DSE's file sets to no value (HCD 2.0 refuses no value for
   `keystore`, `truststore`, `store_type`, `internode_encryption` and the booleans; an empty password or `algorithm` is
   the same as no key). Give the keystore and truststore absolute paths (a relative path is resolved from the directory
   the process starts in, which need not be the same for DSE and HCD 2.0). Carry `ssl_storage_port` with DSE's value
   (7001 by default in both products). Keep `legacy_ssl_storage_port_enabled: false` (the default; `true` also works
   but is not needed: with it the socket on `ssl_storage_port` is opened the upstream way, without the INFO line of step
   4, and a DSE node whose version is not known is dialled on `ssl_storage_port`). Nothing changes on DSE at the upgrade
   (on DSE 6.9, section 1 has set `enable_legacy_ssl_storage_port: true` on every DSE node, a required setting for a
   rollback: leave it. If a DSE node lacks it, report to the upgrade owner before this upgrade; it can be set in the
   mixed phase too, with a restart of that DSE node as "Stopping a node" says; validated with one node upgraded).
3b. <a id="s3b-step3b"></a>Do not delete DSE's hints files: HCD 2.0 delivers them as they are, in place, to upgraded
   and DSE nodes alike, from its first start (step 4), and never rewrites them (step 4, "DSE's hints files").
4. <a id="s3b-step4"></a>Start it and enable it at boot (`systemctl enable --now hcd`). Expected at this first start:
   the WARN `Running in storage_compatibility_mode DSE_6_8: the node writes trie bb sstables with numeric generations
   and speaks the pre-4.0 dialect with DSE 6 peers` (`DSE_6_9` on DSE 6.9; appendix A.1) and, for each DSE commit log
   segment, the INFO `Deleted DataStax Enterprise 6 commit log segment <file>, read at the start; any mutations of
   unknown tables were skipped` (appendix A.10). A DSE mutation that also writes a DSE-only table of the same keyspace
   and partition (a batch over both) is skipped whole, its writes to the known tables included, and the segment is
   still deleted: repair those tables at F3. Read `system.log` and any `system.log.*.zip` rotated since the upgrade
   started (HCD 2.0 logs in UTC).

   **DSE's hints files.** In the DSE 6 modes only, HCD 2.0 dispatches DSE's hints files
   (`<host id>-<ts>-v1.hints`) in place, as it dispatches its own (`<host id>-<ts>-2.hints`), to DSE and upgraded nodes
   alike: a delivered file logs the standard `Finished hinted handoff of file <host id>-<ts>-v1.hints to endpoint
   /<peer>: <host id>` and `Deleted hint file <host id>-<ts>-v1.hints`, within about a minute for each target that is
   up. A DSE file without its `-Statistics.hints` companion (DSE stopped while writing it) loads silently; its hints are
   not counted in the `HintsOnDisk` metric. A DSE file is never rewritten, so after a rollback one not (fully) delivered
   is still there for DSE, and its delivered hints may be delivered twice (section 4). What can happen to a DSE file:
   - a file cut short in its last record (DSE stopped while writing it) is delivered up to the cut, with the standard
     WARN `Unexpected EOF replaying hints …`, then deleted;
   - hints of a table or a column this node does not know (a DSE-only table, such as
     `system_distributed.nodesync_status`, or one dropped on DSE while the hints waited) are skipped:
     `Skipped <t> hints of unknown tables and <c> of unknown columns in DSE 6 hints file <file>; last: <last>` (at most
     once a minute per file). A skipped hint of an unknown column is a lost write: repair that table after the switch
     to `UPGRADING` (F3); one of a DSE-only or dropped table needs nothing, but a hint that also writes a known table of
     the same keyspace and partition (a batch over both) is skipped whole, its writes to the known table included:
     repair that table at F3 too. Hints are decoded, and so skipped, only when the file's messaging version differs from
     the connection's: in practice only for an upgraded node;
   - a file that cannot be dispatched at all (compressed or encrypted, a `-v1` name with another version, a header
     failing its checksum, cut in its header or its parameters) stays in place: `Left DSE 6 hints file <path> in place,
     it cannot be dispatched: <reason>`, at every start. A read error in the middle of a dispatch (a damaged record, a
     hint that does not decode) marks the file corrupt and leaves it in place, never with the disk failure policy:
     `Marked DSE 6 hints file <file> as corrupt, left in place: <cause>`; it is tried again at the next start. Either
     way P7 fails while the file is there: report it to the upgrade owner; `nodetool truncatehints <address>` deletes it
     with every other hint for that target, whose writes the repair after the switch to `UPGRADING` (F3) then brings;
   - a file for a host id not in the ring stays on disk, undelivered (`nodetool listpendinghints` lists that host id
     with `Unknown` as address, rack, DC and status): remove it with `nodetool truncatehints` once the upgrade owner
     agrees (`auto_hints_cleanup_enabled` removes it too).
   Before the switch to `UPGRADING` (section 5, F1) no DSE hints file may be left on any node: `find <hints_dir>
   -name '*-v1.hints'` prints nothing (its `-Statistics.hints` and `.crc32` companions, when DSE wrote them, go with
   it); a DSE file still there when the node leaves the DSE 6 mode is no longer loaded. *(Delivery in place, the cut
   file and the skipped hints: unit and in-JVM tests only.)*

   Then expect in its `system.log`: `DSE compatibility mode: connecting to the DSE peers [<peers>] with the pre-4.0
   handshake`. Check `nodetool status` (all `UN`) on this node and on a DSE node, and `nodetool compatstatus` (every DSE
   node listed under `DSE peers`). No ERROR `Batch <id> (messaging version <v>) cannot be decoded; …` (section 6). With
   internode TLS (with `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other than `storage_port`),
   expect at start the INFO `DSE compatibility mode: also listening with TLS only on <address> (ssl_storage_port) for
   DSE nodes` (one per listening address). With `internode_encryption: rack` or `dc` and `require_client_auth: true`
   carried from DSE, expect the upstream WARN `Setting require_client_auth is incompatible with 'rack' and 'dc'
   internode_encryption values. It is possible for an internode connection to pretend to be in the same rack/dc by
   spoofing its broadcast address in the handshake and bypass authentication. …` (several lines at each start): the
   client certificate is not checked for a peer that claims this node's rack or data center. It is a warning, not a
   refusal: keep the settings carried from DSE (with `all` it does not appear; DSE's own behaviour here is not known).
   This node may log refused or failed connections to a DSE 6.8 node whose version it does not know yet (no gossip state
   of it and no DSE release stored for it, which is rare: the stored releases come from DSE's `nodes/peers`), for a few
   seconds, until that node's gossip arrives (each attempt chooses the port again). If the node refuses to start, look
   its text up in appendix A.

   Also expected, at this start or at every start, with nothing to do (all WARNs): `Guardrails value "" for
   write_consistency_levels_disallowed does not contain "ANY". …` (the guardrail setting of the shipped configuration,
   harmless); `Found unknown system directory system.range_xfers …` and `… system.nodesync_checkpoints …` (DSE's tables
   HCD 2.0 does not have); `Ignoring incremental node sync metadata … as it is not supported`; `Origin of <n> sstables
   is unknown or doesn't match the local node; commitLogIntervals for them were ignored`, for the sstables DSE's
   zero-copy streaming wrote; `Unable to determine block size for commit log directory: …`, an exception of the base
   that it catches (for example on an LVM volume; the start goes on); `JMX is not enabled to receive remote connections.
   …` (the shipped configuration enables local JMX only, which `nodetool` on the node uses); `No DSE peers found: once
   every node runs this software, delete the DSE upgrade marker <path> and restart the node with
   storage_compatibility_mode UPGRADING`, at the start of a node with no DSE node left, a single node or the last node
   of the cluster (seen on DSE 6.9.26 on both; the switch to `UPGRADING` of section 5 follows once every node runs HCD
   2.0); and, for proxy grants, the WARN of "Security first", rule 2, `Ignoring the unknown permission 'PROXY.LOGIN'
   granted to role '<role>' on '<resource>' in system_auth.role_permissions; …`.
5. <a id="s3b-step5"></a>Expected on the DSE nodes whose seed list names the upgraded node, once per reconnection: `WARN
   ... Seed gossip version is 11; will not connect with that version` (with no upgraded seed, DSE does not log it). Not
   expected here: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report it (a node rolled
   back to DSE logs it at most once per upgraded node at its DSE start, which is expected there: section 4; every DSE
   node logs it while a tool of this software, such as a refused `sstableloader`, contacts the DSE nodes, which is
   expected too).
6. <a id="s3b-step6"></a>After a DSE node restarts, an upgraded node can show it `DN` after the DSE node itself reports
   NORMAL: for a few seconds in most restarts, and up to a few minutes for a DSE seed restarted while every other seed
   it lists ran HCD 2.0 (an echo request that failed or expired is sent again, with no log line at the default log
   levels). Wait until every upgraded node shows it `UN` before the next step of this procedure. A DSE node that stays
   `DN` on an upgraded node while `nodetool gossipinfo` shows it NORMAL with a growing heartbeat is not expected:
   collect `debug.log` of both nodes and report it. Disable NodeSync on the restarted DSE node again if its
   `cassandra.yaml` lacks `enabled: false` under `nodesync:` (section 1 item 3).
6b. <a id="s3b-step6b"></a>On a DSE node: `nodetool gossipinfo` shows the upgraded node with
    `DSE_GOSSIP_STATE ... "dse_version":"6.8.1"`; `system.log` shows one
    `Detected DSE version downgrade of a node to DSE version 6.8.1` WARN when the first upgraded node appears (expected;
    none while another upgraded node already runs: the lowest DSE version that node sees does not change), and
    `Endpoint grouping range read will be disabled` (expected). Do not wait for the second line: on DSE 6.9.26 it can
    come minutes after the upgraded node came up, on every DSE node at about the same time, and DSE-coordinated SAI
    queries that ran then passed, with no `Cannot write message … to legacy node` line on the DSE nodes; after a
    rollback and a re-upgrade it can come within a second of the gossip event. With several data centers, the same on
    the DSE nodes of every data center. When DSE switches endpoint grouping off is not known *(not validated)*.
    `SELECT peer, dse_version FROM system.peers` shows 6.8.1 for the upgraded node. Drivers that read `system.peers`
    through a DSE node see that node as DSE 6.8.1; keep them pinned to protocol V4. If 6.8.1 cannot be used, start the
    upgraded nodes with `-Dcassandra.storage_compatibility_mode.dse_version=none` and every DSE node with
    `-Ddse.disable_endpoint_group_range_reads=true` (rolling restart), otherwise SAI queries coordinated by DSE fail.
    During the mixed phase, `nodetool gossipinfo` on an upgraded node shows DSE's own states under this software's names
    for their ordinals (`X_11_PADDING` for `DSE_GOSSIP_STATE`, `X2` to `X7` for DSE's ports and schema compatibility
    version), and DSE's `system.peers` keeps for an upgraded node the `server_id`, `jmx_port`, `storage_port_ssl` and
    `native_transport_port_ssl` it stored when the node ran DSE (no longer gossiped): both expected.
6c. <a id="s3b-step6c"></a>At any point of the mixed phase (a condition to watch for, not a check of each node), an
   upgraded node can show another upgraded node `DN` for minutes while `nodetool gossipinfo` there shows it NORMAL with
   a growing heartbeat. An upgraded node sends an unanswered or failed echo request again to any peer, and such a view
   is not expected: an echo answer delayed past its request's expiry, made on purpose, left the peer `DN` only until the
   node marked it up seconds after the delay ended, without a restart *(not validated beyond that test made on
   purpose)*. Then: collect `debug.log` of both nodes first. Only while every other node shows every node `UN` (a
   restart while another replica is down can cost a quorum), restart the upgraded node that shows the other `DN`, as in
   "Stopping a node", and wait until every node shows every node `UN`, the restarted node included and shown `UN` by the
   others; while it is down, requests that need it as a replica can fail as for any stopped node. If the view stays
   after the restart, stop and report. Report it with the logs in every case.
7. <a id="s3b-step7"></a>Gate before the next node: P1 and P2 on every node of every data center; table counts at ALL
   and, with several data centers, at `LOCAL_QUORUM` through a node of each data center (all equal); P7 on the new node
   with one line under `DSE peers` per remaining DSE node of every data center; no `Unexpected error while negotiating
   internode protocol handshake` on any DSE node since step 0 (other than the lines section 4 expects on a node rolled
   back to DSE, at its DSE start, and those of a tool of this software that contacts DSE nodes, such as a refused
   `sstableloader`); monitoring green in every data center, with only this node briefly unavailable; the hints check of
   "Expected load" below on every DSE node of every data center. Wait at least one minute before the next node.

<a id="s3b-auth-start"></a>**Starting an upgraded node while other replicas are down.** The check of DSE's access
controls at startup reads the schema and this node's own replica of `system_auth.role_permissions` only, before the node
joins: it needs no other node, so an upgraded node starts while other replicas are down. The start itself needs one live
node to gossip with: with every other node down, a node that is not a seed fails with `java.lang.RuntimeException:
Unable to gossip with any peers` (the shadow round of the stock start), so in a whole-cluster restart a seed starts
first. The other replicas are covered by the preflight of each DSE node (section 1 item 0) and by the rule that no grant
changes after it ("Security first", rule 4). Logins and permission checks, on the other hand, read `system_auth` at
`auth_read_consistency_level` (`LOCAL_QUORUM` by default): with too few replicas of the node's data center up they fail
until enough are back, which the three replicas section 1 item 7 recommends rule out for a data center of three nodes or
more. A schema without `system_auth.role_permissions` is not checked (`No system_auth.role_permissions in the schema: no
DSE grant to check`). *(The single check at startup: unit and in-JVM tests only.)*

<a id="s3b-seeds"></a>**Seeds** (precaution, partly validated). Do not change seed lists during the mixed phase and,
where possible, upgrade the seed nodes last, so that a DSE node that restarts still finds a DSE seed; with several data
centers, the seeds of each data center go last in it (section 1, step 4b of the order of work). Validated with every
node a seed (one data center) and with one seed per data center, the first node of each (two data centers). A DSE node
that is itself a seed, listing itself and two seeds that ran HCD 2.0, restarted and rejoined (DSE 6.9.26): its shadow
round got an answer from an upgraded seed. An upgraded node then showed it `DN` for up to a few minutes, longer than
the DSE node's own view (step 6): wait for `UN` in every upgraded node's view before the next node. Not tested: a DSE
node that is not itself a seed restarted while every seed it lists runs HCD 2.0, and a rollback (section 4) in that
state. From DSE's code (the Apache Cassandra 3.11 rule), such a node leaves its shadow round on the first answer of any
upgraded seed that is not itself in a shadow round, so only seeds that do not answer at all (down, unreachable) leave
it without gossip: it then aborts its start with `Unable to gossip with any peers` after about 60 s *(inferred, not
tested)*. A DSE node that does not finish starting because it cannot gossip with its seeds: report it and keep it
stopped. With several data centers, validated: a DSE node that is not a seed rolled back while its data center's seed
ran HCD 2.0 and the other data center's seed ran DSE rejoined. A DSE node started while every seed it lists runs HCD
2.0 is not validated, as above: with seeds of every data center in every node's seed list, the seeds last in each data
center and one data center at a time, it can happen only after the last seed's upgrade, for a node rolled back then; a
seed list that names only seeds of data centers that come earlier in the order brings it sooner, so check every node's
seed list when writing down the order (section 1, step 4b of the order of work) and report such a list to the upgrade
owner before the first upgrade.

<a id="s3b-load"></a>**Expected load during the mixed phase.** DSE nodes ask upgraded nodes for their schema; upgraded
nodes answer with no schema and count it in `nodetool compatstatus` (`schema pull (answered with no schema)`). Expect a
few per DSE node at each node start (an upgraded node counts about three per DSE node of either data center at its
start, and none afterwards); the requests come with node starts, restarts and upgrades. Each pull is cheap (the upgraded
node logs one INFO line at most every 10 minutes and otherwise only counts them), but the total grows with the number of
DSE nodes times the number of upgraded nodes. Upgrade large clusters without long pauses between nodes. DSE also keeps
the hints it holds for upgraded nodes (it sends hints only to peers with its own schema version) until that DSE node is
itself upgraded: its first HCD 2.0 start delivers them in place (step 4, "DSE's hints files"). DSE writes hints for an
upgraded node while it sees the node down (its switch, any later restart or conviction) and, while the node is up, for
each write DSE coordinates that times out on it. With the required DSE releases (section 1, "Required DSE release": they
have the persistent hint window, `hint_window_persistent_enabled`, true by default) and DSE's defaults for
`hinted_handoff_enabled`, `hinted_handoff_disabled_datacenters` and `max_hint_window_in_ms`, a DSE node stops writing
hints for an upgraded node about three hours after the oldest hint it holds for it (`max_hint_window_in_ms`, 10800000 by
default, counted from the oldest stored hint), even while the node is up. It holds those hints, never delivers them
while the node runs HCD 2.0, and usually wrote the first while the node was down for its upgrade, so count about three
hours from that node's stop. After that, a write through a DSE coordinator that times out on that node reaches it only
through read repair or the repair after the switch to `UPGRADING` (F3); reads at `QUORUM` are not affected; reads at
`ONE` or `LOCAL_ONE` served by that node can miss it. DSE has no limit on the hints it stores per node, so what it holds
for an upgraded node is about three hours of the hints it writes for it: small on a healthy cluster (tens of KB per DSE
node for each switch, the writes missed while the node was down), larger if an upgraded node is overloaded, pauses or is
slow to reach (older DSE releases are out of scope for this reason: section 0). On every DSE node, at each gate of step
7 and at the end of a rollback (section 4), check the hints directory (`hints_directory` in DSE's `cassandra.yaml`) and
the free space of its file system. With several data centers upgraded one at a time, every DSE node of the data centers
still on DSE holds such hints for every node of the data centers already upgraded, until it is upgraded itself (the last
DSE node holds one file per upgraded node): check the DSE nodes of every data center. The commands:
```
du -sh <hints_dir>
ls -l <hints_dir> | grep -E ' <host id>-[0-9]+-v[0-9]+\.hints$'
df -h <hints_dir>
```
with the host id of each upgraded node from `nodetool status` (DSE 6.9.26's nodetool has no `listpendinghints`);
the `ls` line lists the hints files DSE holds for that node (not their `-Statistics.hints` and `.crc32` companions), and
prints nothing when there are none. A size that keeps growing fast between checks means writes keep timing out on an
upgraded node, and a file system short of space puts the DSE node at risk: report either to the upgrade owner.

Do not change `max_hint_window_in_ms`, `hint_window_persistent_enabled` or `hints_compression` on DSE during the upgrade
(a DSE rolling restart; not validated).

<a id="s3b-hints"></a>**Hints to DSE nodes.** On each upgraded node, watch `system.log` for `Hints not acknowledged by
DSE node <node>: <n> in file <file>; see RUNBOOK-REFERENCE.md "Hints to DSE nodes"` (at most every 10 minutes per DSE
node). A DSE node does not acknowledge a hint it drops (DSE drops, without an answer, a hint it cannot apply, such as
one of a table it does not know), and it loses the acknowledgements of a whole file while NodeSync makes it close its
connections to upgraded nodes. Such a file is not finished: it is sent again from the page that was not acknowledged.
Causes, in order:
- the DSE node was down, restarting or overloaded: once is harmless, the file is sent again;
- NodeSync runs on that DSE node: it logs `Cannot write message READS.NODESYNC ... to legacy node`, and the upgraded
  node logs `Finished hinted handoff of file <file> to endpoint /<peer>: <host id>, partially` every few seconds; the
  hints are applied but not acknowledged: turn NodeSync off on every DSE node as section 1 item 3 says (the yaml key
  included), and the file finishes; do not truncate its hints;
- hints DSE drops: of a table that DSE node does not know (dropped on DSE, or created on HCD 2.0 against section 1
  item 5), with data it cannot validate, or for a range it no longer owns when it is set to reject such hints: never
  acknowledged, so the WARN repeats across 10-minute periods for the same file, and the hints behind them wait until
  they expire (the smallest `gc_grace_seconds` of their tables, capped by `-Dcassandra.maxHintTTL`) or that DSE node is
  upgraded (HCD 2.0 acknowledges the hints it drops).

When the WARN repeats for the same file and NodeSync is off, check that DSE node (down or overloaded: `nodetool status`,
`nodetool tpstats` and `system.log` on it) and the messaging log of the upgraded node first: any page that fails or
times out gives the WARN, not only a hint DSE drops. With both nodes and the connection between them healthy, the hints
behind a dropped hint wait until it expires; to give them up instead, `nodetool truncatehints <address>` on the upgraded
node deletes all the hints pending for that node, not only that file's, and the repair after the switch to `UPGRADING`
(F3) brings their writes to it.

<a id="s3b-tools"></a>**Offline sstable tools** on an upgraded node (`sstabledump`, `sstablemetadata` and the others of
`<hcd>/tools/bin`): run them with HCD 2.0's `conf/cassandra.yaml`, the one of the DSE 6 mode: the tools follow its
`storage_compatibility_mode`. With it the transaction logs they write are named for DSE (`bb_txn_compaction_<id>.log`,
whatever the operation), which DSE completes at its start after a rollback, and the SAI index files they write have the
version of section 2; with another configuration the logs would be named `bti-…` and DSE would ignore them (section 4).
A client that writes sstables and reads no `cassandra.yaml` (`CQLSSTableWriter`) writes what the mode writes only with
`-Dcassandra.client.storage_compatibility_mode=DSE_6_8` (or `DSE_6_9`). `sstableloader` streams existing files: during
the upgrade an upgraded node refuses each of its stream sessions, and a DSE node may accept it (section 1 item 5,
appendix A.7). `CQLSSTableWriter` run with the property computes an expiration as an upgraded node does, at most
2038-01-19T03:14:06+00:00 since `bb` holds 32-bit deletion times: by default a TTL that expires later is refused
(`Request on table <keyspace>.<table> with [default ]ttl of <n> seconds exceeds maximum supported expiration date of
2038-01-19T03:14:06+00:00. …`, `default ` for a table's default TTL), and with
`-Dcassandra.expiration_date_overflow_policy=CAP` (or `CAP_NOWARN`) it is capped at that date. `sstableloader` streams
the expirations of its files as they are, and the offline tools take no TTL.

**Map-entry range predicates** (`map_col['key'] > ...`) are refused by an upgraded coordinator in the DSE 6 mode, until the switch to
`UPGRADING`, although DSE accepts them; `=` on map entries works. So are the other read features the pre-4.0 dialect cannot carry (appendix A,
"Reads").

**Reads during the mixed phase.** A filtered read above CL ONE that involves a DSE replica can miss a row whose
matching values were written to different replicas by separate partial updates, as on DSE itself.

**Serial reads under contention.** An upgraded node can answer a contended `SERIAL` or `LOCAL_SERIAL` read with a
`WriteTimeout` (write type `CAS`) where DSE answered a `ReadTimeout`: a known limitation, see section 0.

## <a id="s4"></a>4. Rolling a node back to DSE

<a id="s4-time"></a>**Time limit.** A node rolled back stays down from its drain (step 4) until DSE starts on it. Keep
that time under the hint window of the other nodes (`max_hint_window: 3h` on HCD 2.0 and `max_hint_window_in_ms:
10800000` on DSE by default): past it they stop storing hints for the node, and it misses the writes of the rest of its
downtime until a repair. Reads at `QUORUM` are not affected; reads at `ONE` through that node can miss those writes. A
DSE node (with the required releases, which have the persistent window: section 3b, "Expected load") counts the window
from the oldest hint it holds for the node rolled back, and for a node that ran HCD 2.0 that hint usually dates from its
upgrade: if the node ran HCD 2.0 for more than about three hours, the DSE nodes stopped hinting it before this rollback,
and the writes they coordinate during its downtime wait for a repair as well. So the 3 h margin holds for the upgraded
nodes' hints only. During the mixed phase that repair is refused: it comes with F3 (section 5), or, if the upgrade is
abandoned and every node runs DSE again, with the repair on DSE of section 0 (which skips any table whose NodeSync flag
is on: section 1 item 6 turns them off). If no node runs HCD 2.0 any more after this rollback (the last rollback),
repair on DSE as soon as P1 holds on every node after DSE starts (only after the restart of every DSE node at the end of
this section): the full repair of section 1 item 6, `nodetool repair -full -pr` and `nodetool repair -full -pr
system_distributed` on every node in turn (with several data centers, every node of every data center, one data center
after the other), with the flags still off. Every command must exit 0: `nodetool repair` stops at the first keyspace
whose repair fails, so a failed command leaves the keyspaces after it unrepaired from that node; deal with the cause,
then, with P1 on every node, run the whole command again on that node (the end of this section says when to report it).
Prepare steps 0 to 6 (the tool, the files, a DSE coordinator for step 6) before step 1: they take minutes.

<a id="s4-hints"></a>**First drain this node's hints.** The rollback deletes HCD 2.0's own hints files
(`<host id>-<ts>-2.hints`), which DSE cannot read: any left would be lost. DSE's own hints files (`-v1.hints`) are
never rewritten: one not (fully) delivered stays for DSE after the rollback, which delivers it (some of its hints may
then be delivered twice, which is harmless).

0. <a id="s4-step0"></a>Before closing the client port, with cqlsh connected to this node: `SELECT id, toTimestamp(id),
   version FROM system.batches;` must show no row older than about two minutes (if older ones stay, `nodetool
   replaybatchlog` and check again): the restore below replaces `system.batches` with the snapshot's, so a batch left
   there is lost to DSE (it stays in the quarantine of the restore), and the snapshot's own batches come back and are
   replayed again by DSE (harmless: same writes, and batches older than `gc_grace_seconds` are skipped).
   `nodetool replaybatchlog` fails while a batch is kept for its version (after replaying the others), or at a batch
   that cannot be decoded (after replaying the batches before it; the later ones wait), and names the batch (section
   6): save it, and delete it only once its writes are found on their replicas or the upgrade owner accepts their loss,
   then run it again; a repair restores only the writes that reached at least one replica (a DSE-written batch,
   version 256 or more, might be inserted back after DSE starts so that DSE replays it: not tested).
1. <a id="s4-step1"></a>`nodetool disablebinary`, then wait 15 s for the hint buffers to be flushed.
2. <a id="s4-step2"></a>Repeat every 10 s, for up to 10 minutes, until `ls <hints_dir>` shows no
   `<host id>-<ts>-2.hints` file (HCD 2.0's own; DSE's `-v1.hints` files may stay: DSE delivers them). `nodetool
   listpendinghints` is not a reliable check: it does not count the file HCD 2.0 keeps open for a node that is down.
3. <a id="s4-step3"></a>If files remain: for a target that is down, start it; for a DSE target that is up, look for the
   WARN `Hints not acknowledged by DSE node` (section 3b, "Hints to DSE nodes"; `nodetool truncatehints <address>` gives
   up its hints, a repair of the affected tables brings their writes); a dispatch paused with `nodetool pausehandoff` is
   not shown by nodetool: run `nodetool resumehandoff`. To give up every hint left (targets down for good, host ids not
   in the ring), accept that their writes return only with a repair, then continue.
4. <a id="s4-step4"></a>Then `nodetool drain`, check that it succeeded (it exits 0 and `system.log` shows `DRAINED`),
   and stop HCD 2.0 (`systemctl stop hcd && systemctl disable hcd`). If a hints file appears after the stop, start HCD
   2.0 again (`systemctl start hcd`) and repeat from step 1. Once none is left, make sure HCD 2.0 cannot start on this
   node until it is upgraded again (with `Conflicts=dse.service`, a `systemctl start hcd` would stop DSE and start HCD
   2.0 on DSE's files without a new snapshot): create `/etc/systemd/system/hcd.service.d/rolled-back.conf` containing
   `[Unit]` and `RefuseManualStart=yes` on two lines, then `systemctl daemon-reload`;
   `systemctl show -p RefuseManualStart hcd` must print `RefuseManualStart=yes` (check it that way, not by starting HCD
   2.0). The time limit above runs from the stop.

<a id="s4-paxos"></a>**Then protect the node's Paxos rounds and commits, before DSE starts.** The restore below replaces
`system.paxos` with the pre-upgrade snapshot. Two LWT anomalies follow if a round is left open: a value accepted by a
quorum that included this node, but not committed, can be lost; and a proposal accepted before the upgrade by this node
but never by a quorum can come back and overwrite a newer committed value, once a quorum forms from this node and a
replica that missed the later commits. A serial read through another node completes or supersedes such a round. The
restore also drops every commit the node recorded since the upgrade, and Paxos v1 relies on those commits to keep
another replica's older proposal from replaying: a serial read through another node sends the latest commit of the
replicas that answer it to those of them that miss it, so it keeps a commit only where another replica of that quorum
holds it, and a commit only this node holds is lost. A serial read before the stop is not enough: it does not cover the
snapshot, and new rounds can still reach the node until it is drained.

5. <a id="s4-step5"></a>With HCD 2.0 stopped after a successful drain and DSE not yet started, as root: if
   `<metadata_directory>/nodes/local` is missing, HCD 2.0 started on this node outside the DSE 6 mode (section 3b step
   3) and moved DSE's node metadata directory to `nodes.migrated`. DSE needs that directory back, as does the tool
   below, which reads the data centers from it. Put back the copy that section 3b step 1 made with the newest
   `pre-hcd-<timestamp>` snapshot, the one the restore below uses (its copy matches the `system` tables restored), with
   the same `<copies>` as at the upgrade. What HCD 2.0 left is moved next to the copy, never deleted, as everything else
   section 4 takes out of DSE's directories: `nodes/`, if there (a directory without `local`), to
   `<copies>/<snapshot>/nodes.left-by-hcd`, and `nodes.migrated`, if there, to `<copies>/<snapshot>/nodes.migrated`, so
   that the metadata directory is as DSE left it at the snapshot *(not validated: no rollback of such a node was run)*:
   ```
   snap=pre-hcd-<timestamp>; m=<metadata_directory>; c=<copies>/$snap
   l() { (cd "$1" && find . \( -type d -printf '%p %y %m %u:%g\n' \) -o -printf '%p %y %m %u:%g %s\n' | sort); }
   x() { [ -e "$1" ] || [ -L "$1" ]; }
   if [ ! -f "$c/nodes/local" ]; then echo "STOP: no copy at $c/nodes"
   elif x "$m/nodes/local"; then echo "STOP: $m/nodes/local exists"
   elif x "$m/nodes" && x "$c/nodes.left-by-hcd"; then echo "STOP: $c/nodes.left-by-hcd exists"
   elif x "$m/nodes.migrated" && x "$c/nodes.migrated"; then echo "STOP: $c/nodes.migrated exists"
   elif x "$m/nodes" && ! mv "$m/nodes" "$c/nodes.left-by-hcd"; then echo "STOP: cannot move $m/nodes aside"
   elif x "$m/nodes.migrated" && ! mv "$m/nodes.migrated" "$c/nodes.migrated"; then echo "STOP: cannot move $m/nodes.migrated aside"
   elif ! cp -a "$c/nodes" "$m/nodes"; then echo "STOP: the copy back failed"
   elif [ "$(l "$c/nodes")" != "$(l "$m/nodes")" ] || ! diff -r "$c/nodes" "$m/nodes"; then echo "STOP: $m/nodes differs from the copy"
   else echo "put back: $m/nodes"; l "$m/nodes"; fi
   ```
   It must print `put back:`, with the listing of step 1's copy (`./local` and `./peers`, owned by the user DSE runs
   as). It changes nothing when it stops on the first four checks: no copy (a node upgraded before section 3b step 1
   took it, or another `<copies>`: stop and report; there is no other copy of DSE's node metadata), `nodes/local`
   present (nothing to put back: do not run it), or a name already taken next to the copy (stop and report). A failed
   move stops it before the copy back (stop and report). On "the copy back failed" or "differs from the copy",
   `rm -r -- <metadata_directory>/nodes` (a copy of the copy; the copy itself and what was moved aside stay) and run it
   again: the moves are then skipped.

   Then, at every rollback, whether `nodes/local` was missing or not, check that HCD 2.0 left no file DSE cannot read
   *(not validated)*. A start outside the DSE 6 mode may have written them: a commit log segment of HCD 2.0's own
   version (`CommitLog-<version>-*.log` with a version other than 7 and 680, when `storage_compatibility_mode` was
   neither `HCD_1` nor `CASSANDRA_4`), which the list of files removed below leaves, or, in any keyspace, trie sstables
   newer than `bb`, big sstables newer than `me` or UUID-named sstables, which the restore of `system` and
   `system_schema` below does not replace (appendix A.2). Such a start does not always move `nodes/`: when the move
   fails it only logs a WARN (`Failed to archive CC4 nodes directory`) and leaves `nodes/local` in place, hence the
   check at every rollback. With `storage_compatibility_mode: HCD_1` (the shipped value) and every other setting of
   section 3b step 3, such a start writes commit log version 7 and numeric identifiers, which this section handles,
   trie sstables of the default version `cc` (`system.local` at least, flushed at every start), which the check stops
   on (with the line `-Dcassandra.trie_index_format_version=bb` an earlier version of this runbook added, `bb`
   sstables, which this section handles), and SAI index files in HCD 2.0's own on-disk version, not DSE's; a node in
   the DSE 6 mode passes the check. Run `dsepreflight` as
   way back 3 of section 3b runs it (here from `<hcd>`, as the tool below), with
   `--json /tmp/preflight-files-$(hostname).json`, after the copy is back when it was put back (the tool reads the data
   centers from `nodes/`): it must report no `SSTABLE_FORMAT` and no `COMMITLOG_VERSION` but one that counts only
   version 7 (`(version: count) {7=<n>}`, HCD 2.0's segments of the drain, which the list below removes). Ignore its
   other findings (an exit 1 among them); the run counts only as way back 3 says (not on an exit 2, an
   `INSPECTION_ERROR` of the commit log or metadata directory, an `UNREADABLE_INPUT`, and the others it lists). The
   check reads the names of the sstables' data files and the versions of the commit log segments only: SAI index files
   in a version DSE does not read are not seen (section 2 says what to expect of them at a rollback). If it reports one,
   stop and report: such a rollback also needs those files dealt with, which this section does not do (the refusal of
   appendix A.2 names the choices for the sstables). Then run the preflight tool of the required build (section 1,
   "Build requirement") in its rollback mode:
   ```
   JAVA_HOME=<jdk17> <hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql --json /tmp/paxos-$(hostname).json
   ```
   It finds DSE's files as in section 1 item 0 (package under `/etc/dse`, tarball under `DSE_HOME`, `/opt/dse` or
   `/usr/share/dse`); otherwise pass `--conf-dir`, `--cassandra-yaml`, `--dse-home`, `--dse-yaml`, `--rackdc`,
   `--data-dir` or `--metadata-dir` (`--commitlog-dir` and `--hints-dir` are refused in this mode). Run it after the
   drain and before the restore of `system` below: a run after a complete restore exits 2 with
   `no system sstable of the data directories [<dirs>] lies outside the snapshot <tag>` (undo the restore, as the block
   of the restore says, then run the tool again); a partial (interrupted) restore is not seen by the tool: undo it
   before the run. It reads, each sstable on its own, the `system.paxos` sstables of the data directories and of the
   `pre-hcd-<timestamp>` snapshot (if there are several, pass `--snapshot pre-hcd-<timestamp>` with the full name of the
   snapshot taken at this node's last upgrade, the newest, which is the one the restore below uses; there are always
   several after an earlier rollback and re-upgrade of the node, because the restore keeps the snapshot), and lists the
   partitions with an open round: `proposal_ballot` set, and `most_recent_commit_at` absent or older (compared by
   time-UUID timestamp), empty proposals included. HCD 2.0's serial reads and LWTs that did not apply leave empty
   proposals that are never committed, so most LWT partitions the node served in the last `gc_grace_seconds` are listed;
   they are read too: one of them may be all that keeps a future quorum from replaying a proposal a minority accepted
   earlier, which would make a never-acknowledged write appear after a serial read reported it absent. Validated for
   these open rounds: this step before the restore, in two data centers, on DSE 6.8.65 and DSE 6.9.26, every read of
   step 6 through a DSE node of the rolled-back node's data center, the value a quorum accepted kept and the proposals
   of the node alone and of its snapshot not back (by a build whose rollback mode also ran after the restore). It also
   lists every partition whose commit in the live sstables of the data directories the snapshot does not hold, or holds
   at an earlier ballot (`commit_not_in_snapshot` in the JSON for a row not already listed as open): a live LWT commit
   at a later ballot than the snapshot holds for the partition, within the TTL of `system.paxos`, and, to be safe, one
   it cannot compare with the snapshot (PREFLIGHT.md section 5), with one serial read each; such a read keeps a commit
   only where another replica of the quorum that answers it holds it, and a commit only this node holds is lost *(not
   validated with DSE; in-JVM tests of the tool's reads only)*. With `--cql <file>` it writes three files: the `SERIAL`
   reads to `<file>`, the `LOCAL_SERIAL` reads to `<file>-local-serial.cql` and the reads to run after DSE starts to
   `<file>-after-start.cql` (`<file>` without its `.cql`; step 6). `--snapshot` takes the tag of the snapshot, never a
   path. The tool opens sstables offline, without validation, and only in the trie format: it refuses a `big` sstable
   before opening it, since opening one offline can delete its `Summary.db` or rewrite its `TOC.txt`, and reports it as
   a problem (the last bullet below). A proposal no later than its commit is listed too when the commit expires before
   the proposal within 24 hours of the run, since DSE would then read the proposal alone. Exit 2 is a usage error, no
   snapshot or several snapshots without `--snapshot` (the error adds the problems found before it), a run after the
   restore, no readable schema, or an inspection failure: fix and run again; use the reads only from a run that exited
   0 or 1 and whose `Snapshot: <tag>` line names the snapshot the restore below takes, as an exit 2 can leave the files
   of an earlier run, or a part of this run's. Exit 0: go to step 6. Exit 1: read the report, then run the tool again
   with the options it names, until only entries that need a decision are left; each run rewrites the three files, so
   step 6 uses the files of the last run:
   * a keyspace with replicas outside this node's data center gets no read until you pass
     `--serial-consistency <keyspace>=SERIAL` or `--serial-consistency <keyspace>=LOCAL_SERIAL` (`*=<level>` for every
     keyspace not named), the level the application uses; never read at the other level: a serial read at the wrong
     level can itself replay an old proposal over a newer committed value (validated with one keyspace written at
     `SERIAL` and one at `LOCAL_SERIAL`, each passed with its own level). A `NetworkTopologyStrategy` keyspace whose
     replication names a data center without nodes counts as having replicas outside this node's data center;
   * `this node's data center is unknown: neither --dc, nor the nodes files, nor cassandra-rackdc.properties name it`:
     pass `--dc <name>`, or `--rackdc <file>`; `--dc <dc> but <nodes/local> records data center <dc'>`: check `--dc`; a
     keyspace with no replica in this node's data center (or none at all) although the node holds its Paxos state means
     the replication or the data center is wrong: check them;
   * `cannot read nodes/local: <error> (<dir>): the data centers are unknown` (or `nodes/peers`): the data centers of
     the cluster are unknown (for a `nodes/peers`, its peers are not used), and the reads of the keyspaces whose
     replicas may span data centers are left to choose; pass `--serial-consistency <keyspace>=<level>` for them, as in
     the first entry; if the file cannot be read for its permissions, run the tool as root or as the user DSE runs as.
     This entry keeps exit 1: the node metadata (put back above, or left in place) is not rewritten while both products
     are stopped, so running the tool again as it was run, without these options, finds the same file and the same
     problem, and with them it still exits 1, the problem staying in the report; once every read is named, go to step 6,
     and do not start DSE before every read has succeeded *(not validated; unit tests only)*;
   * `cassandra.yaml` cannot be read, so DSE's default directories were assumed, or a data directory holds no
     `system.paxos` (`system/paxos-<id>`), whose Paxos state was then not read: pass `--conf-dir` or `--cassandra-yaml`,
     or `--data-dir` and `--metadata-dir`, until the report lists every data directory of the node;
   * an sstable of `system.paxos` that cannot be read or listed: check it by hand with `sstabledump` on a copy of its
     files (last bullet); the snapshot without `system/paxos-<id>/snapshots/<tag>`: check that the snapshot is complete
     before the restore;
   * an open proposal that cannot be protected (replication factor 1, step 6) keeps exit 1: accept that its Paxos state
     is lost at the rollback, or do not roll back;
   * a partition to handle by hand because the quorum of the schema's replication factor is above the replicas a read
     can reach: a serial read commits a proposal it replays, and reads the data, at `QUORUM` (`LOCAL_QUORUM` at
     `LOCAL_SERIAL`) of the factor in the schema, not of the replicas that exist, so a factor above the number of nodes
     needs more replicas than the cluster has without this node (the report: `<factor> <f> on <n> replicas: QUORUM
     needs <q>, and <m> are up without this node`, or `…, and 2 exist` with 2 replicas). For `EverywhereStrategy` at
     `LOCAL_SERIAL`, `LOCAL_QUORUM` counts every replica of the keyspace and must be met by the replicas of this data
     center (`… LOCAL_QUORUM counts all <n> replicas and needs <q> in data center <dc>, …`). Where the quorum is no
     more than the replicas that exist (at `LOCAL_SERIAL`, those of this data center), run the partition's read
     (`select` in the JSON) at its serial consistency through this node once DSE runs on it, with every other replica
     up, as for `<file>-after-start.cql` (step 6); where it is above them, no serial read can succeed: the commit is
     lost at the rollback; accept it, or do not roll back *(not validated)*;
   * an sstable the tool cannot read (a `big` one included), or a partition to handle by hand (the report says why; a
     table in no schema was dropped and needs no read): use HCD 2.0's `tools/bin/sstabledump` on a copy of that
     sstable's files. A row is open when
     `proposal_ballot` is set (not deleted) and `most_recent_commit_at` is absent or older, comparing the 60-bit
     timestamps of the time UUIDs (for example Python's `uuid.UUID(<ballot>).time`), never their text; a row with
     neither holds only a promise. `cf_id` is the table (`system_schema.tables.id`) and `row_key` the serialized
     partition key: for a single-column key, the column type's own encoding, usable as is for native types (`WHERE id
     = blobAsInt(0x0000000a)`; frozen collections, tuples and UDTs need a literal); for a composite key, each
     component as a 2-byte length, its bytes, then a 0x00 byte. Put the reads found this way in a separate file per
     serial consistency, chosen as in the first bullet and filtered by the replication rules of step 6, and run them
     in step 6 with the tool's files (each run of the tool rewrites its own files).
6. <a id="s4-step6"></a>Run `/tmp/paxos-reads.cql` (the SERIAL reads) through another node, and
   `/tmp/paxos-reads-local-serial.cql` (the LOCAL_SERIAL reads) through another node of this node's data center, in both
   cases a DSE node while one exists (only a DSE coordinator is validated; when no DSE node is left in this node's data
   center, an upgraded node of it *(not validated)*): `cqlsh <node> -f <file>`, as a role with `SELECT` on the tables,
   with every other replica up. `cqlsh -f` goes on after a failed statement: check its output for errors (Unavailable,
   timeouts, `CasWriteUnknownResult`) and run the failed reads again until every read has succeeded; do not start DSE
   before. The tool reads the Paxos state as of its run, so its reads hold for 24 hours: each file
   (`-- Run the tool again if DSE does not start before <time>.`), its screen output and its JSON (`valid_until`) give
   that time; if DSE does not start before it, run step 5 again and the reads of its new files. A file starting with
   `-- INCOMPLETE:` (partitions that need a decision, or problems; see the report) or `-- NOTE:` (nothing left out
   here; another file or the report needs attention) belongs to a run that exited 1: handle the report as in step 5;
   after an exit 1 accepted in step 5, run the files of that run. A read that returns `(0 rows)` has succeeded:
   partitions without a row (empty proposals) are listed too. The replication rules the tool applies, a replication
   factor above the number of nodes in the nodes files counting as that number (in each data center for
   `NetworkTopologyStrategy`; with several data centers these rules are covered by unit tests only, the validated runs
   having three replicas in each data center):
   * a total replication factor of 2 for tables written at `SERIAL`, or a local one of 2 for tables written at
     `LOCAL_SERIAL`, unless the quorum of the schema's factor is above 2 (a partition to handle by hand, step 5): no
     quorum can be formed while this node is down, so the reads go to `/tmp/paxos-reads-after-start.cql`, to run through
     this node once DSE runs on it and before another replica of the keyspace is rolled back ("The reads after DSE
     starts", below). Until then a round on the partition reaches the other replica, sees its later commit and repairs
     this node; if that replica is rolled back before these reads, both have lost the commit, and an older proposal can
     replay over the committed value;
   * a total replication factor of 1, or a local one of 1 for tables written at `LOCAL_SERIAL`: the node is the whole
     quorum. A partition listed only for a commit the snapshot lacks needs no read (no other replica holds a proposal
     that commit kept from replaying); an open proposal cannot be protected: the Paxos state of the node's upgrade is
     lost at the rollback and an open snapshot proposal can replay over newer data.

<a id="s4-restore"></a>**Then restore and start DSE.** Restore the `system` and `system_schema` tables of each data
directory from the `pre-hcd-<timestamp>` snapshot taken at this node's last upgrade (the newest; the one step 5 read),
table by table: in each table directory, move the files HCD 2.0 left into a quarantine of their own
(`<quarantine>/pre-hcd-<timestamp>/<n>/<keyspace>/<table directory>`, `<n>` being the data directory's position in
`data_file_directories`; the tool of step 5 reads `system.paxos` only from a `<...>/system/paxos-<id>` layout; keep the
quarantine until DSE runs) and copy the snapshot's files in, keeping the snapshot in the table directory, where step 5's
tool reads it (a re-upgrade adds its own snapshot beside it, so several can exist); a table directory without that
snapshot (HCD 2.0's own tables, which DSE does not have) is only emptied into the quarantine, and DSE ignores it.
Restore only once per rollback: a second run would move the restored files over the ones HCD 2.0 left (the block below
refuses it). As root, in bash, once for the node (`<DSE's OS user>` being `cassandra` for a package install;
`<quarantine>` an absolute path on the node's own disk, apart from section 3b step 1's `<copies>` (neither inside the
other), outside DSE's data directories; `dirs` every data directory of DSE, in the order of `data_file_directories`)
*(not validated as written)*:
   ```
   snap=pre-hcd-<timestamp>; Q=<quarantine>/$snap; dirs=(<each data directory, in data_file_directories order>)
   bad=$(for dd in "${dirs[@]}"; do [ -d "$dd/system_schema" ] || echo "$dd"; done
         [ ${#dirs[@]} -gt 0 ] || echo "(empty dirs)"
         [ ${#dirs[@]} -eq 0 ] || [ "$(realpath -m -- "${dirs[@]}" | sort -u | wc -l)" -eq ${#dirs[@]} ] ||
           echo "(a directory listed twice)")
   newest=$(for dd in "${dirs[@]}"; do printf '%s\n' "$dd"/system_schema/*/snapshots/pre-hcd-*; done |
            xargs -r -d '\n' ls -td 2>/dev/null | head -n 1 | sed 's|.*/||')
   if [ -n "$bad" ]; then echo "STOP: check dirs: $bad"
   elif [ "$snap" != "$newest" ]; then echo "STOP: the newest snapshot is '$newest'"
   elif [ -e "$Q/.restored" ]; then echo "STOP: this rollback's restore is done: $Q"
   elif [ -e "$Q" ]; then echo "STOP: this rollback's restore was interrupted: undo it, then run this again: $Q"
   elif ls -d <quarantine>/pre-hcd-* 2>/dev/null; then echo "STOP: an earlier rollback's quarantine (above)"
   elif ! mkdir -p "$Q"; then echo "STOP: cannot create $Q"
   else
     n=0; ok=1
     for dd in "${dirs[@]}"; do
       n=$((n+1))
       for d in "$dd"/system/*/ "$dd"/system_schema/*/; do
         [ -d "$d" ] || continue; d=${d%/}; t="$Q/$n/${d#"$dd"/}"
         mkdir -p "$t" || { ok=0; continue; }
         find "$d" -maxdepth 1 -type f -exec mv {} "$t/" \;
         if [ -n "$(find "$d" -maxdepth 1 -type f -print -quit)" ]; then ok=0; continue; fi
         if [ -d "$d/snapshots/$snap" ]; then
           cp -p "$d/snapshots/$snap"/* "$d/" || ok=0; rm -f "$d/manifest.json" "$d/schema.cql"
         fi
       done
       chown -R <DSE's OS user>: "$dd/system" "$dd/system_schema" || ok=0
     done
     if [ "$ok" = 1 ]; then
       touch "$Q/.restored"; for dd in "${dirs[@]}"; do ls "$dd"/system_schema/tables-*/; done
     else echo "STOP: a move, a copy or a chown failed: undo, fix, run again"; fi
   fi
   ```
Each table directory's files go to `<quarantine>/pre-hcd-<timestamp>/<n>/<keyspace>/<table directory>`, `<n>` being the
data directory's position in `dirs`, from 1. Before running it, compare `dirs` with `data_file_directories` in DSE's
`cassandra.yaml`: every data directory, once, in that order. The last `ls` must list the snapshot's sstables of
`system_schema.tables` in at least one data directory (in the others it may list only `snapshots`, nothing, or an `ls`
error); if it does not, or if a data directory was left out of `dirs`, do not start DSE: `rm -f "$Q/.restored"`, run the
undo below with the same `dirs`; then, if `dirs` was wrong, correct it and run the block again, and if it was right,
stop and report. The block marks the restore done only when every move, copy and chown succeeded; "a move, a copy or a
chown failed" (a full disk, for example): undo, fix the cause, run it again (a table directory whose files could not all
be moved gets no copy). The block changes nothing when it stops (at most an empty `<quarantine>`, with any parent
directories it created, is left): on a directory of `dirs` that holds no `system_schema`, an empty `dirs` or a directory
listed twice; on a snapshot that is not the newest by its time (it names the newest: if that is the snapshot of this
node's last upgrade, set `snap` to it and run again; if it is empty, meaning no snapshot was found, or names another
snapshot: stop and report); on this rollback's restore, done (do not run it again) or interrupted (undo it as below,
then run it again); on an earlier rollback's quarantine, which it lists: that rollback's DSE has run since, so delete
it, or move it outside `<quarantine>` and outside DSE's data directories, then run the block again; when it cannot
create the quarantine (fix the cause, then run it again). To undo an interrupted restore, with the same `snap`, `Q` and
`dirs` (it deletes the copies the block made, never a file that is also the snapshot's, moves the quarantined files back
and removes the quarantine once it is empty) *(not validated)*:
   ```
   if [ ! -d "$Q" ] || [ -e "$Q/.restored" ]; then echo "STOP: no interrupted restore at $Q"
   else
     n=0
     for dd in "${dirs[@]}"; do
       n=$((n+1))
       for t in "$Q/$n"/system/*/ "$Q/$n"/system_schema/*/; do
         [ -d "$t" ] || continue; t=${t%/}; d="$dd/${t#"$Q/$n"/}"
         if [ -d "$d/snapshots/$snap" ]; then
           for f in "$d/snapshots/$snap"/*; do
             c="$d/${f##*/}"; if [ -e "$c" ] && ! [ "$c" -ef "$f" ]; then rm -f "$c"; fi
           done
         fi
         find "$t" -maxdepth 1 -type f -exec mv -n {} "$d/" \;
       done
     done
     if [ -z "$(find "$Q" -type f -print -quit)" ]; then rm -r "$Q"; echo "undone"
     else echo "STOP: files left in $Q"; fi
   fi
   ```
On "files left": for a file of `$Q` whose namesake is already back in its table directory (a move between file systems
interrupted, for example), compare the two with `cmp`: identical, delete the one in `$Q`; the one in `$Q` shorter and
`cmp` reporting EOF on it (a partial copy), delete the one in `$Q`; the one in the table directory shorter and `cmp`
reporting EOF on it, delete that one; otherwise stop and report. Then run the undo again. (When `<quarantine>` is on
another file system than a data directory, each move is a copy, and a second run of the undo can delete, as a copy, a
file that is also in the snapshot; the block copies it back when it runs again.) The snapshot's `manifest.json` and
`schema.cql` are not table files: the block removes their copies. Then remove the files HCD 2.0 left (paths relative to
DSE's base data directory, `/var/lib/cassandra` for a package install; its commit log segments
`commitlog/CommitLog-7-*.log`, flushed by the successful drain of step 4: DSE refuses them, `Unsupported commit log
version 7`; its hints `hints/*-2.hints`, `hints/*-2.crc32`, `hints/*-2-Statistics.hints`, `saved_caches/*`, `<first data
directory>/system/_paxos_repair_state/` (the block has moved its files into the quarantine),
`metadata/nodes/.imported-by-hcd`, `metadata/nodes/.hcd-import-marker.tmp`); keep the `bb` sstables, DSE's own hints,
`metadata/nodes/local` and `metadata/nodes/peers` (no DSE segment `CommitLog-680-*` is expected in the commit log
directory: HCD 2.0 deletes those it replays at its first start, and DSE cannot have run since the upgrade; if one is
there, stop and report), and the transaction logs `bb_txn_compaction_<id>.log` that a drain or a crash left in the table
directories of the other keyspaces: in the DSE 6 mode HCD 2.0, the node and the offline tools, names its transaction
logs for DSE and writes their remove records with the update time DSE checks, and DSE completes such a log at its start.
Then `find <DSE's data directories> -name 'bti-*_txn_*.log' -not -path '<quarantine>/*'` must print nothing: such a log
is not expected (it comes only from HCD 2.0 run outside the DSE 6 mode, such as an offline tool run with another
`cassandra.yaml`: section 3b, "Offline sstable tools"), and DSE ignores it, loading the sstables its transaction made
obsolete next to the new ones. If it prints a log, stop and report before starting DSE; only with the upgrade owner's
go-ahead, complete it by hand as DSE would: when its last line starts with `COMMIT:`, delete the files of each sstable a
`REMOVE:` line names, then the log; otherwise the files of each sstable an `ADD:` line names, then the log. *Not
validated: a drain or a crash that leaves a transaction log (no validated drain met a compaction in flight).* Restore
DSE's configuration; remove `/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, run `systemctl daemon-reload &&
systemctl enable dse` and start DSE. **With internode TLS on DSE 6.9 and without DSE's legacy TLS port** (the setting
section 1 requires was not applied): before starting DSE, step T0 at the end of this section; as soon as DSE has
started, T1 to T3; then the rest of the restore below. **With several data centers**, finish the data center of the
rolled-back node before any node of another data center is upgraded (section 3, "Order across data centers"). **After
the last rollback**, with or without internode TLS: every DSE node is restarted before any repair or other operation
(the end of this section).

<a id="s4-logs"></a>**What to expect in the logs at DSE's start.** The rolled-back node logs at most one ERROR
`Unexpected error while negotiating internode protocol handshake` (DSE's `InboundHandshakeHandler`) per upgraded node,
after DSE starts: an upgraded node that dials it before it dials that node uses the 4.0 handshake, as it did while the
node ran HCD 2.0, then reconnects at version 11, DSE's dialect; an upgraded node that the rolled-back node dials first
learns DSE's version from that handshake, and no such line is logged for it. This is expected and harmless: no request
failed because of these lines, and no validated rollback logged more than one such line per upgraded node. None is
expected when no other node runs HCD 2.0 (the rollback of the only upgraded node), nor on the other DSE nodes. Report
any other ERROR, more than one of these lines per upgraded node at each DSE start of this node, or these lines on
another DSE node.

<a id="s4-after-start"></a>**The reads after DSE starts.** Once DSE runs on this node (with internode TLS, after T3,
when its client port is open and the other nodes see it `UN`), run `/tmp/paxos-reads-after-start.cql`, the reads of the
partitions with a replication factor of 2 at their serial consistency (step 6), through this node:
`cqlsh <this node> -f /tmp/paxos-reads-after-start.cql`, as a role with `SELECT` on these tables, with every other
replica of these partitions up. `cqlsh -f` goes on after a failed statement: run the failed reads again until every
read has succeeded. Do this before the next node holding a replica of those keyspaces is rolled back. With 2 replicas
no quorum exists while this node is down; once it runs, each read finds the later commit of the other replica and sends
it to this node, which the rollback of the other replica would otherwise lose. The file holds the reads of both
consistencies, and holds `-- No read is needed after DSE starts.` when there are none *(not validated with DSE; in-JVM
tests of the tool's reads only)*.

SAI: nothing to do when the node ran with the `storage_compatibility_mode` of the cluster's DSE release (section 2); a
DSE 6.8 node that ran with `DSE_6_9` is expected to rebuild, at its start, the indexes of the sstables HCD 2.0 wrote
(`ca` files, a version DSE 6.8 is not known to read; not run), and its SAI queries are incomplete until the build
finishes. Batchlog entries left at the stop are lost to DSE (step 0 makes sure there are none), and LWT rounds that
never reached a quorum are lost. Restoring `system` also restores `system.paxos`, completely: no row HCD 2.0 wrote
survives, and DSE reads the rest without error; steps 5 and 6 above, with the reads after DSE starts, prevent the
anomalies of "Then protect the node's Paxos rounds and commits", validated for open rounds on one data center and on two
(lost commits: in-JVM tests only; not tested: lost promises, an HCD 2.0 coordinator for the reads; the open rounds of
real client traffic were read in a validated rollback, and no client read was wrong). Keep
`metadata/dse-upgrade-in-progress`: DSE does not read it, and while it exists HCD 2.0 refuses to start on the node
outside the DSE 6 mode (appendix A.2), the guard against starting HCD 2.0 outside the mode on files DSE may still need.
Keep it while any node runs HCD 2.0 and, after the last rollback, while the node may be upgraded again; delete it only
when the upgrade is abandoned for good (section 1 item 6). Expect DSE to deliver the hints it held for the node as soon
as it runs DSE again. Re-apply NodeSync off and internode compression on the rolled-back node: its restored
`cassandra.yaml` is the backup taken before those settings, if they were set later. Then check, with the node on DSE:
P1, P2 and P4 (section 3a), table counts at ALL (with several data centers, also at `LOCAL_QUORUM` through a node of
each data center), serial reads of a few LWT partitions through every node, and no ERROR in its `system.log` since DSE
started other than the handshake lines expected above. Each DSE node then delivers to it the hints it held for the node,
up to about three hours of them (section 3b, "Expected load"); DSE sends them only once the node is `UN` with DSE's
schema version (P2), at its `hinted_handoff_throttle_in_kb` (expected from DSE's rule of sending hints to peers with its
own schema version; not tested). Before any other node is upgraded or rolled back, run the `ls` line of section 3b on
each DSE node of every data center with the host id of this node until it prints nothing; if a DSE node's files for it
do not shrink between two checks 10 minutes apart, report to the upgrade owner. The node can be upgraded again later
with section 3 (a new snapshot).

<a id="s4-tls"></a>**With internode TLS on DSE 6.9** (the client port kept closed by T0 and T1). Section 1 requires
DSE's legacy TLS port on every DSE node, and with it T0 to T3 do not apply (the restart of every DSE node after the last
rollback, at the end, does); T0 to T3 are the recovery when it was not applied, for example on a cluster where internode
encryption was turned on later without it, or where an operator skipped the step. They apply when this node's restored
DSE `cassandra.yaml` has an `internode_encryption` other than `none`, the cluster runs DSE 6.9 (6.9.26, the required
release), and that file does not set `enable_legacy_ssl_storage_port: true` under `server_encryption_options` (section
1, "Internode TLS on DSE 6.9"; the file has it when section 1 set it before this node's upgrade). Then this node listens
on `storage_port` only, while the other DSE nodes dialed it on its `ssl_storage_port` while it ran HCD 2.0 and can go on
dialing that port: they then see this node `DN` until one of them is restarted, and every client request this node
coordinates fails. Observed on DSE 6.9.26 with `rack` when this node was the only upgraded one: in one rollback the
other DSE nodes kept it `DN` for about 90 minutes, until both were restarted; in another, until the first of them was
restarted, the other recovering by itself about two minutes later. With another node still upgraded, the other DSE node
saw this node `UN` within a minute, without a restart (one run). With two data centers and `internode_encryption: dc`,
another node still upgraded, every other node showed this node `DN` until it had joined, and then all but one DSE node,
stuck on its `ssl_storage_port`, showed it `UN` by themselves; one restart freed that one (T2 below). Section 6 has the
symptom; T2 restarts, one at a time behind the restart gate below, the DSE nodes that this node shows `DN` and that
still show this node `DN` at their turn.

<a id="s4-gate"></a>*The restart gate*, for every DSE restart of T2 and of the restart after the last rollback (below):
restart DSE on one node as "Stopping a node" says (`nodetool disablebinary`, wait 15 s, `nodetool drain`,
`systemctl restart dse`). Then, every 10 s, run `nodetool status` on two nodes: the restarted node, and the rolled-back
node (in the restart after the last rollback, the last rolled-back node; when that node is the one restarted, the
restarted node alone). The gate is met when the restarted node shows every node `UN` (the rolled-back nodes included),
the rolled-back node shows the restarted node `UN`, **and** the restarted node's client port is up:
`nodetool statusbinary` on it prints `running` (DSE's start is complete; `ss -tln` lists its `native_transport_port`,
9042 by default). For the rest of the cluster, watch the clients' errors with the cluster's usual monitoring from the
restart on: `Unavailable` (`Cannot achieve consistency level …`) and timeouts. They are how the other nodes show that
one of them does not see the restarted node yet (while that coordinator also sees another replica of the same ranges
down: in T2, the rolled-back node). Restart the next node once the gate is met and the clients' errors are back to the
cluster's usual rate. If they go on after the gate is met, restart no other node, run `nodetool status` on the
coordinators they name (when the drivers report them; otherwise go by the error counts), and report to the upgrade
owner. Start no repair until the gate of the last restart is met and those errors are back to the usual rate. *Why two
views and not every node's:* on a cluster of tens to hundreds of nodes an operator cannot read every node's view at
every restart. The restarted node's own view shows that it hears every node; the rolled-back node's view shows that the
pair this procedure is about can talk; the other nodes are expected to see the restarted node `UN` as after any DSE
restart (not checked node by node), and the clients' errors show it when one does not. What this gives up: a repair
started about 10 s after a restarted node showed every node `UN` has failed at once with
`Endpoint not alive: <that node>`, most likely because the node running it did not show the restarted node `UN` yet
(inferred); and until a DSE node shows the restarted node `UN`, if it still shows the rolled-back node `DN`, it sees two
replicas down, and the requests it coordinates for the ranges both nodes hold fail at `QUORUM` with replication factor 3
(every one `Unavailable` with one alive replica, for up to about a minute, ending when that node shows the restarted
node `UN`). The gate of two views does not wait that window out on the other nodes; the clients' errors are what show
it, so the next restart waits for them (above). Do T2's restarts in a quiet period if you can, never while any node
other than the rolled-back one is down. *Why the client port:* a `QUORUM` write through a DSE coordinator has timed out
20 s after a restarted DSE node showed `UN` in every view, while its start was still going on and its client port was
not yet open. For the last rolled-back node in the restart after the last rollback, T3 has restored
`start_native_transport` before, so its client port opens at that start too. If the gate is not met within 10 minutes of
`systemctl restart dse`, stop: restart no other node and report to the upgrade owner. The 10 minutes are a safety bound,
not a tuning value, chosen far above the usual time (about a minute from the restart command, which includes the drain,
until a restarted DSE node shows every node `UN`), so that a healthy cluster never reaches it. In the restart after the
last rollback, when every node runs DSE and the rolled-back nodes see every node, a restart costs what any restart under
"Stopping a node" costs.
- <a id="s4-t0"></a>T0. Before starting DSE: if the restored `cassandra.yaml` has a `start_native_transport:` line, set
  it to `false`, so that DSE starts with its client port closed (T3 restores it). If it has no such line, do not add one
  (its effect on DSE 6.9.26 was not checked; T1 checks the client port either way): T1 then closes the port right after
  the start.
- <a id="s4-t1"></a>T1. As soon as `nodetool` answers on this node: `nodetool disablebinary` (needed only without T0's
  change; harmless with it), then `nodetool statusbinary` must print `not running`. The clients stay on the other nodes;
  this node stays a replica. Without T0's change, DSE opens its client port when its start completes, so a few requests
  may reach this node before T1; they fail (`Unavailable`). Check that the case applies: `ss -tln` on this node lists
  `storage_port` but not `ssl_storage_port`. If it lists `ssl_storage_port` too, the case does not apply: skip T2, do
  T3, then section 6 if a DSE node still shows this node `DN` 10 minutes after DSE started.
- <a id="s4-t2"></a>T2. *Which DSE nodes to restart, read from this node.* After a DSE start every other node shows this
  node `DN` until it has joined: from its gossip start until its own `system.log` shows
  `Node /<its address> state jump to NORMAL` (from this start), the others hold it down, whatever the port; the nodes
  that reach it show it `UN` a few seconds after that line. So a view read before that line tells nothing. If the line
  does not appear within 10 minutes of DSE's start, stop and report to the upgrade owner (a safety bound, not a wait).
  Once the line is there, run `nodetool status` on this node, once (a check, not a wait): the nodes it shows `DN` are
  T2's list. The DSE nodes in it are those this node cannot exchange messages with, most likely the ones stuck on its
  `ssl_storage_port` (inferred). If a node in the list is actually down (stopped or failed: `nodetool` does not answer
  on it), stop and report to the upgrade owner: no step of this procedure is made while another node is down.
  * DSE nodes in the list: first see which of them this node is freeing by itself. For each, look in this node's
    `debug.log` and its rotated files since this start for `Failed to receive echo reply from /<that node>`:
    * no such line at the check: most likely no other node passes that node's state on to this node, and nothing will
      free it (inferred): it is a restart candidate at once;
    * such lines: this node is checking that node, and after 11 failed echo replies it resets its connections to it and
      connects again, which most likely moves that node to `storage_port` (inferred from DSE's code). Wait for this
      node's `system.log` to show `Resetting connection pool to /<that node>, too many failed echo attempts: <x>`, then
      run `nodetool status` on this node: if it shows that node `UN`, that node is freed and not restarted; if it still
      shows it `DN`, it is a restart candidate (a node freed just after the check is caught by the re-check at its turn
      below, where it then shows this node `UN`). If neither the line nor `UN` comes within 10 minutes of this node's
      `NORMAL` line (a safety bound, not a wait), it is a restart candidate. Each of this node's echo attempts takes its
      `request_timeout_in_ms` plus the gossip interval, 1 s by default, so the reset comes about two minutes after the
      first failure only with the defaults (10000 ms, and `echo_attempts_before_reset` 10); with a much larger
      `request_timeout_in_ms` it can come after that bound, and that node is then restarted though the reset would have
      freed it: one restart more. The resets run at the same time for every such node, so this wait does not add up per
      node. Without a `debug.log` (debug logging off), treat every DSE node of the list as in this second case.

    Then take the restart candidates one at a time (with several data centers, those outside this node's data center
    first). Just before each one's turn, run `nodetool status` on it: if it shows this node `UN`, do not restart it; if
    it shows this node `DN`, restart it behind the restart gate above, and take the next one only once its gate is met.
  * Upgraded nodes in the list: never restart an upgraded node in T2 (upgraded nodes dial DSE 6.9.26 on its
    `storage_port`, section 0). Run `nodetool status` on this node every 10 s until it shows each of them `UN`, within
    10 minutes of the gate of T2's last restart (or of the end of the wait for the echo resets, when T2 restarted no
    node); otherwise stop and report to the upgrade owner.
  * Then T3. If the list held nothing, go to T3 at once.

  T2 reads no other node's view (on a large cluster that is not practical, and this node's view names the nodes that
  matter). Two cases are left to T3's P1, which reads every view as everywhere else in this runbook: a DSE node that
  this node showed `DN` but that showed this node `UN` at its turn (not restarted), and a DSE node that shows this node
  `DN` while this node shows it `UN` (not in the list; it shows as client errors only while another replica of its
  ranges is down). If P1 at T3 finds the first, stop and report to the upgrade owner; if it finds the second, restart
  that node behind the restart gate, report it, and run P1 again; if P1 fails again, stop and report to the upgrade
  owner. There is no fixed wait before or between the restarts: this node's `NORMAL` line, its echo reset, the re-check
  and the gate are the only conditions. *What was observed.* With two data centers and `dc`, without DSE's legacy port
  and another node still upgraded, every other node showed this node `DN` until its `NORMAL` line; three DSE nodes and
  the upgraded node showed it `UN` a few seconds after that line, by themselves. One DSE node of the other data center,
  the first node this node dialed at its start (the first of its seeds), stayed `DN`: its connections stayed on this
  node's `ssl_storage_port`, after a race between this node's first connection to it and its marking this node down
  (inferred). That node was taken out of the clients and restarted, and every node then showed this node `UN`, with no
  request failed. In one data center, with the only upgraded node rolled back, this node marked neither DSE node `UP`
  before the first restart; the other DSE node recovered about two minutes after that restart without one, once both
  sides had reset their connections after 11 failed echo attempts (WARN `Resetting connection pool to <address>, too
  many failed echo attempts: 11`). DSE's code explains both: a DSE node dials a peer's `ssl_storage_port` while the
  version it stored for it is below DSE 6.9.7's, and once the peer has passed its dead state, that version changes only
  with a new handshake (in T2's case, where nothing listens on the peer's `ssl_storage_port`, at the peer's next
  connection to it), as DSE ignored the version the peer gossiped in its dead state and does not receive it again
  within that generation. The echo reset gives that connection, but this node sends echoes to a peer only when another
  node passes that peer's state on to it, and the reset dials the port of the version this node stored for the peer,
  `storage_port` when this node's own first handshake with it stored DSE 6.9.7's (inferred). With two data centers the
  reset would have come about a minute and a half after the `NORMAL` line (inferred); in one data center, before the
  first restart, no node could pass the stuck nodes' state on, this node sent no echo, and nothing freed them. Each
  restart can fail requests on another DSE node that does not show the restarted node `UN` yet (the restart gate).
  After the last rollback every DSE node is restarted anyway (below), T2's restarts counting.
- <a id="s4-t3"></a>T3. Run `nodetool status` on every node, DSE and upgraded, this node included: every node `UN` in
  every node's view (P1; if it fails, see the two cases at the end of T2). Then, on this node, `nodetool enablebinary`,
  and `nodetool statusbinary` must print `running`; if T0 changed `start_native_transport`, restore its previous value
  in the file (it takes effect at the next start). Go on with the checks of the restore above (P1, P2 and P4, table
  counts, serial reads, the hints); after the last rollback, then the restart of every DSE node (below).

Validated: T2's restarts with each restarted node's own view as the gate (one data center); T1 and T3 by hand, without
T0, where T2 found no DSE node to restart, and where only T2's first restart was made; T0, T1 and T3 on two data
centers, without internode TLS and with `dc` (T0 setting `start_native_transport` to `false`); T2 on two data centers
with its list taken from every node's view and a gate that reads every node's view and waits for the client port. T2's
wait for the echo reset ran end to end once (two data centers with `dc`: the list held two DSE nodes, the echo reset
freed both about two minutes after their first failed echo, nothing was restarted). Not validated: T2 as written (its
list from this node's view and the wait for the echo reset ran end to end in a single test); the gate of two views with
the clients' errors; T2 in one data center with the re-check at each turn. With DSE's legacy TLS port on every DSE node
none of T0 to T3 applies (every node saw this node `UN` within half a minute), nor on DSE 6.8 (expected, not tested): if
a DSE node still shows this node `DN` 10 minutes after DSE started, see section 6.

<a id="s4-last"></a>**After the last rollback: restart every DSE node** *(as a routine step: not validated; on DSE 6.8,
a precaution)* (in every case, not only on signs of refusal). *The last rollback* is the one after which no node runs
HCD 2.0 any more: every node runs DSE again (the upgrade abandoned, or stopped to start again from section 1 item 0). A
rollback while another node still runs HCD 2.0 is not the last: T0 to T3 where they apply, and no restart of every DSE
node; if the remaining upgraded nodes are rolled back later, this restart follows the rollback that leaves no node on
HCD 2.0. If nodes are upgraded again and then all rolled back again, that rollback is a last rollback too, and this
restart is done again. It applies on every cluster: with or without internode TLS (with DSE's legacy TLS port, as
section 1 requires, or without it), on DSE 6.9, and on DSE 6.8 as a precaution (the state below was never looked for
there). Once the checks of the restore above pass on the last rolled-back node (after T3 where T0 to T3 apply; the hints
check of the restore may go on meanwhile: a DSE node keeps its hints files across a restart and sends them after it,
expected from the lineage, not checked on DSE), and **before any repair, before NodeSync is turned back on, and before
any other operation** (a schema, role or topology change, a new start from section 1 item 0): restart every DSE node
(with several data centers, of every data center *(several data centers: not validated)*), the rolled-back nodes
included, one at a time, each behind the restart gate above, the last rolled-back node last (whether the order matters
is not known). Every DSE node must restart once after the last rolled-back node started DSE; a DSE node that T2
restarted in this rollback has done so and is not restarted again, so when T2 restarted every other DSE node, only the
last rolled-back node itself is left. Then run the repair on DSE ("Time limit" above): every command must exit 0, and a
failed one is run again, whole, on its node, once every node shows every node `UN` (P1). *Why:* after the last rollback
with DSE's legacy TLS port, the DSE nodes and the rolled-back nodes may hold each other at a messaging version below
that of DSE 6.9.7: they may connect to each other on `ssl_storage_port`, the port DSE uses for such a peer (section 0),
and at such a version DSE refuses some of its own messages (from DSE's code). Observed on DSE 6.9.26 with `rack`, after
the rollback of the only upgraded node (one run): one DSE node's connections to the rolled-back node were all on
`ssl_storage_port` (`ss -tn`), the pair mostly on it, while the other DSE node's were mostly on `storage_port`. Between
the first pair DSE refused NodeSync once it was turned on (lines `Cannot write message READS.NODESYNC … to legacy node`,
below WARN, on that DSE node; segments with the rolled-back node in `missing_nodes` in
`system_distributed.nodesync_status`), and the repairs that either node of the pair coordinated failed on one keyspace
each with `Did not get replies from all endpoints.` (exit code 2, 10 s after that keyspace's repair started), while the
third node's repairs passed. Role changes were not refused. The texts DSE's code suggested, `Some nodes involved in
repair are on an incompatible major version` and `Group <x> does not support messaging version <x>`, did not appear, so
no reliable sign shows the state before something fails. Restarting every DSE node ended it: afterwards every connection
used `storage_port`, NodeSync validated every segment, and the repairs passed, except one started too early (the restart
gate above). Without DSE's legacy TLS port the state was not looked for (no repair or NodeSync was run after such a
rollback); the same restart covers it. The refusals depend on the version a DSE node stores for a peer, the port being
only their visible sign with TLS, and the state was also observed without internode TLS: on DSE 6.9.27 (a patch release
newer than the one this version names), one data center of three nodes, NodeSync off, a shortened ring delay, after the
rollback of the only upgraded node, one DSE node kept that version for the rolled-back node (inferred from the refusals)
while gossip looked normal (the other DSE node was not affected), and logged `Cannot write message
READS.MULTI_RANGE_READ … to legacy node` for minutes and `serializedSize() called with non-matching version OSS_30` in
its dispatch of hints when the rolled-back node started; its writes to the rolled-back node timed out, its hints for it
were written again every 10 s without being delivered, and reads at `ALL` (SAI counts included, which use multi-range
reads) timed out. The restart of every DSE node, the rolled-back node last, ended it there too: no such line afterwards,
reads at `ALL` passed, and the repair on DSE passed. It does not happen on every rollback, so the restart follows every
last rollback. The version is the one a DSE node stores for its peer, a DSE node too once rolled back, so nothing an
upgraded node does can reset it. The state was never looked for on DSE 6.8, where the restart is a precaution; NodeSync
after the last rollback without internode TLS is not validated. *If it comes back:* if a repair on DSE still fails (any
exit code other than 0, with `Did not get replies from all endpoints.` or another reason) after it was run again whole
with P1 on every node, or a DSE node logs `Cannot write message <verb> … to legacy node` or `Group <x> does not support
messaging version <x>` after these restarts, stop and report it to the upgrade owner (not seen after these restarts).
These lines are logged below WARN, and the same lines from before the restarts, or from the mixed phase (section 3b step
6b), do not count: on every DSE node, after the repair, and again once NodeSync has validated since it was turned back
on (rows of `system_distributed.nodesync_status` with a `last_successful_validation` later than that time), count them
since the later of the node's last DSE start (its last `Starting up server gossip` line) and the time DSE started on the
last rolled-back node (write that time down, as that node's `system.log` shows it, and use the same value on every DSE
node, whose logs are assumed to use the same time zone: a DSE node whose last start came before that time would
otherwise count lines of the mixed phase), the line `serializedSize() called with non-matching version` counted too,
with the command below, which must print `0`; any other output (a count, `t not set`, `no line at or after t: check t`)
is a stop: fix `t` or report (`t` is that time as `YYYY-MM-DD HH:MM:SS`, in the time zone of the logs; the path of a
package install; if the log rotated since, put the rotated files before `system.log`, oldest first, uncompressed):
```
awk -v t='<YYYY-MM-DD HH:MM:SS>' 'BEGIN {if (t !~ /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]$/) {print "t not set"; bad = 1; exit 2}} !s && match($0, /[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]/) && substr($0, RSTART, RLENGTH) >= t {s = 1; n = 0} /Starting up server gossip/ {n = 0} /Cannot write message .* to legacy node|does not support messaging version|called with non-matching version/ {n++} END {if (bad) exit 2; if (!s) {print "no line at or after t: check t"; exit 1} print n + 0; exit (n > 0)}' /var/log/cassandra/system.log
```

## <a id="s5"></a>5. After the last node: the switch to `UPGRADING`

The compatibility mode is read only when a node starts: it cannot be changed on a running node, so the switch to
`UPGRADING` is a rolling restart that changes one setting, `storage_compatibility_mode`, from `DSE_6_8` or `DSE_6_9` to
`UPGRADING`. The upgrade marker, which keeps a node from starting outside the DSE 6 mode, is deleted by hand while the
node is stopped, before its start in `UPGRADING` (F2), which the marker would refuse; the WARN `No DSE peers found: once
every node runs this software, delete the DSE upgrade marker <path> and restart the node with storage_compatibility_mode
UPGRADING`, logged at the start of a node in the DSE 6 mode that knows no DSE peer, gives the same order. `UPGRADING`,
not `HCD_1`: every action of a node leaving the DSE 6 mode depends only on its not being in a DSE mode, and `HCD_1`
would only add a rolling restart to `UPGRADING` later, with the same limits. `NONE` follows in a later rolling restart,
as after any upgrade from HCD 1.x; going from the DSE 6 mode to `NONE` in one restart is not part of this procedure (a
node in `NONE` has no limit of 2038 on the times it creates, which the nodes still in the DSE 6 mode cannot store).

**The point of no return of each node.** A node's first start in `UPGRADING` writes commit log segments of version 110
as soon as the commit log starts, before the other startup checks run, and later sstables of versions DSE 6 does not
read (trie `cc`, the default version, at the first flush of `system.local`). A start in the DSE 6 mode refuses them
(`cannot enter storage_compatibility_mode …`, appendix A.2), so from that first start on the node can neither go back to
the DSE 6 mode nor be rolled back to DSE; this holds for a start that fails as well. Only a start that ends before the
commit log starts leaves the node as it was: a configuration refused, or the refusal of a start outside the mode while
the marker is present (appendix A.2). Before its first start in `UPGRADING` a node still in
the DSE 6 mode can be rolled back (section 4), but F1 requires every node on HCD 2.0, and from the first node restarted
in `UPGRADING` on, no node goes back to DSE.

- <a id="s5-f1"></a>F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 passes
  on every node of every data center and there is one schema version; on every node `nodetool compatstatus` shows
  `DSE peers                    : 0`; no DSE hints file anywhere (`find <hints_dir> -name '*-v1.hints'` prints nothing
  on every node: section 3b step 4, "DSE's hints files"; a DSE file still there
  when the node leaves the DSE 6 mode is no longer loaded); monitoring green.
- <a id="s5-f2"></a>F2. One node at a time: set `storage_compatibility_mode: UPGRADING` in `cassandra.yaml`; remove any
  `-Dcassandra.trie_index_format_version` line from the JVM options, left by an earlier version of this runbook (the DSE
  6 mode set `bb` itself; outside the mode the line would keep the node writing `bb`, which buys nothing once the node
  cannot go back); `nodetool disablebinary`, then wait 15 s ("Stopping a node" at the top); `nodetool drain`, check that
  it succeeded (it exits 0 and `system.log` shows `DRAINED`), and `systemctl stop hcd`. If the drain fails: set
  `storage_compatibility_mode` back to `DSE_6_8` or `DSE_6_9`, delete nothing, start the node, wait for `UN`, report,
  then F2 again: the node has not started outside the mode, so nothing has changed for it. Then check that no
  transaction log is left: `find <data directories> -name '*_txn_*.log'` must print nothing. A log left by the drain (a
  level or `repairedAt` change racing with it) is completed by the DSE 6 mode, which accepts the remove records it
  wrote, while a start outside the mode may refuse it (section 6) after the point of no return; so if it prints a log,
  set the DSE 6 mode back, start the node, wait for `UN`, and do F2 again from the drain. Then delete
  `<metadata_directory>/dse-upgrade-in-progress`; `systemctl start hcd`. `compatstatus` must show `Storage compatibility
  mode   : UPGRADING`, every node `UN`, counts right at ALL, monitoring green. With several data centers, the nodes of
  one data center, then those of the next. What changes on the node's disk at its first start in `UPGRADING`: commit log
  segments of version 110 (`CommitLog-110-*.log`; the DSE 6 mode wrote version 7), hints files of the current version,
  new sstables of the default versions (trie `cc`; the sstables already on disk stay `bb` until compacted); HCD 2.0
  makes the additions to the replicated system keyspaces that the DSE 6 mode defers (logged at INFO in the DSE 6 mode as
  `storage_compatibility_mode <mode>: <keyspace> keeps its loaded definition until storage_compatibility_mode is
  UPGRADING; tables and columns added then include: [<tables>]`): in `system_auth`, `resource_role_permissons_index`,
  `network_permissions`, `cidr_permissions`, `cidr_groups` and `identity_to_role`, empty; the CIDR authorizer's setup
  and the role statements' handling of identities and CIDR groups run as on any node outside the DSE 6 mode; and the
  `memtable` option of `system_schema.tables` and `views` is read and written as text, where the DSE 6 mode keeps the
  form of the 4.x line. So the schema version changes at the first start in `UPGRADING`: for a few seconds the nodes can
  show several schema versions, then one: expected. With a table that sets a `memtable` option, the two forms give two
  schema versions until every node runs `UPGRADING` (from the code, not run): no request fails on it. Also expected
  after the switch to `UPGRADING`: the WARN `Found a legacy log record … with updateTime based on the stats file,
  ignoring to allow startup to continue`, once per remove record left from the period in the DSE 6 mode whose sstable's
  stats file is newer than its other files; and the WARN `No DSE6 peer metadata found to migrate, falling back to system
  tables`, which may appear on every node, harmless: the start archives DSE's node metadata (`nodes.migrated`) and, when
  it reloads the node metadata later in the start, finds no `nodes/` and reads the peers from its system tables. If the
  start fails: look the text up in appendix A, fix the cause and start the node again in `UPGRADING`; for the
  transaction-log refusal, section 6. Setting the DSE 6 mode back and recreating the marker is no remedy: a start in the
  DSE 6 mode refuses the files the failed start wrote (the point of no return above), but for a start that ended on its
  configuration or on the marker. Taking the client traffic off before each drain ("Stopping a node") avoids requests
  refused with `Server is shutting down` at the drain; with it, the validated runs of this step (with builds of the two
  settings, which switched to `HCD_1`) had no refused and no failed request.

  **During this rolling restart.** Set `stream_entire_sstables: false` in `cassandra.yaml` on each node as it leaves
  `DSE_6_8` or `DSE_6_9`, while other nodes are still in the mode; set it back (or remove it) once no node runs a DSE
  mode, for example at the switch to `NONE`. A node in a DSE 6 mode refuses a stream of a whole sstable DSE 6 does not
  read, which fails the repair that sent it. Streams of parts of sstables need nothing: a node in a DSE 6 mode writes
  what it receives as trie sstables at `bb`, which DSE 6 reads, whatever the sending node wrote. A fully qualified
  statement prepared on a session with a keyspace gets another ID on the nodes already in `UPGRADING` than on those
  still in the mode, so a driver that prepares it again on a node of the other kind can fail a request with a prepared
  statement ID mismatch until every node runs `UPGRADING` (appendix C).
- <a id="s5-f3"></a>F3. Every node in `UPGRADING`: run `nodetool repair -full -pr` on each node in turn (with several
  data centers, every node of every data center, one data center after the other); it skips `system_distributed` (a
  known limit of `-pr`) and keyspaces with one replica, so also run `nodetool repair -full -pr system_distributed` on
  each node, in the same order. Mandatory: DSE held back its hints for upgraded nodes, and hints that DSE nodes dropped,
  or that expired or were truncated before DSE acknowledged them, never reached them. HCD 2.0 repairs every table
  whatever its NodeSync flag (no `Skipping` line). It must finish within the deadline of section 1 item 6.
- <a id="s5-f4"></a>F4. The reverse index of the permissions, `system_auth.resource_role_permissons_index`: nothing to
  run. A `DROP` of a table, keyspace, function or role reads it to find the roles holding permissions on the dropped
  resource and delete their grants (`CassandraAuthorizer`); a grant it misses stays in `role_permissions`, and a
  resource created again with the same name gets it back. The index created at the first start outside the DSE 6 mode
  holds none of the grants made before. Each node fills it by itself at its first start outside the mode (the trigger is
  DSE's `grantables` column of `role_permissions`, which stays in the schema): scheduled once at the start, on a thread
  of its own; once the live nodes agree on the schema (until then INFO `Filling
  system_auth.resource_role_permissons_index waits for the live nodes to agree on the schema, rescheduling`, at most
  once a minute), the fill reads every row of `role_permissions` and writes one index entry for each, then records the
  fill in its own `system."IndexInfo"` and logs at INFO `Filled system_auth.resource_role_permissons_index with an entry
  for each of the <n> rows of role_permissions`. An exception is logged at INFO, `Filling
  system_auth.resource_role_permissons_index failed, rescheduling` with the error, and the fill starts again after 10 s
  (an error ends it until the next start); a drain ends it; a fill not recorded when the node stops runs again at its
  next start. The writes are idempotent, so every node fills the whole index once, and so does a node added or replaced
  later. Until a node has filled it, a `DROP` run through that node finds the roles by filtering `role_permissions`
  instead. **Before any `DROP`** of a table, keyspace, function or role, wait until every node has logged the `Filled …`
  line and F3 has run: the fill and that filtering read `role_permissions` at `auth_read_consistency_level`
  (`LOCAL_QUORUM` by default), and before F3 a grant held by a minority of the replicas of `system_auth` can be missed
  by such a read. With `AllowAllAuthorizer` (authorization off on DSE, section 3b) nothing fills or reads the index and
  no node logs these lines: a `DROP` is allowed once every node runs `UPGRADING`, and F4 comes at the rolling restart
  that sets `CassandraAuthorizer`, whose first start fills the index (no `DROP` from that restart until every node has
  logged the `Filled …` line). Such a `DROP` revokes nothing: the grants on the dropped resource stay in
  `role_permissions`, the fill indexes them, and once `CassandraAuthorizer` runs they apply again to a resource created
  later with the same name. For each such resource, once it exists again and `CassandraAuthorizer` runs, run `LIST ALL
  PERMISSIONS ON <resource> NORECURSIVE;` as a superuser and `REVOKE` what it lists that is not wanted: both are refused
  for a resource that does not exist, and `AllowAllAuthorizer` supports neither, so they cannot run earlier. A `DROP
  ROLE` revokes nothing either: the role's own grants stay and apply again to a role created later with the same name;
  once it exists again and `CassandraAuthorizer` runs, run `LIST ALL PERMISSIONS OF <role>;` as a superuser and `REVOKE`
  what it lists that is not wanted. A grant missed by the fill of every node stays out of the index: F3 does not add it
  and the fill does not run again, so it survives the `DROP` of its resource *(not validated: unit and in-JVM tests
  only)*. To be certain for a resource, before its `DROP` run `LIST ALL PERMISSIONS ON <resource> NORECURSIVE;` as a
  superuser and `REVOKE` what it lists; before a `DROP KEYSPACE`, run it for `KEYSPACE <ks>`, `ALL TABLES IN KEYSPACE
  <ks>`, `ALL FUNCTIONS IN KEYSPACE <ks>` and each table and function of the keyspace, since the drop clears the grants
  of all of them: the listing reads `role_permissions` itself, at `auth_read_consistency_level`, not the index.
- **The switch to `NONE`.** `UPGRADING` and `NONE` write the same formats; `NONE` lifts the limit of 2038 on the
  expiration and deletion times a node creates (below). Once every node runs `UPGRADING` (F2 finished on every node of
  every data center) and F3 has finished, at a time the upgrade owner chooses: one more rolling restart, one node at a
  time, with `storage_compatibility_mode: NONE` and nothing else changed, as F2 stops and starts a node
  (`disablebinary`, 15 s, `drain` checked, stop, start; no file to delete); `compatstatus` must show
  `Storage compatibility mode   : NONE`, every node `UN`, counts right at ALL, monitoring green. Not during F3: a
  restart fails the repair sessions it interrupts. F4's fills need not have finished: a fill a restart ends runs again
  at the node's next start. Never set `NONE` while a node is still in the DSE 6 mode: a node in `NONE` creates times
  past 2038 that such a node cannot store (its commit log of version 7 cannot hold them, and the node fails at the next
  replay of that segment). A node started in `NONE` by mistake during F2: drain it, set `UPGRADING`, start it again
  (nothing to delete: `NONE` writes the formats of `UPGRADING`), and report how long it ran in `NONE`. Through it a TTL
  past 2038 was accepted (`NONE` keeps no limit), and the replicas still in the DSE 6 mode cannot store it: until they
  have gone through F2, any of them that stops without a successful drain may fail the replay of its commit log with `A
  local deletion time should not be a legacy overflowed value` (a drained node has no segment to replay). From DSE 5.1,
  such a TTL is written into the big `me` sstables of the replicas in the DSE 5.1 mode, where DSE 5.1 cannot read it
  after a rollback (`RUNBOOK-DSE51.md` sections 4 and 5).
- **TTLs past 2038.** A node in `UPGRADING` keeps the limit of 2038-01-19T03:14:06Z on the expiration and deletion times
  it creates, as in the 4.x modes, so that a replica still in a 4.x mode (`HCD_1`, or a DSE mode) never receives a later
  one; only a node in `NONE` creates later times (up to 2106). A TTL that would expire after the limit (above about 11
  years now), and every write to a table whose `default_time_to_live` is that long, is refused through a node in
  `UPGRADING` with `Request on table <ks>.<table> with ttl of <n> seconds exceeds maximum supported expiration date of
  2038-01-19T03:14:06+00:00. …` (`… with default ttl of <n> seconds …` for a table's default;
  `expiration_date_overflow_policy: REJECT`, the default) or written with its expiration capped to that date (`CAP`,
  which warns the client, and `CAP_NOWARN`). The same holds in the DSE 6 mode for the whole upgrade. During the switch
  to `NONE` the answer depends on the coordinator: accepted through a node already in `NONE`, refused or capped through
  a node still in `UPGRADING` (the replicas in `UPGRADING` store the later time correctly). So no client writes such a
  TTL until every node runs `NONE`. Data already written with a later time is read as before. The offline tools and the
  clients that write sstables (`CQLSSTableWriter`, `sstableloader`) do not read the storage mode of the cluster and can
  produce later times: bulk-load no data with expiration or deletion times past 2038 (`sstableloader`, `nodetool
  import`) before every node runs `NONE`. A known defect, to be fixed separately: on a table of the trie (`bti`) format,
  the sstables a node in `NONE` writes (version `cc`, the default) keep in their statistics a largest local deletion
  time capped at 2038, so after 2038 compaction can take an sstable that holds only data with such TTLs for fully
  expired and drop it. *(Not validated: unit and in-JVM tests only.)*
- **NodeSync after the upgrade.** HCD 2.0 has no NodeSync, and nothing in it replaces NodeSync. The `nodesync` maps
  stay in the schema (with the flags off since section 1 item 6); HCD 2.0 keeps and ignores them, accepts the
  `nodesync` option of `CREATE TABLE` with the warning `The unsupported 'nodesync' table option was ignored.`, and its
  repair covers every table whatever the flag. After F3, schedule regular repairs, as on any Apache Cassandra cluster:
  every table that takes deletes, in a keyspace with more than one replica, repaired in full at least once within its
  `gc_grace_seconds` (for example `nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed`, on
  every node in turn, as F3 does), with a margin for a repair that fails and must run again. Choosing a repair tool or
  schedule is outside this runbook.
- Nodes already restarted in `UPGRADING` show peers still in the DSE 6 mode with an `X_11_PADDING` JSON in
  `nodetool gossipinfo` until those peers restart; this is harmless.
- Settings that stay after the switch to `UPGRADING` (to change later, one rolling restart each, not part of this
  procedure): `paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`; the `metadata/nodes.migrated` directory
  stays. `-Dcassandra.trie_index_format_version` is not among them: F2 removes any such line left by an earlier version
  of this runbook.
- `paxos_variant: v1` is pinned: DSE has no Paxos v2, so exactly `v1` is required for the whole mixed phase (in the DSE
  6 mode the node refuses to start, and refuses a runtime change, with any other variant, including
  `v1_without_linearizable_reads_or_rejected_writes`, which would make LWTs non-linearizable against DSE), and it stays
  at least until the largest `gc_grace_seconds` (at the time of the upgrade) of the tables that used LWTs has passed
  since the last DSE node was upgraded: DSE's Paxos state in `system.paxos` expires then. Before that, under v2 a Paxos
  repair loses a proposal a DSE coordinator got accepted but not committed. After the switch to `UPGRADING` nothing
  enforces the pin: it is this procedure's rule (see also section 3b step 3).
- Grants, role changes and schema changes are allowed again (`DROP` only after F4), and so are topology operations;
  `GRANT ALL` writes `UNMASK` and `SELECT_MASKED` again.

## <a id="s6"></a>6. Troubleshooting

| Symptom | Where |
|---|---|
| A node refuses to start, or an operation or query is refused | appendix A: look the text up by its first words |
| The first start of an upgraded node exits with `Exiting forcefully due to file system exception on startup` | below |
| `Not a DSE 6 messaging version: <n>` on an LWT or a read of `system.paxos` | below |
| `storage_compatibility_mode <mode> requires paxos_variant v1, found <variant>` | below |
| ERROR `Batch <id> of system.batches was written by another version of the software, at messaging version <v> that this node does not decode; it is kept and not replayed. …` | below |
| `nodetool replaybatchlog` or a decommission fails with `<n> batches of system.batches written by another version of the software, …` (`1 batch of …` for one) | below |
| ERROR `Batchlog replay failed`, or `nodetool replaybatchlog` fails, with `Batch <id> of system.batches (messaging version <v>) cannot be decoded; …` | below |
| At DSE's start after a rollback, or HCD 2.0's first start in `UPGRADING`: `Unexpected files detected for sstable [<name>]: …` | below |
| `Server is shutting down` at a client | "Stopping a node"; appendix C |
| A DSE node `DN` on an upgraded node after its restart | section 3b step 6, section 3b "Seeds" |
| An upgraded node `DN` on another upgraded node for minutes, its gossip current | section 3b step 6c |
| After a rollback with internode TLS, other nodes show the rolled-back node `DN` and requests through it fail | below; section 4, "With internode TLS on DSE 6.9" |
| ERROR `Unexpected error while negotiating internode protocol handshake` on a DSE node | expected on a node rolled back to DSE, at most once per upgraded node at its DSE start (section 4, "What to expect in the logs at DSE's start"); expected on every DSE node while a tool of this software, such as a refused `sstableloader`, contacts the DSE nodes; anywhere else, report it (section 3b step 5) |
| `Hints not acknowledged by DSE node` | section 3b, "Hints to DSE nodes" |
| `Finished hinted handoff of file <file> to endpoint /<peer>: <host id>, partially` every few seconds for the same file, and `Hints not acknowledged by DSE node`, with `Cannot write message READS.NODESYNC ... to legacy node` on that DSE node | NodeSync left on: section 1 item 3 |
| `Left DSE 6 hints file`, `Marked DSE 6 hints file`, `Skipped <t> hints of unknown tables` | section 3b step 4, "DSE's hints files"; appendix A.10 |
| A DSE coordinator fails SAI queries (`Cannot write message … to legacy node`) | section 3b step 6b |
| After the last rollback (no node on HCD 2.0), a repair on DSE fails, writes to the rolled-back node or reads at `ALL` time out, or a DSE node logs `Cannot write message <verb> … to legacy node` (for example `READS.MULTI_RANGE_READ`), `serializedSize() called with non-matching version` or `Group <x> does not support messaging version <x>` | section 4, "After the last rollback": every DSE node is restarted before any repair, with or without internode TLS; if it happens after those restarts, report it |
| `WriteTimeout` (write type `CAS`) to a serial read | section 0 |
| `schema push (ignored)` in `compatstatus`, DSE schema version changed | section 0 |
| A node, DSE or HCD 2.0, is gone for good (host lost or retired) during the upgrade | below |
| WARN `not retrying the encrypted internode connections to <peer>` | section 1, "Internode TLS: no plain-text retry towards DSE nodes"; appendix A.9 |

### <a id="s6-paxos"></a>`Not a DSE 6 messaging version: <n>` (reading `system.paxos`)

HCD 2.0 reads the Paxos state DSE wrote (messaging versions 256, 512, 768, 1024, 1280 and 1536). A row stored with any
other version of 256 or more in `proposal_version` or `most_recent_commit_version` fails with this error (an
`IllegalArgumentException`) each read that decodes it. Such a row comes only from the `system.paxos` sstables DSE wrote
before the upgrade, with the TTL of the table's `gc_grace_seconds`, and the reads treat its expiration differently:

- LWTs and Paxos repairs of its partition load the Paxos state with a read time of zero, which takes expired cells as
  live, and decode both the proposal and the commit: they fail until the row has expired and a compaction of
  `system.paxos` has rewritten the sstable that holds it.
- The rebuild of the uncommitted Paxos data at a start (the first start of HCD 2.0) reads at the current time and
  decodes a proposal only to check whether it is empty: it can fail on a proposal of an unknown version until that
  proposal expires.

To remove the row sooner, while step 1 returns a write time for the column with the unknown version (`proposal_version`
or `most_recent_commit_version`; `writetime` reads at the current time and returns none for an expired cell), as a
superuser connected to each replica in turn (`system.paxos` is local to each node):

1. Read the write times of the row: `SELECT writetime(in_progress_ballot), writetime(in_progress_read_ballot),
   writetime(proposal_ballot), writetime(proposal_version), writetime(most_recent_commit_at),
   writetime(most_recent_commit_version) FROM system.paxos WHERE row_key = <key> AND cf_id = <table id>;`
2. Delete that one row above the largest of them: `DELETE FROM system.paxos USING TIMESTAMP <largest + 1> WHERE
   row_key = <key> AND cf_id = <table id>;`. One row per statement; never delete a range of `cf_id` (not supported,
   not tested).
3. During the mixed phase repair is refused: the next serial read or LWT of the partition completes the round. After
   the switch to `UPGRADING`, run `nodetool repair --paxos-only <keyspace> <table>`.

Once the cell with the unknown version has expired, run `nodetool compact system paxos` instead, on each upgraded
replica that logs the error.

Each failed load of Paxos state also logs a suppressed `AssertionError` from `PaxosState.close`; it is a known side
effect of the failure (a double close), not a separate problem.

### <a id="s6-variant"></a>`storage_compatibility_mode <mode> requires paxos_variant v1, found <variant>`

In the DSE 6 mode the node starts only with exactly `paxos_variant: v1`. The texts are `storage_compatibility_mode
<mode> requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2` for a v2 variant, and
`storage_compatibility_mode <mode> requires paxos_variant v1, found v1_without_linearizable_reads_or_rejected_writes:
with it SERIAL and LOCAL_SERIAL reads propose nothing, which breaks the linearizability of LWTs against the DSE nodes`
(`<mode>`: `DSE_6_8` or `DSE_6_9`). Set `paxos_variant: v1` (or remove the line: `v1` is the default) and start again. A
change at runtime (JMX) to `v1_without_linearizable_reads_or_rejected_writes` gets the same text, not counted; a change
to a v2 variant is refused first, in every mode while the upgrade is in progress, with `storage_compatibility_mode <mode> refuses changing paxos_variant to <variant>: it is not available while
the upgrade from DSE is in progress`, counted by `nodetool compatstatus`.

### <a id="s6-batch"></a>A batch of `system.batches` that cannot be decoded

HCD 2.0 replays the batches DSE left in `system.batches` (versions 768, 1024, 1280 and 1536 with DSE's 6.8 layout, 256
and 512 with the 4.0 layout), and DSE 5.1's (versions 10 and 11), in every mode.

A batch stored at a version this software does not decode (none of its own, of DSE 5.1's or of DSE 6's) is kept in
`system.batches`, untouched and not decoded, in every mode, with the ERROR `Batch <id> of system.batches was written by
another version of the software, at messaging version <v> that this node does not decode; it is kept and not replayed.
…`, which goes on with the ways to recover it (save the row; insert it into `system.batches` of a node running the
software version that wrote it and restart that node, before the smallest `gc_grace_seconds` of its tables has passed;
delete it here only once its mutations are found on their replicas, or their loss is accepted). The ERROR is logged once
for each batch, and again after a restart of the node; the other batches of the replay cycle are replayed. While a kept
batch is there, `nodetool replaybatchlog` replays the others and then fails with `<n> batches of system.batches written
by another version of the software, at a messaging version this node does not decode, are kept and not replayed: <ids>.
…` (`1 batch … is kept` for one; the first ten ids, then `and <m> more`; the text ends with the same recovery, `<id>`
left as is, and `Then retry`). A decommission the upgrade does not refuse (appendix A.7) is refused with the same text
before the node changes any state; a batch that fails to decode at the decommission's own replay, below, fails it after
the node has started leaving. In the DSE 5.1 mode a batch kept for a replica the node could not reach ([RUNBOOK-DSE51.md
section 3b](RUNBOOK-DSE51.md#s3b)) is another case: it does not fail `nodetool replaybatchlog`.

A batch at a version this software decodes whose decoding fails with an error other than an I/O error (a column added
by a schema change that has not reached this node yet, or a damaged row) stops the replay cycle at it: the batches
before it are replayed and deleted, the scan does not move past it, and the next cycle (every 10 seconds) decodes it
again; the batches after it wait. The scheduled replay logs, at most once a minute, the ERROR `Batchlog replay failed`
with the cause `Batch <id> of system.batches (messaging version <v>) cannot be decoded; the replay stops at it and tries
again at its next run. If it keeps failing, check the schema agreement (nodetool describecluster); if the schema agrees,
the row is corrupt: repair the keyspaces written by logged batches, then delete the row on this node (DELETE FROM
system.batches WHERE id = <id>)`; `nodetool replaybatchlog` fails with the same error. During the upgrade the schema
agrees when `nodetool describecluster` shows the versions of section 3a P2; repair is refused during the mixed phase, so
a damaged row is saved and deleted as below.

A batch whose decoding fails with an I/O error (a cut or damaged mutation, a table this software does not have) is
neither case: it is deleted with the WARN `Skipped batch replay of <id> due to <reason>` and its writes are dropped
(appendix A.10). The mutations of a kept or undecodable batch may be missing on some replicas. To drop it, as a
superuser: save the batch the error names (`SELECT id, mutations, version FROM system.batches WHERE id = <id>` with
cqlsh connected to that node), and delete it on that node (`DELETE FROM system.batches WHERE id = <id>`) only once its
writes are found on their replicas, or the upgrade owner accepts their loss: the saved row keeps its bytes, not its
writes, and a repair of the tables it writes to once the upgrade is finished (repair is refused during the mixed phase)
restores only the writes that reached at least one replica. A batch older than the `gc_grace_seconds` of its tables
would not be replayed even if it could be decoded. DSE 6.9.26 stores its batches at version 1536 and DSE 6.8.65 at 1024,
both decoded and replayed in test runs. *(A batch that cannot be decoded: unit tests only.)*

### <a id="s6-txn"></a>`Unexpected files detected for sstable [<name>]: last update time [...] should have been [...]`

Followed by `Cannot remove temporary or obsoleted files for <ks>.<table> due to a problem with transaction log files`.
The stats file of an sstable that a transaction log of HCD 2.0 made obsolete was written again after the log (for
example a level or `repairedAt` change racing with the drain: the reason the base software left the stats file
out of the records outside the DSE 6 mode), and the start refuses the log. At DSE's start after a rollback: report it,
and complete the log by hand as section 4 says ("Then restore and start DSE") only with the upgrade owner's go-ahead.
The same lines can appear at HCD 2.0's first start in `UPGRADING` (F2), for a remove record written in the DSE 6 mode:
the DSE 6 mode accepts such a record (it took the stats file's time), a start outside it accepts it only while that time
is still the latest of the sstable's files. The refusal comes after the commit log has started, so that node can no
longer start in the DSE 6 mode, which would complete the log (section 5, "The point of no return of each node").
Prevention: F2's check, after the drain and before the files of the upgrade are deleted, that no transaction log is
left; one found is completed by a start in the DSE 6 mode, then F2 is done again. If the refusal happens anyway: report
it, and only with the upgrade owner's go-ahead, HCD 2.0 stopped, complete the log by hand as a start would (when its
last line starts with `COMMIT:`, the files of each sstable a `REMOVE:` line names; otherwise those of each sstable an
`ADD:` line names; then the log), moving the files aside rather than deleting them, every copy of the log included (a
transaction writes one in each data directory it touches); then start the node again in `UPGRADING`, and keep what was
moved until F3 has run. A drained node holds such a log only when a level or `repairedAt` change raced with the drain.
*(Not validated: DSE refusing such a log was observed; a drain leaving one was not, nor this completion at a start in
`UPGRADING`.)*

### <a id="s6-tls-dn"></a>After a rollback with internode TLS, the other DSE nodes show the rolled-back node `DN`

*Symptom* (observed on DSE 6.9.26, `internode_encryption: rack`, DSE's `enable_legacy_ssl_storage_port: false`, the
rolled-back node the only upgraded node): after a node is rolled back to DSE (section 4), `nodetool status` on each
other DSE node shows it `DN`, and it stays so until one of those nodes is restarted (in one case for about 90 minutes,
until each was restarted); on the rolled-back node, `nodetool status` shows itself `UN` (and most likely the stuck DSE
nodes `DN`: inferred from its log). Every client request it coordinates fails at once with `Unavailable`
(`Cannot achieve consistency level QUORUM`, one alive replica: itself); requests coordinated by the other nodes succeed.
Before any DSE restart, no WARN or ERROR line of the other DSE nodes names it. To confirm: on the rolled-back node,
`ss -tln` lists `storage_port` (7000) but not `ssl_storage_port` (7001); on each other DSE node, `system.log` repeats
the INFO `Creating SSL handler for <rolled-back node>:<ssl_storage_port>` (once a second or more often), `ss -tn` shows
no connection to the rolled-back node (or only one from it, to its own `storage_port`, opened at the rolled-back node's
start), and `nodetool gossipinfo` shows it with `STATUS:<n>:hibernate,true` and `heartbeat:0`.

*When it was seen:* after rollbacks where every other node ran DSE, and on one DSE node in a rollback with two data
centers and another node still upgraded (below). In another rollback with the same DSE release, settings and build,
with another node still on HCD 2.0, the other DSE node saw the rolled-back node `UN` within a minute, without a
restart, and dialed it on `storage_port`. Expect the symptom at least after the rollback of the only upgraded node;
with another node still upgraded it may or may not appear; check for it after any rollback (section 4, T2).

*Cause:* while the node ran HCD 2.0 the other DSE nodes dialed it on its `ssl_storage_port` (section 0); after the
rollback they go on dialing that port, where DSE 6.9 listens only with `enable_legacy_ssl_storage_port: true`. At the
rolled-back node's start each other DSE node dials its `storage_port` once, receives its first gossip state
(`hibernate`; DSE announces a dead state from its gossip start until its own `NORMAL`), marks it down and from then on
dials `ssl_storage_port` only; they apply no later state of the rolled-back node, and it applies none of theirs. A node
that reaches the rolled-back node ends it for the others: an upgraded node, which dials DSE 6.9.26 on `storage_port`, or
a DSE node just restarted. It most likely passes the rolled-back node's state on to the other DSE nodes (inferred); the
other DSE nodes can then show it `UN` by themselves, about two minutes later, once both sides have reset their
connections after 11 failed echo attempts (WARN `Resetting connection pool to <address>, too many failed echo attempts:
11`) and the rolled-back node has connected to them again. It needs an encrypted pair: rollbacks without internode TLS
do not show it. How a DSE node gets there or out (inferred from the timing of the logs and from DSE 6.9.26's code): when
it marks the rolled-back node down on that dead state, it opens its connections to it again on `ssl_storage_port`: at
the node's generation change DSE stores the messaging version the node gossiped before, HCD 2.0's 12, over the one an
earlier connection from the node gave, and ignores the node's new version while its state is the dead one; a connection
that the rolled-back node opens to it after that moves it to `storage_port`. At its gossip settle the rolled-back node
opens its message connections only to the nodes it holds alive, so a DSE node it reached before that node marked it
down, and could not reach again, stays on `ssl_storage_port`. With DSE's legacy TLS port on, the same sequence does no
harm: DSE listens on `ssl_storage_port` too.

*With several data centers* (observed on DSE 6.9.26, `internode_encryption: dc`, the legacy port off, another node
still upgraded): every other node showed the rolled-back node `DN` until it had joined (its own `NORMAL` line), whatever
its data center and product; all but one showed it `UN` seconds after that line, by themselves. One DSE node of the
other data center, the first the rolled-back node dialed at its start, stayed `DN`; the rolled-back node's own log had
marked every peer `UP` except that node (its view most likely showed only that node `DN`: inferred). It was restarted
at its turn and every node then showed the rolled-back node `UN` (section 4, T2). It would most likely have been freed
about 94 s after that line, by the echo reset of the rolled-back node (inferred).

*Remedy:* section 4, "With internode TLS on DSE 6.9": `nodetool disablebinary` on the rolled-back node (T1); then, once
its `system.log` shows its own `NORMAL` line, `nodetool status` on it: of the DSE nodes it shows `DN`, the restart
candidates are those it sends no echo to, and those still `DN` in its view after its WARN `Resetting connection pool to
/<that node>, too many failed echo attempts: <x>` (or after 10 minutes); restart them one at a time, each only if it
still shows the rolled-back node `DN` at its turn (with several data centers, those outside its data center first), each
behind the restart gate (the restarted node shows every node `UN`, the rolled-back node shows it `UN`, polled every 10 s
on those two nodes, its client port is open, and the clients' errors are watched for the rest; stop and report if that
takes more than 10 minutes), never an upgraded node; then T3 (P1, then `nodetool enablebinary` on it). After the last
rollback, every DSE node that T2 did not restart is then restarted the same way before any repair, the rolled-back node
last (section 4, "After the last rollback"). *Prevention:* DSE's legacy TLS port on every DSE node before the first
upgrade, which section 1 requires ("Internode TLS on DSE 6.9"). If this happens with that setting, or on DSE 6.8, report
it to the upgrade owner.

### <a id="s6-first-start"></a>The first start exits: `Exiting forcefully due to file system exception on startup`

The steps are in [RUNBOOK.md](RUNBOOK.md#s6-first-start). Cause: DSE's zero-copy streaming, when it sends part of an
sstable, writes it without `TOC.txt` and `Digest.crc32` (DSE logs `ZeroCopySSTableWriter … Writing partial component
DATA to <Data.db file>`), and without `Filter.db` when it cannot build the filter (the WARN `Cannot recreate bloom
filter due to lack of estimate for SSTable keys`); DSE reads one without `Filter.db` with a filter that lets every key
through. An earlier build rebuilt the missing bloom filter at its first start from the whole partition index of the
original sstable, which such an sstable shares: the read of a key outside the part streamed failed with an
`EOFException`, and the disk failure policy stopped the node after it wrote the upgrade marker and a commit log segment,
which is why the way back is the full rollback of section 4. This version rebuilds the filter from the keys of the part
streamed, and reads and compacts such an sstable from that part *(unit tests only)*: the crash is not expected, and the
steps stay for the case it happens. Seen after the full repairs of section 1, on `system_auth.role_permissions` and on
an application table. The preflight blocks on the sstables (`SSTABLE_WITHOUT_TOC`); `nodetool upgradesstables -a` on DSE
rewrites them complete. *(Validated on DSE 6.9.26 in one data center, with an earlier build: the crash, the rollback,
the rewrite on every DSE node, a clean inspection and the upgrade again; and, in a second cluster, the rewrite before
the first node.)*

### <a id="s6-lost-node"></a>A node lost for good during the upgrade

*(Validated, with an earlier build, on DSE 6.9.26 in one data center of three nodes, for a lost DSE node and for a lost
HCD 2.0 node, up to the assassination: the node gone from the rings of the upgraded and the DSE nodes. Not validated:
this version's texts, several data centers, DSE 6.8.)* While the upgrade is in progress (a node in a DSE mode, or a node
that still knows a DSE peer) HCD 2.0 refuses every removal that streams and every new or replacement node:
`storage_compatibility_mode <mode> refuses removenode: it is not available while the upgrade from DSE is in progress`
(likewise `replacing a node`, `bootstrapping a new node`, `decommission`). DSE nodes cannot stream with HCD 2.0 nodes,
so a removal with streaming cannot be made safe in the mixed cluster. `nodetool assassinate` and `nodetool removenode
force` stream nothing and stay allowed; each logs the WARN `assassinate of <node> during the DSE upgrade: nothing is
streamed, so their ranges keep fewer replicas until a repair after the upgrade` (`removenode force of <nodes> …`). The
lost node, `DN`, stops every further upgrade (section 3a, P1), and F1 of section 5 cannot pass while it is in the ring:
the assassination is the way on. HCD 2.0 cannot tell a node lost for good from one that is down for a while (restarting,
being upgraded or rolled back): the operator makes sure first, as for any removal. Every step with the upgrade owner's
go-ahead.
1. Confirm out of band that the node is gone for good: its process stopped, its host retired or unreachable for good.
2. On an upgraded node that shows it `DN`: `nodetool assassinate <address>`. Then run `nodetool status` on every node,
   DSE and upgraded: none may list the lost node any more; if one does, the nodes disagree on the replicas of its
   ranges: stop and report. Never assassinate through a DSE node during the mixed phase (section 1 item 5).
   The assassination holds the gossip stage of the node that runs it for the ring delay (30 s by default), and the
   other nodes mark that node down for about a quarter of a minute: with a replica already lost, the ranges it shares
   with the lost node lose `QUORUM` (or `LOCAL_QUORUM`) for that time. Run it at low traffic, from one node only.
   *(Seen on DSE 6.9.26: unavailable errors and write timeouts at the clients for about 16 s, no data lost.)*
3. Until the repair, the nodes that took over the lost node's ranges hold none of its data: a read at `QUORUM` or
   `LOCAL_QUORUM` that pairs such a node with a replica that missed a write can miss that write when the write reached
   only the lost node and one other replica; plan for it (the applications, the deadline of section 1 item 6).
4. No replacement during the upgrade: add a new node after the switch to `UPGRADING` and the repair, once no node knows
   a DSE peer.
5. After the switch to `UPGRADING`: F3 (section 5), within the deadline of section 1 item 6 (`gc_grace_seconds`).
6. DSE keeps its own record of its peers: after a rollback to DSE, an assassinated node is back in DSE's ring, down, and
   must be removed again there with DSE's `nodetool removenode`.

## <a id="a"></a>Appendix A. Error and refusal texts

The refusals and the texts an operator acts on, as HCD 2.0 prints them. `<…>` marks a value the node fills in; `…` marks
a part left out here; square brackets around a `<…>` placeholder alone are printed by the node (a list), other square
brackets mark a part present only in some cases. "Refused at startup" texts end the start: the node logs them at ERROR
and exits. The texts name no remedy: what to do in this procedure is given below for each. Left out: DEBUG and INFO
lines that need no action, and the WARNs of rare file-system failures (they name the file).

Every refusal of an operation, a request or a DSE trace has one form, `storage_compatibility_mode <mode> refuses
<what>: <reason>[; found: <list>]`, and is counted under `<what>` by `nodetool compatstatus` (`Requests refused
(upgrade)`); the configuration refusals of A.1 and A.2 keep their own texts. `<mode>` is the node's
`storage_compatibility_mode`: `DSE_6_8` or `DSE_6_9`, or `UPGRADING` (or `NONE`) on a node that still knows a DSE
peer (a peer at a pre-4.0 messaging version or gossiping DSE's own `NET_VERSION`, unless it left the ring). The
refusals name no DSE peer: `nodetool compatstatus` lists the same peers, in every mode, whatever pre-4.0 `NET_VERSION`
they gossip (`DSE peers`, one line per peer with its release, its `NET_VERSION` or `NET_VERSION unknown`, and its DSE
version when gossiped). The reasons: `it is not available while the
upgrade from DSE is in progress` (wait for the switch to `UPGRADING` on every node, section 5), `DSE could not read
what it writes after a rollback`, `this software does not enforce them` and `this software does not support them;
remove them on DSE as the preflight report says`.

Override properties go into `conf/jvm-server.options` (or `JVM_EXTRA_OPTS`) as `-D<property>=true`; none is used
without the upgrade owner's decision. `cassandra.storage_compatibility_mode.allow_ddl` logs nothing;
`cassandra.storage_compatibility_mode.ignore_dse_peers` and
`cassandra.storage_compatibility_mode.ignore_dse_restrictions` log a WARN when they act (appendices A.2 and A.3).

### <a id="a1"></a>A.1 Configuration of the mode, refused at startup

`<mode>` is the value of `storage_compatibility_mode`, `DSE_6_8` or `DSE_6_9`.

* `cassandra.client.storage_compatibility_mode: <value> is not accepted, expected DSE_6_8, DSE_6_9 or DSE_5_1` (a
  client that reads no `cassandra.yaml`, such as `CQLSSTableWriter`, refused at its initialisation) — set the property
  to the node's `storage_compatibility_mode`, or remove it (section 3b, "Offline sstable tools").
* `storage_compatibility_mode <mode> requires paxos_variant v1, found <variant>: DSE 6 has no Paxos v2`, and, for
  `v1_without_linearizable_reads_or_rejected_writes`, `…: with it SERIAL and LOCAL_SERIAL reads propose nothing, which
  breaks the linearizability of LWTs against the DSE nodes` — set `paxos_variant: v1` (section 6). The second
  text also refuses a runtime change (through JMX) to that variant, not counted; a runtime change to a v2 variant gets
  the refusal of appendix A.7 instead.
* `storage_compatibility_mode <mode> requires sstable.selected_format bti, found <format>: DSE 6 only reads its own
  trie format` — set `sstable: selected_format: bti`.
* `storage_compatibility_mode <mode> requires the default compression selector, but
  cassandra.sstable.compression.selector.class=<class>: that class chooses the compressor of new tables, flushes and
  compactions, which DSE 6 is not known to read; remove -Dcassandra.sstable.compression.selector.class from the JVM
  options (conf/jvm-server.options or JVM_EXTRA_OPTS for the node, conf/jvm-clients.options or JVM_OPTS for a tool),
  then restart the node or run the tool again` — remove the property where the text says.
* `storage_compatibility_mode <mode> requires flush_compression fast or table, found <value>: flushes would write
  sstables compressed with <compressor>, which DSE 6 is not known to read; set flush_compression: fast in
  conf/cassandra.yaml, then restart the node or run the tool again` — set `flush_compression: fast`, or remove the line
  (section 3b step 3); `<compressor>` is `AdaptiveCompressor` for `adaptive` and `NoopCompressor` for `none`.
* `storage_compatibility_mode <mode> requires trie index format version bb, but
  cassandra.trie_index_format_version=<value>: DSE 6 cannot read newer trie indexes` — remove the property (the mode
  sets `bb` itself), or set it to `bb`.
* `storage_compatibility_mode <mode> requires trie index format version bb, but the format was already initialised
  with <version>; start with -Dcassandra.trie_index_format_version=bb` — add that property and start again.
* `cassandra.storage_compatibility_mode.dse_version is '<value>': it must be '6.8.1' or 'none'` — remove the property
  (default `6.8.1`) or set `none` (section 3b step 6b).
* `The DSE upgrade marker <path> is not of DSE 6: set the storage_compatibility_mode of the release it names` — the node
  is part of an upgrade from DSE 5.1 (its marker names DSE 5.1). Restart it in `DSE_5_1` and follow
  [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md), never in a DSE 6 mode: it would write sstables and commit log segments DSE 5.1
  cannot read, and the rollback to DSE 5.1 would fail. The check reads the content the marker got at the node's first
  start in a DSE mode (`DSE 6 …` or `DSE 5.1 …`), before the commit log starts, so the refused start wrote nothing. A
  marker whose content does not start with `DSE ` refuses no mode; one that cannot be read refuses none either, and the
  node logs the WARN `Unable to read the DSE upgrade marker <path> (<error>): the release it names is not checked`: make
  the file readable by the user HCD 2.0 runs as.

Expected at every start in the DSE 6 mode (WARN): `Running in storage_compatibility_mode <mode>: the node writes trie bb
sstables with numeric generations and speaks the pre-4.0 dialect with DSE 6 peers`. With
`uuid_sstable_identifiers_enabled: true` (WARN): `storage_compatibility_mode <mode> forces
uuid_sstable_identifiers_enabled off: DSE 6 only parses numeric sstable generations` — set it to `false`. With
`dse_version=none` (WARN): `This node gossips no DSE version (cassandra.storage_compatibility_mode.dse_version=none):
the index range reads of DSE nodes to it fail unless they run with -Ddse.disable_endpoint_group_range_reads=true` —
expected only with the fallback of section 3b step 6b. Nothing checks that `<mode>` is the one of the cluster's DSE
release (`DSE_6_8` or `DSE_6_9`), nor a switch between the two: section 3b step 3 sets it, and section 2 says what a
wrong one does.

### <a id="a2"></a>A.2 Startup checks, refused at startup

* `cannot enter storage_compatibility_mode <mode>: the node already ran without it; DSE 6 could not read these files
  after a rollback: <files>. Restore the node from its pre-upgrade snapshot` — the node ran HCD 2.0 outside the DSE 6
  mode (it wrote trie sstables newer than `bb`, big sstables newer than `me`, UUID-named sstables or a commit log
  segment of HCD 2.0's own version; sstables of an offline tool run with another `cassandra.yaml` are listed too).
  Section 4 removes none of these files: its restore replaces only `system` and `system_schema`, its list of removed
  files names only the commit log segments of version 7, and section 4 step 5's check stops on them. Stop and report to
  the upgrade owner, who chooses: the node restored from its pre-upgrade snapshot and, for its node metadata, from the
  copy of section 3b step 1; or, only when that data is replicated on other nodes, the files deleted (this node's copy
  of their data is lost) and the node repaired after the switch to `UPGRADING` (F3). If
  `<metadata_directory>/nodes/local` is missing, HCD 2.0 started on the node outside the DSE 6 mode and moved DSE's node
  metadata to `<metadata_directory>/nodes.migrated`: section 4 step 5 puts back the copy that section 3b step 1 made. A
  start outside the mode whose move of `nodes/` failed leaves `nodes/local` in place, with only a WARN `Failed to
  archive CC4 nodes directory …`. No override. After the switch to `UPGRADING`: a node set back to the DSE 6 mode after
  a start in `UPGRADING` that got past its configuration and the marker check, even a failed one, gets this refusal (its
  list holds the commit log segments `CommitLog-110-…` that start wrote and/or its `cc` sstables if it flushed): the
  return to the DSE 6 mode is not offered; set `storage_compatibility_mode: UPGRADING` again and start the node (section
  5).
* `Unable to verify commit log segments on disk: cannot list <directory>` — make the commit log directory readable by
  the user HCD 2.0 runs as.
* `storage_compatibility_mode is <value> but the DSE upgrade marker <metadata_directory>/dse-upgrade-in-progress
  exists: delete it once every node runs this software, or set
  -Dcassandra.storage_compatibility_mode.ignore_dse_peers=true` — `<value>` is the node's storage mode (`UPGRADING` at
  the switch). A node started outside the DSE 6 mode before the switch to `UPGRADING`, or a switch with the marker left.
  The check runs before the commit log starts, so the refused start wrote nothing. Before the switch: set
  `storage_compatibility_mode` back to the value of the cluster's DSE release. At the switch: check F1, then delete the
  marker as F2 says. The marker is the only evidence of the upgrade on disk; the override is for a lost marker only,
  once F1 holds. A marker that cannot be looked up refuses nothing (below).

Logged (not refusals): INFO `Wrote the DSE 6 upgrade marker <path>` at the first start in the DSE 6 mode; WARN `Unable
to write the content of the DSE 6 upgrade marker <path>: write the line 'DSE 6 upgrade in progress' into it, or a start
in the mode of the other DSE release is not refused` — write that line into the file; ERROR
`Unable to write the DSE 6 upgrade marker <path>: create it by hand, or a later start without the DSE 6 mode is not
refused` — create the file by hand with the line `DSE 6 upgrade in progress` (the release the check of appendix A.1
reads), owned by the user HCD 2.0 runs as. With the override, WARN `Ignoring the DSE upgrade marker <path>
(cassandra.storage_compatibility_mode.ignore_dse_peers=true): DSE peers, if any, are unreachable`. WARN `Unable to check
for the DSE upgrade marker <path>: the start with storage_compatibility_mode <value> is not refused by it` — the
metadata directory cannot be searched, so a start outside the DSE 6 mode went ahead without the check of the marker:
make the directory searchable by the user HCD 2.0 runs as. If a DSE node still runs, the node has started outside the
mode, the point of no return (section 5): stop it and report to the upgrade owner. With an EC2 snitch on the standard
names (the default of HCD 2.0), the upstream check refuses the start of a node that ran DSE with `Cannot start node if
snitch's data center (<dc>) differs from previous data center (<dc>). …` (or the same for the rack): set
`ec2_naming_scheme=legacy` in `cassandra-rackdc.properties`, with the `dc_suffix` of DSE's `cassandra-rackdc.properties`
when it sets one (the preflight's `EC2_NAMING`, section 1 item 0), and start again; do not use `cassandra.ignore_dc` or
`cassandra.ignore_rack`.

### <a id="a3"></a>A.3 DSE access controls ([SECURITY.md](SECURITY.md)), refused at startup

* `storage_compatibility_mode <mode> refuses starting with DSE access controls: this software does not enforce them;
  found: [<entries>]` — `<entries>` are `RESTRICT role '<role>' on <resource>: [<permissions>]`, `row-level grant role
  '<role>' on rows/…: [<permissions>]` and `table <ks>.<table> restricted to rows`, at most 100, then `and <n> more`.
  Ignored, each would open access. The check runs once, at startup, before the node joins the ring: it reads this
  node's replica of `system_auth.role_permissions` and the schema, whatever authorizer is configured (it fails closed:
  with one that enforces nothing, such as `AllowAllAuthorizer`, the controls are not enforced either). A table carrying
  DSE's row-level extension is refused whether or not `allow_row_level_security` is on in DSE's `dse.yaml`, which HCD
  2.0 cannot read. The partitions other replicas hold are covered by the preflight report of every DSE node and by the
  rule that no grant changes between the preflight and the end of the upgrade ("Security first"): a control added on
  DSE after the preflight is seen by no check. Remedy: roll the node back (section 4), remove the controls on DSE
  (`UNRESTRICT`, `REVOKE` of the row-level grants, `UNRESTRICT ROWS ON <ks>.<table>`), run the preflight again on every
  node, then section 3 again. The rows of this node's replica may be stale: it may hold partitions it no longer owns
  (once rolled back, run `nodetool cleanup system_auth` on it on DSE), or miss a removal made on DSE while it was down
  (once rolled back, hints or `nodetool repair system_auth` on DSE deliver it).
* WARN `No system_auth.role_permissions in the schema: no DSE grant to check` — a node DSE ran always has that table:
  stop and report it.

Logged: with the override, WARN `Dropping DSE access controls this software does not enforce
(cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): [<entries>]` — access opens up accordingly; only by
the upgrade owner's decision. WARN `Dropping DSE AUTHORIZE FOR delegations this software does not have: [role '<role>'
on <resource>: [<permissions>]]` — these roles can no longer grant: grant them `AUTHORIZE` after the switch to
`UPGRADING` if they must (`SECURITY.md` section 2). From the authorizer, as it reads DSE's grants: WARN `Ignoring the
unknown permission '<permission>' granted to role '<role>' on '<resource>' in system_auth.role_permissions; grant an
equivalent if one exists (logged once per permission name)` (`PROXY.LOGIN`, `PROXY.EXECUTE` and the other DSE-only
permissions); INFO `Reading UPDATE and TRUNCATE granted together to role '<role>' on '<resource>' in
system_auth.role_permissions as MODIFY (logged once)`; WARN `Ignoring the permission '<UPDATE|TRUNCATE>' granted alone
to role '<role>' on '<resource>' in system_auth.role_permissions: MODIFY would also grant <TRUNCATE|UPDATE>; GRANT
MODIFY if both are needed (logged once per role and resource)` — the role loses that permission: `GRANT MODIFY` after
the switch to `UPGRADING` if it needs it (grants are refused before, appendix A.7); WARN `Ignoring the grants to role
'<role>' on '<resource>' in system_auth.role_permissions: the name cannot be parsed (<error>) (logged once per resource
name)` and `…: resources of type '<type>' do not exist here (logged once per resource type)` — DSE-only resources, whose
grants HCD 2.0 drops (`SECURITY.md` section 2).

### <a id="a4"></a>A.4 DSE features outside DSE core and materialized views, refused at startup

* `storage_compatibility_mode <mode> refuses starting with DSE features: this software does not support them; remove
  them on DSE as the preflight report says; found: [<traces>]` — the traces: `this node's workloads [<workloads>]`,
  `this node's graph true` or `this node's workload <workload>` (from this node's `nodes/local`), `keyspace <ks>`
  (DSE Analytics, DSEFS, CFS, Advanced Replication), `graph keyspace <ks>`, `search index <ks>.<table>.<index>`,
  `materialized view <ks>.<view>` and `directory <data directory>/solr.data`. Only this node's own workload is checked:
  the workloads of the other nodes are checked by the preflight only (`NON_CORE_WORKLOAD` in each node's report). An
  unreadable `nodes/local` fails the start with its read error: make it readable, or restore it from the copy of
  section 3b step 1. Remedy: section 1 items 1b and 2 and appendix B, after a rollback (section 4). Such a trace was
  created on DSE after the preflight of this node, or the preflight missed it. What follows is the recovery from a
  mistake: schema changes are forbidden in the mixed phase and upgraded nodes refuse them, but a DSE node cannot be
  stopped from accepting one. Roll the node back (section 4). If no other node runs HCD 2.0, remove the trace on DSE
  (`DROP SEARCH INDEX`, `DROP MATERIALIZED VIEW`, the keyspace, as appendix B says), run section 1 item 0 again (new
  reports, the aggregate and the new schema version that P9 compares against) and upgrade the node again from section
  3a. Otherwise the trace came from a schema change in the mixed phase: make no change on DSE, upgrade no further node
  and report to the upgrade owner (section 0). The check runs once the schema is loaded, before any keyspace is opened,
  so no sstable of a view is read.
* `Unable to find Index class '<class>'` (the start fails when the keyspace is opened) — a custom index of a class HCD
  2.0 does not have (SASI, a DSE class other than Search, a third-party class without its jar): the preflight's
  `UNLOADABLE_CLASS` blocks it, so it was created on DSE after the preflight of this node; the recovery is the one of
  the item above, with `DROP INDEX <keyspace>.<index>`. Never set `-Dcassandra.index.unknown_custom_class.ignore=true`
  on part of the cluster to get past it: the node then loads the index as one that does nothing, and the upgraded nodes
  without the property that take its schema cannot load it (their schema merge fails with the ERROR `Unable to merge
  schema from …`, and their next start is refused).

### <a id="a5"></a>A.5 SAI on-disk version: nothing refused

In the DSE 6 mode the SAI on-disk version follows `storage_compatibility_mode` (`aa` for `DSE_6_8`, `ca` for `DSE_6_9`,
section 2): no check, no refusal and no override. `-Dcassandra.sai.latest.version` is ignored in the mode; a
`-Dcassandra.sai.version.selector.class` would choose the version instead: do not set either.

### <a id="a6"></a>A.6 Security settings that need tables DSE lacks, refused at startup

* `storage_compatibility_mode <mode> refuses <settings>: it is not available while the upgrade from DSE is in progress`
  — `<settings>` lists those set, of `network_authorizer` (`CassandraNetworkAuthorizer`: use
  `AllowAllNetworkAuthorizer`), `cidr_authorizer` (`CassandraCIDRAuthorizer`: use `AllowAllCIDRAuthorizer`) and
  `authenticator` (a mutual TLS authenticator: use `PasswordAuthenticator`). Their tables (`network_permissions`,
  `cidr_permissions`, `cidr_groups`, `identity_to_role`) are created only at the first start in `UPGRADING`, and a
  restriction not enforced opens access. Use the named class until the switch to `UPGRADING`.

### <a id="a7"></a>A.7 Operations refused during the upgrade

`storage_compatibility_mode <mode> refuses <operation>: it is not available while the upgrade from DSE is in progress`,
on a node in the DSE 6 mode and on a node outside it that still knows a DSE peer; counted under `<operation>`. The
operations: `repair`, `decommission`, `move`, `removenode`, `rebuild`, `bootstrap resume`, `join` (`nodetool join` of a
node started without joining the ring that has not completed its bootstrap), `import`, `refresh`, `resetlocalschema`
and `changing paxos_variant to <variant>` (a Paxos v2 variant; a change to `v1_without_linearizable_reads_or_rejected_writes` in
the DSE 6 mode gets the text of appendix A.1 instead), and `bulk load`: an incoming `sstableloader` stream (any bulk-load stream), the same rule as
`import` and `refresh`. The receiving node logs `<stream log tag> Refusing the stream #<plan id> from <sender>:
storage_compatibility_mode <mode> refuses bulk load: it is not available while the upgrade from DSE is in progress` at
WARN and counts it once per stream session (a load with several connections per host is counted several times), and
the sender sees its stream session fail. The DSE nodes do not refuse it: a load run anyway may have reached them; run it
again after the switch to `UPGRADING`. Remedy for all: wait for the switch to `UPGRADING` on every node (section 5).
`nodetool upgradesstables` and `nodetool recompress_sstables` are allowed: in the DSE 6 mode they write sstables DSE
reads, as compaction does. Repair is refused by this guard only; a repair message to a DSE node is a verb the dialect
lacks (appendix A.9).

`storage_compatibility_mode <mode> refuses entire-sstable streams of sstables DSE 6 does not read: DSE could not read
what it writes after a rollback; found: <format>-<version> from <peer>; set stream_entire_sstables: false on the nodes
outside the mode`, in the stream error of the node in the DSE 6 mode; the stream session fails: set
`stream_entire_sstables: false` on the sending node, restart it, and run the operation again (section 5, F2).

A node lost for good, a DSE node or an HCD 2.0 node: `removenode` is refused (it streams data between the other
replicas, which DSE nodes cannot do with this software). `nodetool assassinate` and `nodetool removenode force` stream
nothing and stay allowed; while the upgrade is in progress each logs the WARN `<assassinate|removenode force> of <nodes> during the
DSE upgrade: nothing is streamed, so their ranges keep fewer replicas until a repair after the upgrade` — expected:
remove the lost node with `nodetool assassinate <address>` and repair after the switch to `UPGRADING` (F3), as section
6, "A node lost for good during the upgrade", says. `nodetool removenode force` only completes a removal already
under way, which `removenode` cannot start during the upgrade: use `nodetool assassinate`.

At startup, a new or replacing node is refused: `storage_compatibility_mode <mode> refuses bootstrapping a new node: it
is not available while the upgrade from DSE is in progress` or `… refuses replacing a node: …`, in the DSE 6 mode, and,
for a node without the mode, when its shadow round shows a node that has not left the ring and gossips the
`NET_VERSION` of a DSE node. Remedy: no topology change until after the switch to `UPGRADING`; a
node lost for good is assassinated (section 6), and a new node is added once the upgrade is finished.

Schema changes, to the client: `storage_compatibility_mode <mode> refuses schema change: it is not available while the
upgrade from DSE is in progress` — run the DDL after the switch to `UPGRADING`; a statement that changes nothing
(`CREATE … IF NOT EXISTS` of an existing object, `DROP … IF EXISTS` of a missing one), as applications issue at their
start, runs. A schema change made on a DSE node never reaches an upgraded node, and one made on an upgraded node would
not be understood by DSE. `-Dcassandra.storage_compatibility_mode.allow_ddl=true` lifts the freeze; the text does not
name it: do not use it (section 0).

Role and permission statements, to the client: `storage_compatibility_mode <mode> refuses role or permission change: it
is not available while the upgrade from DSE is in progress` — `GRANT`, `REVOKE`, `CREATE`, `ALTER` and `DROP ROLE` or
`USER`, `ADD` and `DROP IDENTITY`, even with `IF [NOT] EXISTS`; lifted by `allow_ddl` too. DSE nodes read the same rows
of `system_auth`, and the upgraded nodes checked the access controls once, at their start: run them after the switch to
`UPGRADING` ("Security first"). With `allow_ddl`, a `GRANT` of permissions DSE does not have (`UNMASK`, `SELECT_MASKED`,
or those of `GRANT ALL`) leaves them out with the client warning `<permissions> not granted to role '<role>' on
<resource>: storage_compatibility_mode <mode> writes only the permissions DSE has`, a `REVOKE ALL` warns `Role '<role>'
was not granted UNMASK, SELECT_MASKED on <resource>` (those two are never written in the mode), and a `REVOKE MODIFY`
that removes a DSE `UPDATE` or `TRUNCATE` granted alone warns `Revoked <permission> (a DSE permission), granted alone to
role '<role>' on <resource> and not honoured here`.

`CREATE MATERIALIZED VIEW` gets, with or without `allow_ddl`, counted under `CREATE MATERIALIZED VIEW` (with
`materialized_views_enabled: false`, the default, the client gets `Materialized views are disabled. Enable in
cassandra.yaml to use.` first, not counted): `storage_compatibility_mode <mode> refuses CREATE MATERIALIZED VIEW: it is
not available while the upgrade from DSE is in progress` (section 0, "No materialized views").

In every mode, `CREATE CUSTOM INDEX` naming DSE 6.8's class of the storage-attached index: `Index class '<class>' is
the DataStax Enterprise name of the storage-attached index, accepted only in a schema loaded from DSE; use
'StorageAttachedIndex' instead` — use `USING 'StorageAttachedIndex'`.

Partition denylist (`nodetool` or JMX): `storage_compatibility_mode <mode> refuses partition denylist: it is not
available while the upgrade from DSE is in progress`, and at startup, with `partition_denylist_enabled: true`, WARN
`partition_denylist_enabled is ignored in storage_compatibility_mode <mode>` — its table is created at the first start
in `UPGRADING`: available after the switch.

### <a id="a8"></a>A.8 Reads

To the client: `storage_compatibility_mode <mode> refuses read with <feature>: it is not available while the upgrade
from DSE is in progress`, where `<feature>` is `an index hint`, `an SAI optimizer option` (the `WITH optimizer_options =
{…}` clause of a `SELECT` that filters rows, on an index or with `ALLOW FILTERING`; a read by key alone goes through,
since the options have no effect on it), `a disjunction (OR) in the WHERE clause`, `a nested group of conditions in the
WHERE clause`, `a row-filter expression of kind <n>`, `a user-defined row-filter expression`, `a map entry compared with
<operator>`, `the <operator> operator` or `GROUP BY with a selector function`; counted as `read with <feature>`. These
features cannot cross the pre-4.0 dialect; they did not exist on DSE: change the query or wait for the switch to `UPGRADING` on every
node.

An SAI optimizer option has a check of its own, which runs before this one: while the coordinator has a connection (open
or not) to a node of the keyspace's ring at an older messaging version (a DSE 6 node), the client gets `SAI optimizer
options are not supported in clusters below DS 20.`, which `nodetool compatstatus` does not count. So in a mixed cluster
that message usually comes first; the refusal above appears for a DSE 6 node the coordinator has not tried to connect to
yet, and once every node is upgraded but still in the DSE 6 mode. The remedy is the same.

### <a id="a9"></a>A.9 Gossip, schema and messaging, logged

* WARN at startup in the DSE 6 mode when no DSE peer is known: `No DSE peers found: once every node runs this software,
  delete the DSE upgrade marker <path> and restart the node with storage_compatibility_mode UPGRADING` — the cue for
  section 5, in the order of F2: the marker is deleted while the node is stopped, before its start in `UPGRADING`,
  which it would refuse. Until then `nodetool compatstatus` (`DSE peers`) is the status of the upgrade.
* INFO (at most every 10 minutes): `Answering with no schema the schema pulls of DSE nodes (first: <peer>): in the DSE
  modes no schema crosses between this node and DSE nodes` — expected (section 3, "Expected load"); counted as
  `schema pull (answered with no schema)`. INFO `Answering with a failure the schema pulls of peers not at this node's
  messaging version (first: <peer>): the DSE modes send the schema only at that version` — the peer retries.
* WARN (at most every 10 minutes): `Ignoring the schema pushes of peers not at this node's messaging version (first:
  <peer>): in the DSE modes a DSE node's schema change does not reach this node`, counted as `schema push (ignored)` —
  a schema change was made on DSE: section 0.
* INFO once per replicated system keyspace: `storage_compatibility_mode <mode>: <keyspace> keeps its loaded definition
  until storage_compatibility_mode is UPGRADING; tables and columns added then include: [<…>]` — expected.
* INFO at start, with internode encryption on, `legacy_ssl_storage_port_enabled: false` and `ssl_storage_port` other
  than `storage_port` (one line per listening address): `DSE compatibility mode: also listening with TLS only on
  <address> (ssl_storage_port) for DSE nodes` — expected (section 0, section 3b step 4): DSE 6.8, and DSE 6.9 before
  6.9.7, always dial the upgraded nodes on `ssl_storage_port` for the connections `internode_encryption` encrypts, DSE
  6.9.7 and later once it has stored a messaging version below its own for the node.
* WARN, at most once a minute per peer: `DSE compatibility mode: not retrying the encrypted internode connections to
  <peer> in plain text; check that it accepts TLS on port <port>` — TLS to that node fails and HCD 2.0 does not retry it
  in plain text (section 1, "Internode TLS: no plain-text retry towards DSE nodes"): check the peer's
  `internode_encryption` and `ssl_storage_port`, and the certificates and truststores of both nodes; until then messages
  to it are retried with TLS and streams to it fail.
* WARN (at most every minute): `<connection> not sending <verb>: the verb does not exist in the pre-4.0 dialect this
  peer speaks (DSE compatibility mode)`, counted as `verb <verb> to a DSE peer` — a request type DSE cannot receive (for
  example Paxos v2 or repair): it fails at once on a connection to a DSE node that is up; one to a DSE node that is down
  times out and is not counted. Report any that is not explained by an operator action.
* WARN `peer <peer> attempted a pre-4.0 streaming connection (requested version <version>): streaming with DSE peers is
  not supported in storage_compatibility_mode <mode>` — a DSE node tried to stream to this node (a repair, rebuild or
  topology change run on DSE): stop it on DSE (section 0).
* WARN, once per peer: `Peer <peer> gossips NET_VERSION <n>: it is not a DSE 6 node, the only kind of peer supported
  below messaging version 4.0 in storage_compatibility_mode <mode>` — a node of another software at a pre-4.0 version
  (Apache Cassandra 3.x, DSE 5.1) is in the cluster: stop and report to the upgrade owner. WARN `Ignoring the
  NET_VERSION '<value>' gossiped by <peer>: not a messaging version` — report it.
* Expected (INFO): `DSE compatibility mode: connecting to the DSE peers <peers> with the pre-4.0 handshake` at start,
  `DSE compatibility mode: <peer> is at messaging version <version>; reconnecting with the 4.0-style handshake` and `DSE
  compatibility mode: <peer> is at messaging version <version> now; remaking the connection made in the dialect` when a
  peer is upgraded. WARN `DSE compatibility mode: could not read the saved peers; connecting to each peer with the
  4.0-style handshake first` — the connections to the DSE nodes take one failed handshake more; nothing to do.

### <a id="a10"></a>A.10 Commit log, hints, Paxos and batchlog

* INFO, once per DSE commit log segment at the first start in the DSE 6 mode (expected): `Deleted DataStax Enterprise 6
  commit log segment <file>, read at the start; any mutations of unknown tables were skipped` — nothing to do, and
  nothing of it is left to remove at the rollback (section 4) or the switch to `UPGRADING` (F2). The segment was the
  only copy of the writes DSE had not flushed: those to DSE-only tables, which HCD 2.0 skips, are lost with it
  (NodeSync's tables, which NodeSync rebuilds, and any other DSE-only table, which nothing rebuilds); the drain of
  section 3b step 2 flushes them on DSE first. A mutation decodes whole or not at all: one that also writes a table
  this software knows, in the same keyspace and partition (a batch over both tables), is skipped with its writes to that
  table, which are lost with the segment unless the drain flushed them; a DSE hint of that kind is skipped as one of an
  unknown table, and its file deleted once delivered. Repair the known tables of such a keyspace after the switch to
  `UPGRADING` (F3). When a mutation of a segment fails to apply (WARN `Failed applying mutation for keyspace …`), the
  start fails and the segment stays: stop and report it.

DSE's own hints files (`<host id>-<timestamp>-v1.hints`) are delivered in place, in the DSE 6 mode only, never
rewritten: a file delivered logs the standard INFO `Finished hinted handoff of file <file> to endpoint <address>: <host
id>` and `Deleted hint file <file>`, and a file cut in its last record is delivered up to the cut (the standard WARN
`Unexpected EOF replaying hints (<file>), likely due to unflushed hint file on shutdown; continuing`), then deleted. A
file for a host that is not in the ring stays, with no log line (`nodetool listpendinghints` lists that host id with
`Unknown` as address, rack, DC and status): `nodetool truncatehints` (or `auto_hints_cleanup_enabled`) removes it.
Before the switch to `UPGRADING`, P7 requires no `*-v1.hints` file left in the hints directory (a file still there when
the node leaves the DSE 6 mode is no longer loaded).

* WARN `Left DSE 6 hints file <path> in place, it cannot be dispatched: <reason>` — at load: the file is compressed or
  encrypted (which section 1 rules out and the preflight blocks with `HINTS_COMPRESSION`), has a `-v1` name with another
  version, a header that fails its checksum, is cut or has unreadable parameters. Its hints are not delivered; P7 fails
  while it is there. Stop and report to the upgrade owner; once decided, move the file and its companions
  (`-Statistics.hints` and `.crc32`, which DSE writes when it closes the file) out of the hints directory and repair the
  tables after the switch to `UPGRADING` (F3).
* WARN `Marked DSE 6 hints file <file> as corrupt, left in place: <cause>` — a read error during the delivery (a damaged
  record, a hint that does not decode); never the disk failure policy. The delivery is tried again at the next start;
  `nodetool truncatehints` deletes the file. Report it; if it stays, truncate it and repair the tables after F3.
* WARN (at most once a minute per file) `Skipped <t> hints of unknown tables and <c> of unknown columns in DSE 6 hints
  file <file>; last: <Unknown column <column> during deserialization of <ks>.<table>|none>` — hints of DSE-only or
  dropped tables are dropped as for a dropped table; hints of an unknown column are lost writes: repair those tables
  after the switch to `UPGRADING` (F3).
* WARN `Hints not acknowledged by DSE node <node>: <n> in file <file>; see RUNBOOK-REFERENCE.md "Hints to DSE nodes"` —
  section 3b, "Hints to DSE nodes".
* `Not a DSE 6 messaging version: <n>` (in the error of a read of `system.paxos`) — a row of `system.paxos` stored with
  a messaging version that is not DSE 6's: section 6.
* ERROR `Batch <id> of system.batches was written by another version of the software, at messaging version <v> that
  this node does not decode; it is kept and not replayed. …` — a batch stored at a version this software does not
  decode, in every mode: it stays in `system.batches`, the other batches are replayed, and `nodetool replaybatchlog`
  (and a decommission the upgrade does not refuse, A.7) fails with `<n> batches of system.batches written by another
  version of the software, …` (`1 batch of …` for one) while it is there: section 6.
* ERROR `Batchlog replay failed`, cause `Batch <id> of system.batches (messaging version <v>) cannot be decoded; the
  replay stops at it and tries again at its next run. …` — a batch whose decoding fails with an error other than an
  I/O error: the replay stops at it and the later batches wait; `nodetool replaybatchlog` fails with the cause: section
  6.
* WARN `Skipped batch replay of <id> due to <reason>` — a batch whose decoding failed with an I/O error: it is deleted
  and its writes are dropped. A table this software does not have in the reason (a DSE-only table, or one dropped before
  the upgrade): nothing to do, as for a dropped table; any other reason (a cut or damaged mutation, `EOFException`):
  repair the tables of the batch after the switch to `UPGRADING`, since its writes may be missing on some replicas.

### <a id="a11"></a>A.11 The preflight tool (`dsepreflight`)

Node mode (section 1 item 0, P0): exit 0 = ready (warnings allowed), 1 = at least one blocking finding, 2 = a usage or
inspection error. Each finding is a severity, a code and a one-line message with the values found; what to do for each
code is in [`PREFLIGHT.md`](PREFLIGHT.md), the blocking codes of DSE features in appendix B, the security ones in
"Security first". The settings to carry into HCD 2.0 are in section 3b step 3 (the tool prints only
`storage_compatibility_mode to set: <mode>`). `INTERNODE_TLS` (when DSE encrypts internode traffic):
`internode_encryption: <value> on <release>, enable_legacy_ssl_storage_port <value>[; DSE 6.9.7 and later need it
true]`; blocking on DSE 6.9.7 and later (the release `nodes/local` records) when DSE's `cassandra.yaml` does not set
`server_encryption_options.enable_legacy_ssl_storage_port` to a value DSE reads as true (`true`, `yes` or `on`, in any
case, quoted or not; a quoted value with spaces is not true) *(not validated, unit tests only)*: set it to `true` on
every DSE node (section 1, "Internode TLS on DSE 6.9"), taken by a restart of each DSE node that did not have it, one at
a time, each drained before it stops, with every other node up and every node `UN` before the next one, as "Stopping a
node" and P1 say, and `ss -tln` after each, before the first upgrade: in a rolling restart of DSE still to come before
the upgrade, such as the restarts of step 2b of the order of work, otherwise in a rolling restart of its own; once
`UPGRADED_PEERS` shows the mixed phase, after reporting to the upgrade owner (section 3b step 3). Otherwise a warning:
keep the key as it is (on DSE 6.8 and 6.9.0 to 6.9.6, which do not have the key, remove it if DSE's file has it: DSE
refuses a `cassandra.yaml` key it does not have). The tool reads the file, not the running DSE, so the check by hand of
section 1 stays. `HINTS_COMPRESSION` (blocking: DSE's `cassandra.yaml` sets `hints_compression`, or a DSE hints file is
compressed or encrypted, as its header records; section 1, "Required DSE release") and `HINTS_UNREADABLE` (a warning: a
header that cannot be read) *(`HINTS_COMPRESSION` on `hints_compression` and `HINTS_UNREADABLE`: not validated, unit
tests only; `HINTS_COMPRESSION` on encrypted files, run on DSE 6.8.65 and 6.9.26)*.

Aggregate mode (`--aggregate <directory>`): exit 0 = ready, 1 = not ready, 2 = usage error. It blocks unless every
report is ready (`NODE_BLOCKED`, `nodes not ready: …`), with at least one report (`NO_REPORT`, `no report in
<directory>`), with one DSE release (`MIXED_RELEASES`), one schema version (`SCHEMA_DISAGREEMENT`), one cluster
(`CLUSTER_NAMES`), one report per node (`DUPLICATE_REPORT`, by host id, also catching two reports at one broadcast
address) and a report for every DSE node of every `nodes/peers` (`MISSING_REPORT`); `UPGRADED_PEERS` notes the nodes
already on HCD 2.0. It reads the files named `*.json` (or `*.JSON`) of the directory given, links followed, not its
subdirectories; any of them that is not a node report of format 2 (an aggregate, Paxos rollback or rollback-check report
among them) is `UNREADABLE_REPORT` (blocking: `<file> (not a node report of format 2)`, `<file> (a null section or
entry, or a finding without code or severity)` or `<file> (<exception>: <message>)`, such as `MismatchedInputException:
Trailing token …` for a file with more than whitespace after its report, a second report appended to it for example):
keep only the node reports in the directory, one per file, written with the same release of the tool. It warns
`INTERNODE_TLS`, `the DSE nodes differ in their internode TLS settings: …`, when DSE nodes differ in
`internode_encryption` or, with encryption, in `ssl_storage_port`: give every DSE node the same `internode_encryption`
and `ssl_storage_port` before the upgrade (section 0). It blocks `MIXED_STORAGE_PORTS` when the DSE nodes differ in
`storage_port` *(not validated, unit tests only)*: `the DSE nodes differ in their storage_port: <port> on <nodes>; …`. A
report whose `cassandra.yaml` sets no `storage_port` counts as 7000, the default of both products. The node report
records each port as a YAML loader reads `cassandra.yaml` (an unquoted `0x1B58` is 7000), and the aggregate compares
those values as text, trimmed (`ssl_storage_port` likewise, 7001 when unset): a value quoted in another form, such as
`"0x1B58"`, differs from 7000, and blocks with both values shown. The remedy: make the `cassandra.yaml` of every DSE
node set the `storage_port` DSE runs with, the same on every node, check DSE's JVM options for a
`-Dcassandra.storage_port`, which must be absent or give that same port (required, not a precaution: DSE listens on that
option's port over `storage_port` of `cassandra.yaml`, and its `Node configuration:` line prints the file's value), and,
with internode encryption, for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of
the node's `cassandra.yaml`, the port HCD 2.0 carries (DSE honours it over `cassandra.yaml` too, read in DSE's code, not
validated); run the tool again on those nodes; then carry that `storage_port` into HCD 2.0 unchanged (section 3b step
3): DSE's pre-4.0 messages give their addresses without a port, the coordinator of a forwarded write included, and HCD
2.0 gives each of them its own `storage_port`. A report whose `cassandra.yaml` the tool could not read (its blocking
`UNREADABLE_INPUT` already shows in `NODE_BLOCKED`) is compared neither on `storage_port` nor in the `INTERNODE_TLS`
comparison.

The tool cannot see what DSE runs with, only its `cassandra.yaml`: so, before the first upgrade, check by hand on every
DSE node, while DSE runs on it, (1) that DSE's command line sets no other `storage_port` or `ssl_storage_port`: as root,
take the pid of the process that listens on DSE's client port (`ss -Htlnp 'sport = :<native_transport_port>'`, 9042 if
DSE's `cassandra.yaml` sets none), then `tr '\0' ' ' < /proc/<pid>/cmdline | grep -oE
'cassandra\.(ssl_)?storage_port=[^ ]*'` prints nothing, or only values equal to the file's: each
`cassandra.storage_port=` value equal to the `storage_port` its `cassandra.yaml` gives (7000 if it sets none), and,
with internode encryption, each `cassandra.ssl_storage_port=` value equal to its `ssl_storage_port` (7001 if it sets
none), the same on every DSE node; and (2) that DSE listens on the `storage_port` the tool compared, the same on every
DSE node, read from the INFO line `Starting Messaging Service on <address>:<port>` that DSE writes at each start:
`grep 'Starting Messaging Service on' <DSE's log directory>/system.log` prints the lines of every start still in that
file, the last start's last; if it prints none, read the rotated archives in order, newest first,
`unzip -p <DSE's log directory>/system.log.1.zip | grep 'Starting Messaging Service on'`, then `system.log.2.zip` and so
on, and stop at the first that prints a line (if none does, (1) is the only check). Validated on DSE 6.9.26 and DSE
6.8.65 as written here, except: check (1) as root (it was run as the user who runs DSE) and its `ssl_storage_port` part;
the reading of the archives (`system.log.1.zip` the newest) on DSE 6.8. Without internode TLS, and on DSE 6.9.26 with
internode TLS and DSE's legacy TLS port off, DSE writes one such line per start, `storage_port`'s, with the port in use
whatever set it (DSE 6.8.65's `Node configuration:` line gives the file's value instead); with the legacy TLS port on,
DSE 6.9.26 writes two at one start, `ssl_storage_port`'s and then `storage_port`'s (with `all`, `dc` and `rack`), and so
does DSE 6.8 with `dc` or `rack`, which listens on both ports. Compare the line whose port is not the `ssl_storage_port`
of the node's `cassandra.yaml`, whatever the number and order of the lines; a line whose port is neither the file's
`storage_port` nor its `ssl_storage_port` means that an option overrides one: apply the remedy above. If internode TLS
is on and every line of the last start gives the file's `ssl_storage_port`, (1) is the only check, as on DSE 6.8 with
`internode_encryption: all`, which listens on `ssl_storage_port` only (even with a `-Dcassandra.storage_port` that (1)
finds, DSE 6.8.65 listens on `ssl_storage_port` only and writes its line only). If the port differs from that
`storage_port`, or (1) finds another value of either option, apply the remedy above before the upgrade.

Rollback mode (`--paxos-rollback`, section 4 steps 5 and 6): exit 0 with the result `READS_LISTED` (reads to run in
step 6), `NOTHING_TO_READ` or `NO_READ_NEEDED`; exit 1 with `NEEDS_ATTENTION` when a problem or an entry that needs a
decision is left (section 4 step 5 lists them; what to do for each is in [`PREFLIGHT.md`](PREFLIGHT.md) section 5);
exit 2 for a usage error or an inspection failure. It runs after the drain of HCD 2.0 and before the restore of
`system`: after a complete restore it exits 2 with `no system sstable of the data directories [<directories>] lies
outside the snapshot <tag>` — undo the restore, then run it again; a partial (interrupted) restore is not detected and
is undone before the run. Its cqlsh files start with `-- INCOMPLETE:` or `-- NOTE:` when the run exited 1.

## <a id="b"></a>Appendix B. DSE features to remove or disable before the upgrade

Everything below is done on DSE, before section 1 item 0 (so that the recorded schema version includes it). "Blocks"
means the preflight tool exits 1 (its finding code in brackets); "refuses" means an upgraded node also refuses to
start.

| Feature or setting | What to do on DSE | Check |
|---|---|---|
| DSE Search (Solr) | `DROP SEARCH INDEX ON <ks>.<table>` for each search index; delete the `solr.data` directories (and `solr_data_dir` of `dse.yaml`); restart Search nodes as plain Cassandra nodes (item 1b). `solr_admin` stays. | blocks [`SEARCH_INDEX`, `SOLR_DATA`], refuses |
| DSE Graph | migrate the data elsewhere; drop the keyspaces with a non-null `graph_engine`; restart Graph nodes as plain Cassandra nodes | blocks [`GRAPH_KEYSPACE`], refuses |
| DSE Analytics (Spark, Hive), DSEFS, CFS | migrate what is needed; drop `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, empty or not; set `dsefs_options.enabled: false`; restart Analytics nodes as plain Cassandra nodes | blocks [`NON_CORE_KEYSPACE`, `DSEFS`], refuses |
| DSE Advanced Replication | stop it, set `advanced_replication_options.enabled: false`, migrate what `dse_advrep` holds if needed and drop it, empty or not; delete the Advanced Replication directory | blocks [`ADVANCED_REPLICATION`], refuses |
| Workloads other than Cassandra on any node | restart each such node as a plain Cassandra node (`dse cassandra` without `-s`, `-k`, `-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to 0 in `/etc/default/dse`) while every other node is up | blocks [`NON_CORE_WORKLOAD`], refuses (the node's own workload) |
| `RESTRICT`, row-level access control, scheme permissions | "Security first" | blocks [`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`], refuses (the first two) |
| LDAP or Kerberos authentication, LDAP role management, other DSE security classes | move every role to internal authentication (`authentication_options.default_scheme: internal` without `other_schemes`, `role_management_options.mode: internal`) | blocks [`AUTH_SCHEME`] |
| NodeSync | the service off for good (section 1 item 3); the per-table flag off on every table of the replicated keyspaces, user tables and DSE's own (section 1 item 6); after the upgrade, regular repairs in its place (section 5) | warns [`NODESYNC`] (the setting of DSE's `cassandra.yaml`; the per-table flag and the running service are not checked: section 1 item 3) |
| Encrypted tables, transparent data encryption, `system_info_encryption` | not supported by this upgrade (section 0): remove them on DSE as [`PREFLIGHT.md`](PREFLIGHT.md) says for each code | blocks [`TDE_TABLE`, `TDE_COMMITLOG`] |
| Tiered storage, DSE-only compaction or compression classes | `ALTER TABLE … WITH compaction = {'class': 'SizeTieredCompactionStrategy'}` (or `LeveledCompactionStrategy`; both products have both); remove `tiered_storage_options` | blocks [`TIERED_STORAGE`, `UNLOADABLE_CLASS`] |
| Indexes of a class HCD 2.0 cannot load (other than Search; SASI among them) | `DROP INDEX`; recreate as SAI after the switch to `UPGRADING` if needed | blocks [`UNLOADABLE_CLASS`] |
| `VECTOR` columns (DSE 6.9) | not supported by this upgrade (section 0): remove them on DSE as [`PREFLIGHT.md`](PREFLIGHT.md) says for `VECTOR_COLUMN` | blocks [`VECTOR_COLUMN`]; warns on a table whose only vector columns are dropped ones *(unit tests only)* |
| Materialized views | `DROP MATERIALIZED VIEW` (section 1 item 2); the base tables keep their data | blocks [`MATERIALIZED_VIEW`], refuses |
| JavaScript or other non-Java user-defined functions | rewrite in Java or drop them (and the aggregates using them) | blocks [`JAVASCRIPT_UDF`, `UDF_LANGUAGE`] |
| `COMPACT STORAGE` tables | `ALTER TABLE … DROP COMPACT STORAGE`; the data stays, but CQL then shows the columns `COMPACT STORAGE` hid (such as `column1` and `value`) and may show regular columns as static: adapt the applications to the table's new columns first, or instead move the data on DSE to a new table without `COMPACT STORAGE` | blocks [`COMPACT_STORAGE`] |
| Legacy authentication tables | check their content is migrated to `roles`, `role_members`, `role_permissions`; drop them | blocks [`LEGACY_AUTH_TABLES`] |
| Keyspaces, types or tables HCD 2.0 cannot load | change them on DSE as [`PREFLIGHT.md`](PREFLIGHT.md) says for each code | blocks [`UNLOADABLE_KEYSPACE`, `UNLOADABLE_TYPE`, `UNLOADABLE_TABLE`] |
| sstables in formats DSE 6 did not write or `big` sstables | `nodetool upgradesstables` on DSE (P5) | blocks [`SSTABLE_FORMAT`] |
| Internode TLS on DSE 6.9.7+ without DSE's legacy TLS port (`server_encryption_options.enable_legacy_ssl_storage_port` not set to a value DSE reads as true: `false`, empty, absent or anything else) | set `enable_legacy_ssl_storage_port: true` on every DSE node, with the DSE restarts of step 2b, or a rolling restart of its own after it (section 1, "Internode TLS on DSE 6.9"); in the mixed phase, report to the upgrade owner first (section 3b step 3). Before the first upgrade, also check DSE's JVM options for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's `cassandra.yaml`, the port HCD 2.0 carries (required: DSE honours it over `cassandra.yaml`; by hand, appendix A.11, check (1)) | blocks [`INTERNODE_TLS`] *(not validated, unit tests only)* |
| `hints_compression` in DSE's `cassandra.yaml`, or DSE hints files whose header records a compression or an encryption | remove the key with the DSE restarts of step 2b of the order of work; DSE then writes uncompressed files, and those written before keep their compression: with every node up, wait until DSE has delivered them, before the first upgrade (section 1, "Required DSE release"); encrypted files: the row of the encrypted tables above; the preflight names the files left | blocks [`HINTS_COMPRESSION`] *(on `hints_compression`: not validated, unit tests only; on encrypted files, run on DSE 6.8.65 and 6.9.26)* |
| A DSE release other than 6.8/6.9, or several releases | bring every node to one DSE 6.8 or 6.9 release (6.9 preferred) | blocks [`DSE_RELEASE`, `MIXED_RELEASES`] |
| DSE nodes that differ in `storage_port` (a node whose `cassandra.yaml` sets none counts as 7000) | make the `cassandra.yaml` of every DSE node set the `storage_port` DSE runs with, the same on every node, and check DSE's JVM options for a `-Dcassandra.storage_port`, which must be absent or give that same port, and, with internode encryption, for a `-Dcassandra.ssl_storage_port`, which must be absent or give the `ssl_storage_port` of the node's `cassandra.yaml` (required: DSE honours both over `cassandra.yaml`; check them, and the port DSE listens on, by hand: appendix A.11): DSE's pre-4.0 messages give their addresses without a port, and HCD 2.0 gives each of them its own `storage_port` (section 3b step 3, appendix A.11) | blocks [`MIXED_STORAGE_PORTS`] (unit tests only; the JVM options and the port in use by hand: appendix A.11) |
| Proxy login or proxy execution used by applications | make the applications log in as the role they need | warns [`PROXY_GRANT`] |
| `authentication_options.transitional_mode` | make every client log in with valid credentials; set `transitional_mode: disabled` | warns [`TRANSITIONAL_MODE`] |
| DSE audit logging | configure HCD 2.0's `audit_logging_options` | warns [`AUDIT_LOGGING`] |
| Encrypted configuration values (`config_encryption_active`) | carry the decrypted values into HCD 2.0's configuration | warns [`CONFIG_ENCRYPTION`] |
| Triggers | build each trigger class against HCD 2.0 and install its jar before the node starts | warns [`TRIGGER`] |
| DSE snitches (`DseSimpleSnitch`, `DseDelegateSnitch`) | set the snitch the finding names in HCD 2.0 (`GossipingPropertyFileSnitch` with the node's data center and rack); with `Ec2Snitch` or `Ec2MultiRegionSnitch` (as `endpoint_snitch`, or as `delegated_snitch` behind `DseDelegateSnitch`): `ec2_naming_scheme=legacy` and DSE's `dc_suffix` in HCD 2.0, section 1 item 0 | warns [`SNITCH`; `EC2_NAMING` for the EC2 snitches] |
| Continuous paging (DSE drivers) | turn it off in the applications: it needs a DSE protocol version, and the drivers pin V4 (appendix C); it leaves no trace on disk | not checked |

## <a id="c"></a>Appendix C. Driver requirements

* **Pin native protocol V4** on every client for the whole mixed phase (P8). DSE nodes negotiate `DSE_V2` by default
  and HCD 2.0 accepts V3 to V5 only; the drivers negotiate one version per session, so a session opened on a DSE node
  at `DSE_V2` cannot use the upgraded nodes. V4 is accepted by both. For example, Java
  driver 4.x: `advanced.protocol.version = V4`; Python driver: `Cluster(protocol_version=4)`. Keep the pin until the
  switch to `UPGRADING`; raising it later is not part of this procedure.
* **DSE-only client features** (continuous paging, DSE Graph, insights reporting) are not available through an
  upgraded coordinator, and continuous paging needs a DSE protocol version: turn them off before the first node. An
  upgraded node appears in DSE's `system.peers` with `dse_version` 6.8.1 (section 3b step 6b), so a DSE driver may
  treat it as a DSE node: the V4 pin keeps it from using DSE protocol features.
* **Retries.** A request refused with `Server is shutting down` (Overloaded, 1001) was not run: the Python driver 3.29
  retries it on the next host by default; the Java driver 4.x only for statements marked idempotent
  (`basic.request.default-idempotence` is false by default); other drivers were not checked ("Stopping a node").
  Applications should list several contact points and not pin statements to one host.
* **Prepared statements.** During the rolling restart to `UPGRADING`, a fully qualified statement prepared on a
  session with a keyspace gets one ID on the nodes still in the DSE mode and another on the nodes already in
  `UPGRADING`, so a driver that prepares it again on a node of the other kind can fail the request with an ID
  mismatch; this stops once every node runs `UPGRADING`. A statement prepared on a session without a keyspace keeps
  the same ID on both kinds of node.
* **Serial reads.** Under contention an upgraded coordinator answers a `SERIAL` or `LOCAL_SERIAL` read with a
  `WriteTimeout` of write type `CAS` on V4 (`CAS_WRITE_UNKNOWN` on V5), where DSE answers `ReadTimeout` (section 0):
  handle both the same way. The drivers' default retry policies rethrow both.
* **Load balancing.** In one data center any policy works; use the drivers' data-center-aware policy with the local data
  center set, as for DSE. With several data centers: the drivers' data-center-aware policy with the local data center
  set, `LOCAL_QUORUM` and `LOCAL_SERIAL` in a data center being upgraded (not `LOCAL_ONE`: a read served by an upgraded
  node can miss the writes it missed while it switched, which the DSE nodes hold as hints until their own upgrade,
  section 3b "Expected load"). The drivers read every node's data center and rack from `system.peers`, which agree
  through the mixed phase on DSE and upgraded nodes. `EACH_QUORUM` and `QUORUM` work: validated with writes at
  `EACH_QUORUM` and `ALL` through every node, single-row writes and reads at `QUORUM` and `EACH_QUORUM` with conditional
  updates at `SERIAL`, and reads beyond single rows at `QUORUM`, `EACH_QUORUM` and `LOCAL_QUORUM` with paging at
  `QUORUM` and `EACH_QUORUM`, through DSE and upgraded coordinators of two data centers, with one product in each and
  with a data center running both products.
* **Authentication.** HCD 2.0 announces `org.apache.cassandra.auth.PasswordAuthenticator`; the drivers' plain-text
  authenticator works with both products. Proxy login is not available ("Security first").
