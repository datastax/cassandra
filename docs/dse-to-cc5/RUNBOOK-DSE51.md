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

# <a id="header"></a>Runbook: in-place upgrade from DSE 5.1 to HCD 2.0 (version 1.22)

> **Version 1.22, not for production.** It is the operator's text for the upgrade from DSE 5.1; the upgrade from DSE
> 6.8 or 6.9 is [RUNBOOK-DSE6.md](RUNBOOK-DSE6.md), which this file follows in its structure and cites where a step is
> the same.

| | |
|---|---|
| From | DataStax Enterprise 5.1 from 5.1.24, any later patch release (section 1, "Required DSE release"), DSE core only (the Cassandra workload), DSE 5.1 on every node, every sstable at the newest format DSE 5.1 writes (`me`) |
| To | HCD 2.0 with the DSE 5.1 compatibility mode, `storage_compatibility_mode: DSE_5_1` |
| Build required | The tarball of the HCD 2.0 release that contains the whole DSE compatibility work, its DSE 5.1 part included, run on a Java version HCD 2.0 supports (section 1, "Build requirement"; section 3, "Staging, before 3a"). |
| Scope | One or more data centers, single-node clusters and data centers of one node included. Clusters without encrypted tables (appendix B). |

## <a id="brief"></a>The procedure in brief

A rolling, in-place upgrade: one node at a time stops DSE 5.1 and starts HCD 2.0 on the same data, commit log and hints
directories while the other nodes serve clients. Until the switch to `UPGRADING` the upgraded nodes run with
`storage_compatibility_mode: DSE_5_1`, the DSE 5.1 mode: they speak the pre-4.0 internode dialect (messaging version 11)
with the DSE 5.1 nodes, and write their sstables at the big format version `me` and their hints files at version 1,
which DSE 5.1 reads, so any upgraded node can be rolled back on its own (section 4), a single-node cluster included.
When every node runs HCD 2.0, a rolling restart sets `storage_compatibility_mode: UPGRADING`, the *switch to
`UPGRADING`* (section 5): each node's upgrade marker `dse-upgrade-in-progress` is deleted right before the node's first
start in `UPGRADING` (`dse51-resource-index-fill-owed` stays, section 5, F2), and that start, which writes commit log
segments of version 110, is the node's point of no return. A later rolling restart sets `NONE`.

1. **Prepare the cluster, on DSE 5.1** (section 1, "Security first", appendices B and C): DSE 5.1 on every node, on a
   Java 8 build that reads file times to the millisecond; `system_auth` and `dse_security` with replicas in every data
   center; the materialized views dropped, then `nodetool upgradesstables` so that every sstable is at `me`, and
   `nodetool scrub --reinsert-overflowed-ttl`; remove what HCD 2.0 does not support (DSE features outside DSE core,
   row-level access control, SASI indexes, `COMPACT STORAGE`, `DateTieredCompactionStrategy`, compressors DSE 5.1 has
   and HCD 2.0 does not); Thrift off and its clients moved; one native port; drivers and `cqlsh` on native protocol V4.
2. **Run the preflight on every DSE 5.1 node** until every node and the aggregate are `READY`; record the schema
   version; run the full repair right before the first node (section 1, items 0 and 6).
3. **Upgrade the nodes one at a time** (section 3), one data center at a time, the seeds last in each: stage HCD 2.0 and
   a Java version it supports, pass the checks of 3a, then upgrade the node (3b) and pass the gate of step 7. Anything
   unexpected: stop and report; a node can be rolled back (section 4).
4. **Switch to `UPGRADING`** (section 5): one more rolling restart with `storage_compatibility_mode: UPGRADING`, the
   full repair, no `DROP` until every node has filled the permissions index and the full repair has run; then regular
   repairs (full ones until `nodetool upgradesstables` has rewritten the node's `me` sstables), and later one more
   rolling restart with `storage_compatibility_mode: NONE`. No TTL past 2038 until every node runs `NONE`.

From the preflight until the switch to `UPGRADING`: no schema change, no `TRUNCATE`, no grant, no role change, no
topology change (but the assassination of a node lost for good, section 6) and no repair other than the full repair
before the first node. Upgraded nodes refuse schema, grant, role and topology changes, `TRUNCATE` and repair; DSE 5.1
nodes refuse none of these. The mixed phase, the switch to `UPGRADING` and its repair must finish within the smallest
`gc_grace_seconds` of the tables that take deletes, counted from the start of that repair. Every planned node stop
follows "Stopping a node".

```mermaid
flowchart TD
    A["Prepare the cluster on DSE 5.1 (section 1)"]
    A --> B["dsepreflight on every DSE 5.1 node (section 1 item 0)"]
    B --> C{"Every node and the aggregate READY?"}
    C -- no --> D["Fix the findings on DSE 5.1"]
    D --> B
    C -- yes --> E["Record the schema version, full repair (items 0, 6)"]
    E --> F["Next node: staging (section 3), then 3a; one data center at a time, seeds last"]
    F --> P{"3a passes?"}
    I["Stop and report; if the upgrade owner decides so, roll back (section 4)"]
    P -- no --> I
    P -- yes --> G["Upgrade the node (3b)"]
    G --> H{"Gate of step 7 passed?"}
    H -- no --> I
    H -- yes --> J{"Every node on HCD 2.0?"}
    J -- no --> F
    J -- yes --> K{"F1 passes? (section 5)"}
    K -- no --> I
    K -- yes --> M["Point of no return: F2, rolling restart with UPGRADING"]
    M --> N["F3 repair; F4 wait for the permissions index"]
    N --> O["Later: rolling restart with NONE"]
```

| State | Allowed | Not allowed |
|---|---|---|
| All nodes on DSE 5.1 | the changes of section 1 in its order of work; the full repair right before the first node | after item 0, any schema, access-control, role or topology change, and `TRUNCATE` |
| Mixed, or all on HCD 2.0 in the DSE 5.1 mode | rolling back any upgraded node (section 4); `nodetool assassinate` of a node lost for good (section 6) | schema, topology, access-control and role changes, `TRUNCATE`, repair; DDL, `TRUNCATE`, grants and repair through a DSE 5.1 node are not prevented: make sure nobody runs them |
| Switch to `UPGRADING` started, and after it | once every node runs `UPGRADING`: schema changes (`DROP` only after F4), `TRUNCATE`, grants and role changes; topology operations once F4 has logged the fill on a node (with `CassandraAuthorizer`; with `AllowAllAuthorizer`, as F4 says), and after a node lost for good a new node only once F3 has finished; F3 within the deadline; later, the switch to `NONE` | any schema, grant or role change or `TRUNCATE` while a node still runs `DSE_5_1` (a node already in `UPGRADING` does not refuse it); going back to DSE 5.1 or to the DSE 5.1 mode; a TTL that expires after 2038, and a bulk load of data that does, until every node runs `NONE` |

## <a id="use"></a>How to use this runbook

* Every step is done by hand on each node. Each step says what to do, how to check it and what to do otherwise. On any
  deviation that a step does not cover: stop, keep the cluster as it is and report to the upgrade owner.
* Read before planning: "The procedure in brief", "Security first", "Stopping a node", section 0, appendix B (what to
  remove on DSE 5.1) and appendix C (the client applications). Appendix A lists the refusals and warnings an operator
  can meet in the DSE 5.1 mode, each with what to do; most refusals do not say it themselves. A text it does not list is
  one shared with the upgrade from DSE 6: look it up in [RUNBOOK-DSE6.md appendix A](RUNBOOK-DSE6.md#a), reading
  `DSE_5_1` where it reads `<mode>`, and take the same remedy.
* Order: section 1 once; for each node, section 3 (staging), 3a and 3b; after the last node, section 5. Section 4 rolls
  one node back at any time before the switch to `UPGRADING`. Section 6 is troubleshooting.
* Neither `dsepreflight` nor HCD 2.0's messages cite a section of this file, and the tool's findings carry no remedy:
  [PREFLIGHT.md](PREFLIGHT.md) section 7 lists the checks of the tool on a DSE 5.1 node with what to do for each.
* Commands are for a package install of DSE 5.1 (`/etc/dse`, `/var/lib/cassandra`, `systemctl … dse`) and an HCD 2.0
  tarball install; adapt the paths for a tarball install of DSE. HCD 2.0 logs in UTC. Keep every output a step asks to
  save.
* DSE 5.1's `cqlsh` without a terminal (`-e`, `-f`, a pipe) prints only the first 100 rows of a query, with no warning:
  so the queries that read every row start with `PAGING OFF;` (DSE 5.1's `cqlsh` then prints `Disabled Query paging.`,
  HCD 2.0's `PAGING set to OFF`). If such a query typed in `cqlsh` times out, run it again without `PAGING OFF;`: in a
  terminal, `cqlsh` pages with `---MORE---` through every row.

Words used: *DSE 5.1 node* = a node running DSE 5.1; *upgraded node* = a node running HCD 2.0 with
`storage_compatibility_mode: DSE_5_1` (*the DSE 5.1 mode*); *mixed phase* = from the first node upgraded until the last
node restarts with `storage_compatibility_mode: UPGRADING`; *the upgrade owner* = the person who decides for the upgrade
and to whom deviations are reported.

## <a id="security"></a>Security first

Anything that restricts access in DSE 5.1 and is ignored here would grant access after the upgrade, so the upgrade fails
fast on them:

1. **Refused (remove them on DSE 5.1 before the first node):** row-level access control on tables (section 1 item 1); a
   view restricted to rows is dropped like every view (section 1 item 2). DSE 5.1 has no `RESTRICT` and no
   `AUTHORIZE FOR`.
2. **Dropped, removing access** (the node starts and warns, the preflight warns): proxy login and proxy execution
   (applications must log in as the role they need before the upgrade); other DSE-only permissions and resources. In
   the DSE 5.1 mode a grant (made only with `allow_ddl`, rule 4) leaves out of data resources the permissions DSE 5.1
   does not have, such as `UNMASK` and `SELECT_MASKED`, with the client warning `<permissions> not granted to role
   '<role>' on <resource>: storage_compatibility_mode DSE_5_1 writes only the permissions DSE has`, until the switch to
   `UPGRADING`.
3. **Authentication:** only DSE's internal scheme and role management. LDAP, Kerberos and any role management mode other
   than `internal` block the upgrade (preflight); the classes become `PasswordAuthenticator`, `CassandraRoleManager` and
   `CassandraAuthorizer` (the security classes of [RUNBOOK-DSE6.md section 3b step 3](RUNBOOK-DSE6.md#s3b-step3)).
4. **From the preflight until the end of the upgrade, run no `GRANT`, `REVOKE`, `RESTRICT ROWS` or `UNRESTRICT ROWS`
   and no role change on any node.** An upgraded node checks DSE 5.1's access controls once, at its start, on its own
   replica of `system_auth.role_permissions` and on the schema; the other replicas were checked by the preflight run on
   every node (section 1 item 0), so a grant made after the preflight is checked by nothing. Upgraded nodes refuse
   `GRANT`, `REVOKE` and the role statements (`CREATE`, `ALTER`, `DROP` `ROLE` or `USER`) with
   `storage_compatibility_mode DSE_5_1 refuses role or permission change: it is not available while the upgrade from
   DSE is in progress`, unless started with `-Dcassandra.storage_compatibility_mode.allow_ddl=true`; DSE 5.1 nodes do
   not refuse them. **Never run `UNRESTRICT ROWS` on a view**, before or during the upgrade: on DSE 5.1 it fails and
   leaves a row in `system_schema.tables` with which neither DSE 5.1 nor HCD 2.0 starts the node (section 6).
5. While both products run, each node enforces its own rules: a request may be allowed by one coordinator and refused
   by another.
6. Internode TLS: an upgraded node never retries in plain text a connection it encrypts to a DSE 5.1 node, or to a node
   whose version it does not know yet, as [RUNBOOK-DSE6.md section 1, "Internode TLS: no plain-text retry towards DSE
   nodes"](RUNBOOK-DSE6.md#s1-tls-fallback) says, with the same WARN; it reaches the DSE 5.1 nodes it encrypts to on
   `ssl_storage_port`, the only port on which DSE 5.1 accepts TLS. DSE 5.1 runs on Java 8 and HCD 2.0 on a newer Java,
   which may not enable some older protocols and cipher suites, and the preflight does not check the TLS settings:
   before the first node, check that the two negotiate, internode and client TLS. With the shipped protocol and cipher
   suite settings on both sides (on DSE 5.1, the protocol `TLS` and the JVM's default cipher suites), they negotiate
   TLSv1.3 or TLSv1.2, depending on the update of DSE 5.1's Java 8. The truststore: section 3b, "The truststore, with
   internode TLS". With `require_client_auth: true` and `internode_encryption: rack` or `dc`, HCD 2.0 warns at each
   start that a peer claiming its rack or data center bypasses the certificate check: where mutual internode TLS is
   required, switch DSE 5.1 to `internode_encryption: all` with `require_client_auth: true` before the upgrade. DSE 5.1
   has no `server_encryption_options.optional` key and refuses it; on HCD 2.0 set `server_encryption_options.optional:
   false` (with `optional` unset and a keystore set, HCD 2.0 also accepts plain text).

## <a id="stop"></a>Stopping a node

As [RUNBOOK-DSE6.md, "Stopping a node"](RUNBOOK-DSE6.md#stop): `nodetool disablebinary`, wait 15 s, `nodetool drain`
(exit 0 and `DRAINED` in `system.log`), then stop the node. On DSE 5.1, `dse cassandra-stop` also drains. With Thrift
off (section 1 item 3) there is no Thrift port to close.

## <a id="s0"></a>0. Known limitations

* **Not for production.** Never on a production cluster.
* **Benchmark first.** Before the upgrade, benchmark the cluster's workload on HCD 2.0 with the settings that stay after
  the switch (`paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`, `sstable: selected_format: big`, section
  5): from F2 on there is no way back to DSE 5.1.
* **Any DSE 5.1 release from 5.1.24** (section 1, "Required DSE release"): the procedure scrubs every node (section 1
  item 2), and the `nodetool scrub` of earlier releases can reset the deletion time of tombstones; an earlier release is
  upgraded within DSE 5.1 first. The preflight blocks on an earlier release or one of another line and warns when the
  nodes run different 5.1 patch releases; an upgraded node does not check the release of its DSE 5.1 peers. DSE 5.0 and
  earlier, and clusters that hold DSE 5.1 and DSE 6 nodes at once, are out of scope.
* **Only DSE core.** No DSE Search, Graph, Analytics, DSEFS/CFS, Advanced Replication, tiered storage or in-memory
  tables (appendix B).
* **No materialized views.** The in-place upgrade does not support them: drop every view on DSE 5.1 (section 1 item 2);
  the base tables keep their data. The preflight blocks on them (`MATERIALIZED_VIEW`), an upgraded node refuses to start
  while the schema holds one, and the DSE 5.1 mode refuses `CREATE MATERIALIZED VIEW`, even with `allow_ddl` (appendix
  A). Once every node runs `UPGRADING`, views can be created again as HCD 2.0 views
  ([RUNBOOK-DSE6.md section 0](RUNBOOK-DSE6.md#s0)).
* **No SAI during the upgrade.** DSE 5.1 has no SAI. An upgraded node refuses a `CREATE INDEX` as a schema change;
  started with `allow_ddl` it does not refuse an SAI index, which no DSE 5.1 node receives: create none. SAI indexes are
  created after the switch to `UPGRADING`.
* **A schema change made with `allow_ddl` takes the rollback in place away**: after a table is created or altered that
  way, every upgraded node writes `system_schema.tables` with a column DSE 5.1 does not have, and goes back with the
  rollback from the snapshot ([section 4](#s4-ways)); the rollback check in place does not detect the other schema
  changes (drops, types, functions, aggregates, keyspaces), so after any of them also take the rollback from the
  snapshot.
* **No encrypted tables.** The preflight blocks on them, on the encryption settings of appendix B and, with
  `system_info_encryption` off, on sstables of `system.batches` and `system.paxos` that still name an encrypting
  compressor (`TDE_TABLE`); an upgraded node refuses to start while the schema encrypts a table (appendix A.3), and
  leaves such an sstable out.
* **No incremental repair, no transient replication** while the storage mode is `DSE_5_1`, and after the switch to
  `UPGRADING` until the `me` sstables are rewritten (section 5): use full repairs.
* **A schema change or a repair run through a DSE 5.1 node during the mixed phase is not prevented.** A DDL run on a DSE
  5.1 node reaches the other DSE 5.1 nodes only (the upgraded nodes ignore it, and count it in `nodetool compatstatus`
  as `schema push (ignored)`); a repair started on a DSE 5.1 node fails at once but leaves its session on the DSE 5.1
  replicas until the node that started it restarts. A materialized view created that way is reported by the next node's
  preflight (section 3a, P0); one created after that P0 makes that node refuse to start (appendix A.4), and a custom
  index of a class HCD 2.0 cannot load, SASI among them, makes its start fail when the keyspace is opened. If it
  happens: upgrade no further node and report to the upgrade owner.
* **Serial reads under contention** coordinated by an upgraded node can fail with a `WriteTimeout` (write type `CAS`),
  as [RUNBOOK-DSE6.md section 0](RUNBOOK-DSE6.md#s0) says for DSE 6: applications handle it as a `ReadTimeout` of a
  serial read; it stays after the switch to `UPGRADING` while `paxos_variant` is `v1`.
* **Some reads are refused** by an upgraded coordinator in the DSE 5.1 mode (the features of [RUNBOOK-DSE6.md appendix
  A.8](RUNBOOK-DSE6.md#a8), refused with `storage_compatibility_mode DSE_5_1 refuses read with <feature>: it is not
  available while the upgrade from DSE is in progress`), among them an `IN` that the replicas filter, such as
  `v IN (1, 2) ALLOW FILTERING`, which DSE 5.1 replicas fail: change the query or wait for the switch to `UPGRADING`.
  **A read at `ONE` answered by an upgraded replica can be stale**: DSE 5.1 does not deliver hints to upgraded nodes
  during the upgrade (section 3b, "Hints during the mixed phase").

## <a id="s1"></a>1. Before the first node

<a id="s1-release"></a>**Required DSE release.** Every node runs DSE 5.1 from 5.1.24, any later patch release (`dse -v`
prints `5.1.<n>`; `nodetool version` prints `ReleaseVersion: 3.11.3.<build>`): item 2 scrubs every node, and the
`nodetool scrub` of earlier releases can reset the deletion time of tombstones. The preflight blocks on an earlier
release or one of another line, on the node and in `system.peers` (`DSE_RELEASE`, `MIXED_RELEASES`, `PEER_RELEASE`), and
warns with `MIXED_RELEASES` when peers run another DSE 5.1 patch release than the node. Upgrade an earlier release
within DSE 5.1 first, with DSE's own procedure. Updating to DSE 5.1.51 or later before the upgrade is recommended (the
preflight warns on an earlier release: `DSE_RELEASE`, `PEER_RELEASE_OLD`). **Java of the DSE 5.1 nodes:** DSE 5.1 runs
on Java 8 only; every DSE 5.1 node must run a Java 8 build that reads the modification times of files to the millisecond
(the fix of JDK-8177809): after a rollback, DSE 5.1 compares the times of the transaction logs HCD 2.0 wrote, in
milliseconds, with what its JVM reads from the files. No tool checks it (the preflight runs on another Java and does not
see DSE's): check the build of each node by hand against its vendor's release notes. This version does not name the
first update of each vendor that carries the fix.

<a id="s1-build"></a>**Build requirement.** Use the HCD 2.0 release of the header. A quick check of a tarball: the
output of `tools/bin/dsepreflight --help` lists `--rollback-check` and `--jvm-options`, the options of the DSE 5.1 path
(this shows that the tarball has the DSE 5.1 checks; it does not identify the release).

<a id="s1-order"></a>**Order of work.** The items keep their numbers, which are not the order in which they are done:

**Step 0.** The required DSE release and Java, above, on every node. If bringing a node to its Java build needs a
restart, do step 1 (item 7) first: while `system_auth` has one replica, a restart fails the requests of open sessions
(item 7). The restarts of an upgrade within DSE 5.1 (a node before 5.1.24) come before step 1, as DSE's procedure makes
no schema change while it runs, and can fail such requests: do them when few clients are connected, then step 1 at once.

**Step 0b.** Appendix C: give [CLIENTS.md](CLIENTS.md) to the application teams. Make the schema changes of its section
3.6 only once each team has confirmed it is ready for them. With a second native port, start step 4 only once each team
has confirmed that its clients of that port are ready for the cutover of item 4 (CLIENTS.md section 3.5). Run item 0
only once each team has confirmed its section 3.7 (P7).

**Step 1.** Item 7: the replication of `system_auth` and `dse_security` (schema changes and their repair, before item 0
and before any other restart of this section, except those of an upgrade within DSE 5.1 in step 0).

**Step 2.** Item 2, first part: repair any leftover row beside a view (section 6), drop every materialized view, then
`nodetool upgradesstables` on every node, until every sstable is at `me`, then `nodetool scrub
--reinsert-overflowed-ttl` on every node.

**Step 3.** The rest of item 2, items 1, 1b, 3 and 4 and appendix B: remove or change on DSE 5.1 what this software does
not support (schema and access-control changes, so before item 0; `DROP COMPACT STORAGE` only after step 2).

**Step 4.** The `dse.yaml` and `cassandra.yaml` changes of step 3 (`start_rpc: false`, one native port in the window
agreed for item 4, with its checks after the last restart, `allow_row_level_security: false`,
`transparent_data_encryption_options`, `system_info_encryption` and `hints_compression` as appendix B says) take effect
at DSE's next start: restart every DSE 5.1 node, one at a time ("Stopping a node"), with every other node up, and check
`nodetool status` (every node `UN`) between nodes. If none of these changes was needed, no restart is needed: write that
down.

**Step 5.** With several data centers: write down the order of the data centers and, in each, the nodes that are not
seeds, then the seeds, as [RUNBOOK-DSE6.md section 3](RUNBOOK-DSE6.md#s3-order-dc) says.

**Step 6.** Item 0: the preflight on every DSE 5.1 node, the aggregate, the schema version written down.

**Step 7.** Item 5 applies from now on until the switch to `UPGRADING`.

**Step 8.** Item 6: the full repair, right before the first node. Then section 3 for the first node.

<a id="s1-item0"></a>**0. Run the preflight inspection on every DSE 5.1 node** (after every schema change of section 1).
Unpack the HCD 2.0 tarball anywhere on the node (for example `/tmp/hcd`) without installing it, with the Java of section
3, "Staging, before 3a", for the tool only, never in place of DSE's Java 8. The tool reads `system.local`,
`system.peers`, `system_schema` and `system_auth` from their sstables, so on the running node first flush them, one
keyspace per command:
   ```
   nodetool flush system && nodetool flush system_schema && nodetool flush system_auth
   /tmp/hcd/tools/bin/dsepreflight --json /tmp/preflight-<broadcast address>.json
   ```
Run it as root or as DSE's OS user, with a Java version HCD 2.0 supports, as for any HCD 2.0 tool: its launcher refuses
DSE's Java 8 with exit 1, the exit of a blocking finding, and no report; a run counts only if it printed its `Result:`
line and, with `--json`, wrote that file anew. Pass `--conf-dir`, `--dse-yaml`, `--dse-home`, `--jvm-options` (when
`jvm.options` is not next to `cassandra.yaml`) or the directory options if the tool does not find DSE's files, and
`--metadata-dir` with the `metadata_directory` HCD 2.0 will use (section 3b step 3) when it is not
`/var/lib/cassandra/metadata`. Exit 0 is ready (warnings included), 1 a blocking finding, 2 not inspected (a usage or
inspection error). The tool reads the files only, not the running node: check by hand on every DSE 5.1 node that
`nodetool statusthrift` prints `not running`, that `nodetool status` shows every node `UN` and that `nodetool
describecluster` shows one schema version. The tool reads `cassandra.yaml` and `jvm.options` only: check by hand on the
command line of the running DSE process (as root, `tr '\0' ' ' < /proc/<pid>/cmdline`, the pid listening on DSE's client
port) the JVM options set elsewhere (`cassandra-env.sh`, `JVM_OPTS`, `JVM_EXTRA_OPTS`, `/etc/default/dse`): no
`-Dcassandra.start_rpc=true`, no `-Dcassandra.force_3_0_protocol_version=true`, no `-Denable-old-dse-state=true`, and
each `-Dcassandra.storage_port=` or `-Dcassandra.ssl_storage_port=` equal to the file's value; a
`-Dcassandra.native_transport_port=` is the main port DSE serves, carried as HCD 2.0's `native_transport_port`, and the
file then sets no `native_transport_port_ssl` (item 4). Collect every node's report into one directory and run
`dsepreflight --aggregate <directory>` with the same release of the tool: it exits 1 unless every report can be read and
is ready, the reports come from one cluster, with one report per node, DSE 5.1 on every node (different 5.1 patch
releases are a warning), one schema version and one `storage_port`, and there is a report for every DSE node of
`system.peers`. The aggregate checks neither the age of the reports nor the tool release that wrote them; there is no
time limit (collection may take days): use one release of the tool for every report and the aggregate, take the reports
once the change freeze has begun (no schema, role or permission, topology or configuration change and no `TRUNCATE` from
the first report to the end of the upgrade), take a node's report again if it was restarted with a changed configuration
or if the schema, permissions or topology changed after it, keep one file per node named by its address, and run the
aggregate on the complete set just before the first node is upgraded ([PREFLIGHT.md](PREFLIGHT.md), "Collecting the
reports of a large cluster"; the aggregate on a partial set lists the nodes still missing as `MISSING_REPORT`). Write
down that schema version. Do not start the upgrade while any node or the aggregate reports a blocking finding: resolve
each as [PREFLIGHT.md](PREFLIGHT.md) section 7 says for its code (the tool prints the code and the values found, no
remedy). The report names the setting to use (`storage_compatibility_mode to set: DSE_5_1`); the other settings to carry
into HCD 2.0 are those of section 3b step 3.

<a id="s1-item1"></a>**1. Row-level access control, on DSE 5.1.** An upgraded node refuses to start while a table is
restricted to rows (`DSE_RLACA` in its `extensions`) or a `rows/…` grant exists, whether row-level access control is
enforced in `dse.yaml` or not; the preflight blocks on them (`ROW_LEVEL_ACCESS`), and warns `ROW_LEVEL_ACCESS` while DSE
5.1 enforces row-level access control on the node. First give the users who read restricted tables through `rows/`
grants the access they need without row-level access control (or none). Then:
   * A **table** restricted to rows: `UNRESTRICT ROWS ON <ks>.<table>`, then `REVOKE` its `rows/` grants, which
     `UNRESTRICT ROWS` leaves: `REVOKE SELECT ON '<value>' ROWS IN <ks>.<table> FROM <role>`, and the same for
     `MODIFY`, for each grant the preflight lists.
   * A **view** restricted to rows: never `UNRESTRICT ROWS` on it; it is dropped with the other views (item 2).
   * Then `authorization_options.allow_row_level_security: false` in `dse.yaml` (step 4's restart).
   * Proxy login and proxy execution: make the applications log in as the role they need ("Security first").

<a id="s1-item1b"></a>**1b. Only DSE core.** On DSE 5.1, before item 0: restart every Search, Analytics, Graph or CFS
node as a plain Cassandra node (`dse cassandra` without `-s`, `-k`, `-c` or `-g`; for a package install, every workload
of `/etc/default/dse`, `GRAPH_ENABLED`, `SOLR_ENABLED`, `SPARK_ENABLED` and `CFS_ENABLED`, set to 0; `-c` starts CFS)
while every other node is up (with `DseSimpleSnitch` a node's data center is named after its workloads: move such a node
to a snitch that keeps its data center name first, `GossipingPropertyFileSnitch` with its `dc` and `rack` in
`cassandra-rackdc.properties`, then `nodetool flush system` and the preflight again); drop the search indexes (`DROP
SEARCH INDEX ON <ks>.<table>`), delete the `solr.data` directories and drop `solr_admin` once no node runs Search;
migrate and drop the graph keyspaces, the Analytics, DSEFS and CFS keyspaces and `dse_advrep`, empty or not; alter every
table on tiered storage or in-memory compaction to a compaction strategy of Apache Cassandra; alter every table
compacted by `DateTieredCompactionStrategy` to `TimeWindowCompactionStrategy` (`ALTER TABLE … WITH compaction =
{'class': 'TimeWindowCompactionStrategy', …}`), which HCD 2.0 no longer has. The workloads of every node are checked by
the preflight run on that node only (`NON_CORE_WORKLOAD`): an upgraded node checks neither its own workload nor what its
peers run. An upgraded node refuses to start while a keyspace, graph, search index, `solr.data` directory or view of
these features remains (`storage_compatibility_mode DSE_5_1 refuses starting with DSE features: …`, appendix A.4), and
fails to load the schema while a table names a compaction class it does not have. A graph is the keyspaces `<g>`,
`<g>_system` and `<g>_pvt` with `<g>_pvt` of `LocalStrategy`, as DSE 5.1 creates it: user keyspaces of those names with
another replication are not one.

<a id="s1-item2"></a>**2. Every sstable at `me`, and the schema HCD 2.0 needs.** First, on DSE 5.1, every materialized
view: `DROP MATERIALIZED VIEW <ks>.<view>` (`MATERIALIZED_VIEW`; list them with `PAGING OFF;` then `SELECT
keyspace_name, view_name FROM system_schema.views;`), so that `upgradesstables` does not rewrite them. The in-place
upgrade does not support materialized views, and an upgraded node refuses to start while the schema holds one. The base
tables keep their data; the applications read the base table or a table they maintain instead; once every node runs
`UPGRADING`, views can be created again as HCD 2.0 views ([RUNBOOK-DSE6.md section 0](RUNBOOK-DSE6.md#s0)). Repair first
a leftover row beside a view (`VIEW_TABLE_ROW`, section 6): the view's drop fails on that node while the row is there.
With `auto_snapshot` on, DSE keeps a snapshot of each dropped view (`nodetool listsnapshots`); remove only that one, by
its tag, with `nodetool clearsnapshot -t <tag> -- <keyspace>`, never `nodetool clearsnapshot` without a tag, which
removes every snapshot of the node. Then, on every DSE 5.1 node: `nodetool upgradesstables` (every keyspace), until
`find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -v '/me-'` prints nothing;
the preflight blocks on any other version (`SSTABLE_FORMAT`). Then, on every DSE 5.1 node, one node at a time: `nodetool
scrub --reinsert-overflowed-ttl`, which rewrites the cells whose expiration time a TTL set past 2038 overflowed when an
earlier release wrote them: such a cell, sent by an upgraded node, fails the read of a DSE 5.1 coordinator. The scrub
first takes a snapshot of each table (not with `-ns`), with one `pre-scrub-<timestamp>` tag per table, which keeps the
space of the sstables it rewrites. To free it, run no other scrub on that node meanwhile, and list the snapshot tags on
disk right before the scrub and again right after it succeeded (`nodetool listsnapshots` leaves out the `system` and
`system_schema` keyspaces, which the scrub snapshots too):
```
find <each data_file_directories entry> -mindepth 4 -maxdepth 4 -path '*/snapshots/pre-scrub-*' -printf '%f\n' | sort -u
```
Remove with `nodetool clearsnapshot -t <tag>` only the tags of the second listing that are not in the first: another
`pre-scrub-` tag belongs to another scrub or was made by hand, and `clearsnapshot -t` removes the tag in every keyspace.
Then, on DSE 5.1:
   * every `COMPACT STORAGE` table: `ALTER TABLE <ks>.<table> DROP COMPACT STORAGE` (it needs every sstable at `me`, so
     after `upgradesstables`; adapt the applications to the table's new columns first) (`COMPACT_STORAGE`);
   * every SASI index: `DROP INDEX`; create an SAI index after the switch to `UPGRADING` if needed
     (`UNLOADABLE_CLASS`): HCD 2.0 has no SASI, so an upgraded node fails to start with one;
   * every table compressed with a compressor other than `LZ4Compressor`, `SnappyCompressor` or `DeflateCompressor`,
     or encrypted: `ALTER TABLE … WITH compression = {'class': 'LZ4Compressor'}`, then
     `nodetool upgradesstables -a <ks> <table>` on every node: an upgraded node refuses to start on such a table
     (appendix A.3). The preflight blocks on encrypted tables (`TDE_TABLE`) and on a compressor HCD 2.0 cannot load
     (`UNLOADABLE_CLASS`), but not on a compressor HCD 2.0 loads other than the three; list the compression on a DSE 5.1
     node with `PAGING OFF;` then `SELECT keyspace_name, table_name, compression FROM system_schema.tables;`, and check
     that every `class` is one of the three (by its short name or under `org.apache.cassandra.io.compress`), or that
     compression is off;
   * column types, keyspaces, tables, user types and functions the preflight cannot load in HCD 2.0 (`UNLOADABLE_*`,
     `JAVASCRIPT_UDF`, `UDF_LANGUAGE`): change them as [PREFLIGHT.md](PREFLIGHT.md) section 7 says;
   * every column of a type HCD 2.0 loads but does not write for DSE 5.1, a type outside those of Cassandra 3.11 and
     DSE's geometric and date range types, such as a custom type (`COLUMN_TYPE`): drop it as
     [PREFLIGHT.md](PREFLIGHT.md) section 7 says (its secondary indexes first), or its table for a column of the primary
     key; an upgraded node refuses to start on it (appendix A.3);
   * every sstable whose header names a dropped column of a type the DSE 5.1 mode does not write
     (`DROPPED_COLUMN_TYPE`), also after the drop of a `COLUMN_TYPE` column: `nodetool upgradesstables -a <keyspace>
     <table>` on that node, as [PREFLIGHT.md](PREFLIGHT.md) section 7 says.

<a id="s1-item3"></a>**3. Thrift off.** HCD 2.0 has no Thrift. DSE 5.1's installed `cassandra.yaml` has `start_rpc:
true`, so nearly every node needs `start_rpc: false` (and no `-Dcassandra.start_rpc=true` among its JVM options), with
step 4's restart (or `nodetool disablethrift` at once, the setting for the next start); move every Thrift client to CQL
before it. The preflight blocks while Thrift is on at start (`THRIFT`); it does not see the Thrift clients still
connected: check on every node, before the restart, that the JMX gauge `connectedThriftClients` is 0.

<a id="s1-item4"></a>**4. One native port.** DSE 5.1 announces no native port per node, so drivers use one port for
every node, and every upgraded node must keep the `native_transport_port` of the DSE 5.1 nodes until the switch to
`UPGRADING`. A cluster with a second port (`native_transport_port_ssl`) moves to a single port on DSE 5.1 before the
first node; the preflight blocks while `cassandra.yaml` sets `native_transport_port_ssl` to a port other than its
`native_transport_port` (`NATIVE_PORTS`), and reads that file only: with `-Dcassandra.native_transport_port=` on DSE's
command line, that value is the main port and a `native_transport_port_ssl` equal to the file's `native_transport_port`
is a second port the tool does not see, as [RUNBOOK-DSE6.md section 1, "One native
port"](RUNBOOK-DSE6.md#s1-native-port) says; remove it, and carry that value as HCD 2.0's `native_transport_port`. DSE
5.1 serves the two ports as DSE 6 does, so the move is the client cutover of [RUNBOOK-DSE6.md section 1, "One native
port"](RUNBOOK-DSE6.md#s1-native-port), done in the restarts of step 4 of the order of work: the teams confirm that the
clients of the second port, with TLS or not, are ready to connect to the main port (the
`-Dcassandra.native_transport_port=` value when DSE's command line sets one, otherwise `native_transport_port`) (step
0b) and agree on a window; step 4 restarts every node with `native_transport_port_ssl` removed and `optional: true`
under `client_encryption_options` while plain-text clients remain (HCD 2.0 carries it; set `optional: false` only once
every client uses TLS); the clients of the second port wait until the last restart; then the TLS check of each node,
with `cqlsh --ssl` from a client host as that section's step 3 says; then the teams start the clients of the second port
on the main port checked there and confirm that they connect. Change the port only after the switch to `UPGRADING`.

<a id="s1-item5"></a>**5. No topology or schema changes** for the whole mixed phase: no node added, replaced,
decommissioned, removed or moved (a node lost for good: section 6), no data center added, no repair, no `import`,
`refresh` or `sstableloader`, no DDL, no `TRUNCATE`, no grant and no role change. Upgraded nodes refuse these (`nodetool
upgradesstables` and `recompress_sstables` are allowed in the DSE 5.1 mode: section 4 needs the first); DDL, `TRUNCATE`,
grants and repair run on a DSE 5.1 node are not prevented (section 0; `TRUNCATE`: appendix A.5). Before every node's
upgrade, `nodetool describecluster` on every DSE 5.1 node shows one schema version among the DSE 5.1 nodes, the one
written down at item 0 (3a).

<a id="s1-item6"></a>**6. A full repair first, and a time limit.** Read the deadline: on a DSE 5.1 node,
`PAGING OFF;` then `SELECT keyspace_name, table_name, gc_grace_seconds FROM system_schema.tables;`. Tables with
`gc_grace_seconds` 0 or very short take no deletes, or the value is raised on DSE 5.1 before item 0. Right before the
first node, on every node in turn (with several data centers, one data center after the other): `nodetool repair -full
-pr`, then `nodetool repair -full -pr system_distributed` (a repair without a keyspace leaves it out), saving each
output; DSE 5.1's default is a full repair only for tables never repaired incrementally; `-full` makes it full for
every table. From the start of that repair, the whole mixed phase, the switch to `UPGRADING` and F3 must finish within
the smallest `gc_grace_seconds` of the tables that take deletes. Past it, a delete an upgraded node missed can come
back: if the deadline is going to be missed, stop and report to the upgrade owner. Every command must exit 0; a failed
one is run again, whole, on its node.

<a id="s1-item7"></a>**7. The replication of `system_auth` and `dse_security`** (and, with several data centers, of the
other replicated system keyspaces). HCD 2.0 reads roles and permissions at `auth_read_consistency_level`, `LOCAL_QUORUM`
by default. DSE 5.1's default for `system_auth` and the other replicated system keyspaces is `SimpleStrategy` with one
replica: with it, the logins of the roles a down node holds fail during the mixed phase. DSE 5.1 also reads a role's
options from `dse_security` at each new login, with no cache (at `QUORUM` for the role `cassandra`, at `LOCAL_ONE` for
every other role). With `system_auth` at one replica, while the node holding a role's replica is down, the requests of
that role's open sessions through a DSE 5.1 node fail once the caches expire (`Cannot achieve consistency level
LOCAL_ONE`, `QUORUM` for the role `cassandra`, whose rows DSE 5.1 reads at `QUORUM`; DSE logs the ERROR `Unexpected
exception during request`); with `system_auth` or `dse_security` at one replica, its new logins fail too: do this item
before any other restart of this section, except those of an upgrade within DSE 5.1 in step 0 (item 1b's restarts and
snitch move, and the order of work's restart of the `dse.yaml` and `cassandra.yaml` changes); `dse_security` follows the
same rule, with one data center too; the preflight does not check it. The preflight blocks while a data center has no
replica of `system_auth` or fewer nodes than its `LOCAL_QUORUM` needs (`SYSTEM_AUTH_REPLICATION`). The rule and the
steps are those of [RUNBOOK-DSE6.md section 1 item 7](RUNBOOK-DSE6.md#s1-item7): on DSE 5.1, before item 0, `ALTER
KEYSPACE` to `NetworkTopologyStrategy` with replicas in every data center (three, or as many as its nodes if fewer,
recommended), as a superuser, `system_auth` last, then `nodetool repair -full system_auth` on every node, one at a time,
and after it `nodetool repair -full <keyspace>` for each other keyspace the same way. Until the repair of `system_auth`
DSE 5.1 can refuse a role other than `cassandra` through some nodes, in open sessions too once the authentication caches
expire (2 s by default on DSE 5.1) (`User <role> has no <permission> permission on <resource> or any of its parents`,
here `ALTER` on `<keyspace <keyspace>>`; at a new login `Failed to login. Please re-try.`): DSE 5.1 reads a role at
`LOCAL_ONE` (the role `cassandra` alone at `QUORUM`), and a new replica of `system_auth` does not hold it yet. If that
happens, finish `nodetool repair -full system_auth` on every node and retry what was refused. Single-node and small
clusters can be upgraded as they are.

## <a id="s2"></a>2. No SAI during the upgrade

Nothing to set, as in the upgrade from DSE 6, where `storage_compatibility_mode` selects the SAI on-disk version
([RUNBOOK-DSE6.md section 2](RUNBOOK-DSE6.md#s2)). DSE 5.1 has no SAI: do not add `-Dcassandra.sai.latest.version`, and
create no SAI index until the switch to `UPGRADING` (an upgraded node refuses it as a schema change; with `allow_ddl` it
does not, see section 0).

## <a id="s3"></a>3. Per node

<a id="s3-order-dc"></a>**Order across data centers.** As [RUNBOOK-DSE6.md section 3](RUNBOOK-DSE6.md#s3-order-dc): one
data center at a time, one node at a time, the seeds of each data center last; a data center with a rolled-back node
finished before any other node is upgraded; no step while a data center is down.

<a id="s3-staging"></a>**Staging, before 3a.** As [RUNBOOK-DSE6.md, "Staging, before 3a"](RUNBOOK-DSE6.md#s3-staging): a
Java version HCD 2.0 supports, `<java>`, as an unpacked tarball (for example under `/opt`) or as a package, as long as
DSE 5.1, its tools and its `nodetool` keep running on DSE's Java 8 (DSE 5.1 starts on Java 8 only; run its `nodetool` on
Java 8 too): a package must not take over the `java` DSE 5.1 runs with, or, if it does, the default `java` is set back
to Java 8; write down the Java DSE runs with and check it again after the staging. HCD 2.0 always gets `<java>` through
the `JAVA_HOME` and `PATH` lines of its service unit (section 3b step 3). Unpack HCD 2.0 (for example into `/opt/hcd`),
owned by the OS user DSE runs as (`cassandra` for a package install). Keep the tarball file on the node until the node
is upgraded.

### <a id="s3a"></a>3a. Checks before every node (stop on any deviation)

- <a id="s3a-p0"></a>P0. Run `dsepreflight` on the next node, as in section 1 item 0 (the three flushes first), and
  `nodetool statusthrift` on it prints `not running`. `READY` (exit 0) only: a blocking finding stops. In the mixed
  phase the `UPGRADED_PEERS` note and a `PENDING_HINTS` warning for the hints the DSE 5.1 nodes keep for upgraded nodes
  (3b step 0) are expected. A `PENDING_HINTS` warning for host ids not in the ring: 3b step 0 stops on them. A
  `PENDING_HINTS` warning `cannot list the hints directory <dir>: <error>` is not: the hints files were not checked for
  `HINTS_COMPRESSION`; make the directory readable by the user running the tool and run it again.
- <a id="s3a-p1"></a>P1. `nodetool status` on every node: every node `UN` in every node's view.
- <a id="s3a-p2"></a>P2. `nodetool describecluster` on every node, DSE 5.1 and upgraded alike, under `Schema versions`:
  one version before the first upgrade, listing every node; in the mixed phase the same two on every node, the one
  written down at section 1 item 0 listing exactly the DSE 5.1 nodes and another listing exactly the upgraded nodes;
  after the last node, one version listing every node (as F1 requires); no `UNREACHABLE` line (a node down, or that did
  not answer in time): stop on one.
- <a id="s3a-p3"></a>P3. `dse -v` gives a 5.1 release from 5.1.24 (`5.1.<n>`) on every node not yet upgraded.
- <a id="s3a-p4"></a>P4. On the next node,
  `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -v '/me-'` prints
  nothing.
- <a id="s3a-p5"></a>P5. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- <a id="s3a-p6"></a>P6. `nodetool compatstatus` on every upgraded node: `Storage compatibility mode   : DSE_5_1`, and
  under `DSE peers` one line per DSE 5.1 node, `<address>:<port> release 3.11.3.<build>, NET_VERSION 11`, followed by `,
  DSE 5.1.<n>` when the node gossips its DSE version; `NET_VERSION unknown`, with possibly `release unknown` and no `,
  DSE …` part, for a DSE 5.1 node whose gossip has not reached this node yet: check again; no `schema push (ignored)`
  line under `Requests refused (upgrade)`.
- <a id="s3a-p7"></a>P7. Every driver pins native protocol V4, and `cqlsh` too, as the application teams confirmed
  (appendix C).
- <a id="s3a-p8"></a>P8. Monitoring green (no failed request, no wrong read).

### <a id="s3b"></a>3b. The node itself

<a id="s3b-batches"></a>**Batches, before step 0.** With cqlsh connected to this node: `PAGING OFF;` then
`SELECT id, toTimestamp(id), version FROM system.batches;` shows no row older than about two minutes (if older ones
stay, wait and check again).

<a id="s3b-step0"></a>**0.** `nodetool disablebinary`, then wait 15 s. List the hints files (`ls <hints_dir>`) and map
the host id at the start of each name with `nodetool status`: files for DSE 5.1 nodes, wait until they disappear; files
for a host id not in the ring, stop; files for upgraded nodes, leave them: DSE 5.1 does not deliver hints to an upgraded
node (it sends hints only to a node that gossips its own schema version), and HCD 2.0 delivers them after this node's
start. If you stop here, run `nodetool enablebinary`.

<a id="s3b-step1"></a>**1.** `nodetool flush`, then `nodetool snapshot -t pre-hcd-<UTC timestamp>` (the rollback from
the snapshot, the fallback of section 4, restores `system` and `system_schema` from it, and its check looks for it by
that prefix; the rollback in place does not use it); copy `cassandra.yaml`, `dse.yaml`, `jvm.options` and
`cassandra-rackdc.properties` aside. DSE 5.1 has no node metadata directory: nothing else to copy.

<a id="s3b-step2"></a>**2.** DSE 5.1's hints for other DSE 5.1 nodes delivered (step 0), then `nodetool drain`; check
that it succeeded (exit 0 and `DRAINED`); write down its UTC time; stop DSE.

<a id="s3b-step3"></a>**3.** Make sure DSE cannot start on this node again, and create HCD 2.0's service unit, as
[RUNBOOK-DSE6.md section 3b step 3](RUNBOOK-DSE6.md#s3b-step3) says (`systemctl disable dse`, the drop-in
`hcd-upgraded.conf` with `RefuseManualStart=yes`, `/etc/systemd/system/hcd.service` with the `JAVA_HOME` and `PATH`
lines naming `<java>`). In HCD 2.0's `conf/cassandra.yaml` carry DSE's settings as the mapping of [RUNBOOK-DSE6.md
section 3b step 3](RUNBOOK-DSE6.md#s3b-step3) says (`cluster_name`, `num_tokens` and the tokens, the partitioner, the
addresses and ports, with `storage_port`, `ssl_storage_port` and `native_transport_port` as DSE runs with them (a
`-Dcassandra.<key>=` value on DSE's command line over the file's), the seeds, the snitch mapped as that table says and
`cassandra-rackdc.properties` with the data center and rack of the node's `system.local`, the authentication classes
mapped, `internode_compression`, `client_encryption_options`, `saved_caches_directory`, `cdc_raw_directory`, the
user-defined function settings renamed as that section says, `local_system_data_file_directory` left unset, as that
section says; with internode TLS, `server_encryption_options` with the keys HCD 2.0 accepts, DSE 5.1's `store_type`
among them, and, where mutual internode TLS is required, `optional: false` ("Security first", rule 6); HCD 2.0 opens the
same truststore with its password, while DSE 5.1 loads it without one, so a PKCS12 truststore DSE 5.1 trusts its peers
with already holds its certificates unencrypted; a new one is written as below) and set these keys where the shipped
file has them (do not add a second copy; uncomment those it has commented out):
   ```
   storage_compatibility_mode: DSE_5_1
   sstable:
     selected_format: big
   uuid_sstable_identifiers_enabled: false
   paxos_variant: v1
   data_file_directories: [<DSE's data directories>]
   commitlog_directory: <DSE's commit log directory>
   hints_directory: <DSE's hints directory>
   saved_caches_directory: <DSE's saved caches directory>
   metadata_directory: /var/lib/cassandra/metadata
   ```
`metadata_directory` is HCD 2.0's own (DSE 5.1 has none): it holds the files of the upgrade, the marker
`dse-upgrade-in-progress` and `dse51-resource-index-fill-owed`, which makes the node fill the reverse index of the
permissions after the switch to `UPGRADING` (section 5, F4). Take
`/var/lib/cassandra/metadata`, where the preflight tool and the rollback check look for it whatever DSE's directories
are; another directory works if every inspection of a node by the tool, item 0's preflight included, and every
`--rollback-check` names it with `--metadata-dir` (`--aggregate` takes no such option). Keep it the same at every start
until the switch to `UPGRADING`. Leave `flush_compression` unset, or `fast` or `table`; leave `hints_compression` unset,
or set one DSE 5.1 can build (`LZ4Compressor`, `SnappyCompressor` or `DeflateCompressor`; appendix A); leave
`transient_replication_enabled` false, and `-Dcassandra.sstable.checksums.type` and
`-Dcassandra.sstable.compression.selector.class` unset; the shipped file names `paxos_variant` only in a comment: add
`paxos_variant: v1`, or leave it out, v1 being the default; leave `paxos_state_purging` unset, or `legacy`. With
internode TLS, keep `legacy_ssl_storage_port_enabled: false` (the node listens on `ssl_storage_port` for the DSE 5.1
nodes without it). Add no `-Dcassandra.sai.latest.version` (section 2) and no
`-Dcassandra.storage_compatibility_mode.dse_version` (the node gossips the DSE version 5.1.51 itself). Do not change the
seed list. Keep `storage_compatibility_mode: DSE_5_1` while the node runs in the mode: it is the value of the DSE
release the cluster ran. In the mode, `system.local` records only the numbers of the release (`SELECT release_version
FROM system.local` shows them, `nodetool version` the whole release): DSE 5.1 parses them after a rollback. A start in a
DSE 6 mode is refused once the node has started in `DSE_5_1`: its upgrade marker names DSE 5.1 (appendix A.1).

<a id="s3b-truststore"></a>**The truststore, with internode TLS.** DSE 5.1 opens the truststore without its password,
HCD 2.0 opens the same file with it, so the certificates in it must be unencrypted; otherwise DSE 5.1 fails with `No
trusted certificate found`. A PKCS12 truststore from a recent `keytool` encrypts them by default: write it this way (or
use JKS stores, `store_type: JKS` for both):
   ```
   keytool -importcert -noprompt -alias <alias> -file <CA certificate> -keystore truststore.p12 -storetype PKCS12 \
     -storepass <password> -J-Dkeystore.pkcs12.certProtectionAlgorithm=NONE -J-Dkeystore.pkcs12.macAlgorithm=NONE
   ```
Check it: `openssl pkcs12 -in truststore.p12 -info -nokeys -noout -passin pass:` prints `PKCS7 Data` and `Certificate
bag`, and no `PKCS7 Encrypted data` line.

<a id="s3b-step3b"></a>**3b.** Do not delete DSE 5.1's commit log or hints files: HCD 2.0 replays the commit log at
its first start and delivers the hints. A DSE 6 hints file (`<host id>-<ts>-v1.hints`) is neither loaded nor delivered
in the DSE 5.1 mode.

<a id="s3b-step4"></a>**4.** Start it and enable it at boot (`systemctl enable --now hcd`). Expected at this first
start: the WARN `Running in storage_compatibility_mode DSE_5_1: the node writes big me sstables with numeric generations
and speaks the pre-4.0 dialect with DSE 5.1 peers`; the INFO `Wrote the DSE 5.1 upgrade marker
<metadata_directory>/dse-upgrade-in-progress` (not when the node is upgraded again after a rollback, which keeps the
marker); per DSE 5.1 commit log segment, the INFO `Deleted DataStax Enterprise 5.1 commit log segment <file>, read at
the start; any mutations of unknown tables were skipped` (the segment's writes to DSE 5.1's own tables, skipped, are
lost with it unless the drain of step 2 flushed them; a mutation that also writes a table HCD 2.0 knows, in the same
keyspace and partition (a batch over both), is skipped whole, its writes to that table included: repair those tables at
F3); the INFO `DSE compatibility mode: connecting to the DSE peers <peers> with the pre-4.0 handshake`, logged only when
a saved peer is still a DSE 5.1 node (on a single-node cluster it is absent, and on the last node upgraded it is usually
absent; there the WARN `No DSE peers found: once every node runs this software, delete the DSE upgrade marker <path> and
restart the node with storage_compatibility_mode UPGRADING` is expected, with or without that INFO); `nodetool status`
all `UN` here and, while a DSE 5.1 node remains, on a DSE 5.1 node, `nodetool compatstatus` as P6. A hints file DSE 5.1
left open when it was killed has no `-Statistics.hints` companion: HCD 2.0 logs the WARN ``Cannot find stats component
`<file>` for hints descriptor, initialising with empty statistics.`` at each load of it, harmless. A DSE 5.1 hint for an
upgraded node that writes one of DSE 5.1's own tables is dropped at its delivery, whole if it also writes a table HCD
2.0 knows, with the WARN `Failed to read a hint for /<ip>:<port>: <host id> - table with id <id> is unknown in file
<file>`, and the file is still deleted once delivered: repair those tables at F3 too. Also harmless: per table, the WARN
`Origin of <n> sstables is unknown or doesn't match the local node; commitLogIntervals for them were ignored` (`me`
sstables carry no host id). A driver that tries a DSE protocol version first is refused without a log line. Also
expected, at this start or at every start, with nothing to do: the WARNs `Guardrails value "" for
write_consistency_levels_disallowed does not contain "ANY". …` (the shipped guardrail), `Trie-based SSTables (bti)
should always be the default (current is big). …` (while `selected_format: big` is kept, section 5), `num_tokens <n> too
high. Values over 16 poorly impact repairs and node bootstrapping/decommissioning. …` (when DSE's `num_tokens`, which
the node keeps, is above 16), `Unable to determine block size for commit log directory: …`, `JMX is not enabled to
receive remote connections. …` (local JMX, which `nodetool` uses), and `Found unknown system directory system.<table> at
<path> - this is likely left over from a previous version of Cassandra and should be removed after inspection.` for
system tables HCD 2.0 does not have, such as `schema_keyspaces`, `schema_columnfamilies`, `schema_columns`,
`schema_triggers`, `schema_usertypes`, `schema_functions`, `schema_aggregates`, `batchlog`, `hints`,
`views_builds_in_progress` and `range_xfers`. If the node refuses to start, look its text up in appendix A.

<a id="s3b-step5"></a>**5.** While a DSE 5.1 node remains, on a DSE 5.1 node: `nodetool gossipinfo` shows the upgraded
node with a DSE state (`X_11_PADDING`, the name DSE 5.1's nodetool gives it) holding `"dse_version":"5.1.51"`, and
`SELECT peer, dse_version FROM system.peers WHERE peer = '<upgraded node address>'` shows `5.1.51`: expected. The
upgraded node gossips this DSE 5.1 release, whatever the patch release of the DSE 5.1 nodes, so that their version gates
stay as in a cluster of DSE 5.1 nodes; a start with the system property
`cassandra.storage_compatibility_mode.dse_version` set is refused (appendix A.1).

<a id="s3b-step6"></a>**6.** After a DSE 5.1 node restarts, wait until every upgraded node shows it `UN` before the next
step.

<a id="s3b-step7"></a>**7.** Gate before the next node: P1, P2 and P6 on every node; table counts at `ALL` (and, with
several data centers, at `LOCAL_QUORUM` through a node of each data center), all equal; monitoring green, with only this
node briefly unavailable. Wait at least one minute before the next node.

<a id="s3b-auth-start"></a>**Starting an upgraded node while other replicas are down.** Its check of DSE 5.1's access
controls reads only its own replica of `system_auth.role_permissions` and the schema, once, before it joins: it does
not wait for other nodes. Logins read roles and permissions at `auth_read_consistency_level` (`LOCAL_QUORUM` by
default), so with DSE 5.1's default of one replica of `system_auth` the logins of the roles a down node holds fail
(section 1 item 7).

<a id="s3b-hints"></a>**Hints during the mixed phase.** A DSE 5.1 node keeps the hints it stores for an upgraded node
until its own upgrade, when HCD 2.0 delivers them (DSE 5.1 offers hints only to a node that gossips its own schema
version, which an upgraded node does not). So an upgraded node that missed writes while it was down (its upgrade, a
restart) can miss them for the rest of the upgrade, which a read at `ONE` shows: where stale reads matter, read at
`LOCAL_QUORUM` or above during the upgrade. A hint older than the smallest `gc_grace_seconds` of its tables is dropped
at its delivery: the deadline of section 1 item 6 keeps the hints of the tables that take deletes live (if it is missed,
stop and report to the upgrade owner); the hints of tables with a shorter `gc_grace_seconds` expire earlier, and the
upgraded replicas get those writes only from F3. The hints an upgraded node writes are files of version 1, which DSE 5.1
reads; a hint they cannot hold (a deletion or expiration time after 2038, or a hint larger than the hints buffer takes)
is not stored, counted in `nodetool compatstatus` (as `hint DSE 5.1 cannot read` or `hint larger than the hints buffer
takes`) and logged at WARN, at most once a minute for each reason: `DSE 5.1 compatibility mode: a hint for <host ids> of
<tables> was not stored: <reason>; repair the tables`. The write reaches those nodes only by a repair: F3 covers it. In
practice only a hint too large is refused: the coordinator caps or refuses a TTL past 2038, and a hint is too large
when, serialized for DSE 5.1, it is above the larger of `max_mutation_size` and 16 MiB, less a few bytes, so a mutation
near that size. A write at consistency `ANY` whose only hint is refused this way is not acknowledged: the client sees a
write timeout. So a write timeout at `ANY` during the upgrade can mean a refused hint: look for that WARN in the
coordinator's `system.log`. A hint an upgraded node receives to store again (one re-addressed after a topology change,
or handed over by a decommissioning node) and refuses this way is answered with a failure: the sender keeps it and sends
its page again at every dispatch cycle until the hint expires, so the later hints of that file wait and the other hints
of the page are stored again on the upgraded node at each attempt; a decommission that hands such a hint over fails with
`Failed to transfer all hints`. Only a node outside the mode can hold such a hint, and no topology change is allowed
during the upgrade. A replayed batch with such a hint writes no hint: it stays in the batchlog and is replayed again
once a replica it missed is up or has left the ring, until its mutations reach their replicas or it expires, with the
WARN (at most once a minute) `DSE 5.1 compatibility mode: batch <id> is kept in the batchlog and replayed again until
its mutations reach their replicas or it expires: a replica was not reached and no hint of the batch is written, as one
of them would not be stored: <reason>`. A kept batch that reaches the end of the smallest `gc_grace_seconds` of its
tables first is removed, not counted as replayed, with the WARN (one for each such batch) `DSE 5.1 compatibility mode:
batch <id> kept in the batchlog is removed at the end of its gc grace before its mutations reached <replicas>; repair
the tables <tables>`. After a restart of the node a kept batch is replayed once; one that expires before is removed
without that WARN.

<a id="s3b-tools"></a>**Offline sstable tools** on an upgraded node (`sstableupgrade`, `sstabledump`, `sstablemetadata`,
…): run them with HCD 2.0's `conf/cassandra.yaml` of the DSE 5.1 mode (they follow its `storage_compatibility_mode`), so
that what they write is `me` with DSE 5.1's transaction logs; a client that reads no `cassandra.yaml`
(`CQLSSTableWriter`) writes `me` only with `-Dcassandra.client.storage_compatibility_mode=DSE_5_1`, and then computes an
expiration as an upgraded node does: by default it refuses a TTL that expires after 2038-01-19T03:14:06+00:00 (`Request
on table <keyspace>.<table> with [default ]ttl of <n> seconds exceeds maximum supported expiration date of
2038-01-19T03:14:06+00:00. …`), and caps it at that date with `-Dcassandra.expiration_date_overflow_policy=CAP` (or
`CAP_NOWARN`). The tools and the property follow every mode: after the switch to `UPGRADING` and to `NONE`, run the
tools with the node's `cassandra.yaml` and set the property to the node's mode. Do not run `sstablescrub` or
`sstablesplit` on `oa` data (big sstables of a node run outside the mode) in the mode: they rewrite a deletion or
expiration time after 2038 without a failure, and DSE 5.1 cannot read it after a rollback (section 4, "Every sstable
at `me` first"). No `sstableloader` into the cluster during the upgrade: an upgraded node refuses a bulk load while the
upgrade is in progress (appendix A.5); load data only after the switch to `UPGRADING`, and data with expiration or
deletion times past 2038 only once every node runs `NONE` (section 5). During the upgrade no stream reaches a node in
the mode: the guards of an upgraded node refuse the streaming operations, section 1 item 5 forbids them on DSE 5.1
nodes, and a node lost for good is assassinated, which streams nothing (section 6). The mode refuses no deletion or
expiration time past 2038 in a stream or in an `oa` sstable rewritten at `me`; such a time comes only from data written
outside the mode, and matters for a rollback (section 4, "Every sstable at `me` first"). Nodes in the mode and nodes
without it run together only during the switch to `UPGRADING`, which streams nothing between them (no repair and no
topology change until every node runs `UPGRADING`, F3).

## <a id="s4"></a>4. Rolling a node back to DSE 5.1

<a id="s4-time"></a>**Time limit.** The node is down from its drain (step 3) until DSE 5.1 starts: keep that under the
hint window of the other nodes (3 hours by default). A single-node cluster rolls back the same way, keeping its data: in
place with its Paxos state, from the snapshot without a way to protect its open Paxos rounds (step 4). Prepare the steps
(the tool, the files and, for the rollback from the snapshot, another node for the Paxos reads) before step 1. A node
refused at its start (appendix A) does not run: see "A node refused at its start" below.

<a id="s4-me"></a>**Every sstable at `me` first.** A node in the DSE 5.1 mode starts on big sstables up to `oa`, which
DSE 5.1 does not read (written by a tool run without the mode). Before the rollback of a node, run `nodetool
upgradesstables` on that node, still in the mode (allowed there): it rewrites them at `me`. The other upgraded nodes
need it only when they are rolled back in turn. A deletion or expiration time past 2038 in such an sstable (data written
outside the mode) is rewritten without a refusal, as in a stream received in the mode: HCD 2.0 reads the cell times back
unchanged, but the partition deletion and statistics times are capped at 2038, and DSE 5.1, which holds these times in
32 bits, does not read the cell times past 2038 as written. Nothing detects such cells: if data was written outside the
mode with a TTL or deletion time past 2038, those cells are wrong on the node after its rollback; report it to the
upgrade owner before the rollback. Then, on the node to roll back, the check of P4 prints nothing; the rollback check,
in place or from the snapshot, blocks on any other sstable (`SSTABLE_FORMAT`).

<a id="s4-ways"></a>**Two ways back.** The *rollback in place* is the way back: DSE 5.1 starts on the files HCD 2.0 left
in the DSE 5.1 mode, and nothing is restored. DSE 5.1 reads the `me` sstables, its tables of `system` (`system.paxos`
included: no Paxos read is needed) and `system_schema` as the node left them, and delivers the hints files of version 1
to the DSE 5.1 nodes; HCD 2.0's commit log segments (`CommitLog-7-*.log`), which DSE 5.1 does not read, are removed, so
the node must be drained first, and so are the files of HCD 2.0's own tables of `system` and `system_schema`. The
snapshot of section 3b step 1 is not used. The *rollback from the snapshot*, steps 0 to 6 below, restores the `system`
and `system_schema` tables from that snapshot; it is the fallback, taken only when:
* the check of the rollback in place (step 2 there) blocks on the sstables, the definitions or the indexes of
  `system_schema` and `system`, on `system.local` or on `system.paxos` (`SSTABLE_HEADER`, `SCHEMA_DEFINITIONS`,
  `SAI_INDEXES`, `RELEASE_VERSION`, `PAXOS_WITHOUT_TTL`, or `SCHEMA_UNREADABLE`, `LOCAL_UNREADABLE` or
  `PAXOS_UNREADABLE` that stays), which the restore replaces;
* DSE 5.1 does not start in place, or logs any ERROR at its start ("After a start in place that failed" below);
* or a schema change was made with `allow_ddl` during the upgrade, which the check in place does not always detect
  (section 0);
* or HCD 2.0's `cassandra.yaml` sets `local_system_data_file_directory` (section 3b step 3 says to leave it unset): HCD
  2.0 moved the tables of `system` and `system_schema` there, which DSE 5.1 does not read (step 4 copies them back);
* or the upgrade owner decides so.

Neither way removes what HCD 2.0 wrote outside the mode in the other keyspaces: the check of both stops on it
(`SSTABLE_FORMAT`, "Every sstable at `me` first"). Once DSE 5.1 has started in place, HCD 2.0 does not start again on
the node (the drop-in `rolled-back.conf` of step 3 there): the only way on from a start that failed is the rollback from
the snapshot.

<a id="s4-inplace"></a>**The rollback in place.**
1. <a id="s4-ip1"></a>Steps 0 to 3 below: the batches, `nodetool disablebinary` and the wait of 15 s, the hints for
   upgraded nodes, the drain and the stop. After a schema change made with `allow_ddl` during the upgrade (section 0),
   or when HCD 2.0's `cassandra.yaml` sets `local_system_data_file_directory`, go on with the rollback from the snapshot
   from its step 4 instead.
2. <a id="s4-ip2"></a>With HCD 2.0 stopped after a successful drain (for a node refused at its start, DSE 5.1's drain of
   section 3b step 2) and DSE 5.1 not started, the check of the rollback in place, from `<hcd>`, as root or as DSE's OS
   user, with a Java version HCD 2.0 supports, as for any HCD 2.0 tool (section 1 item 0; a run that printed no
   `Result:` line does not count, whatever its exit):
   ```
   <hcd>/tools/bin/dsepreflight --rollback-check --in-place --json /tmp/rollback-check-$(hostname).json
   ```
   Its output is titled `DSE 5.1 rollback check of this node, in place`. It takes the options of `--rollback-check` of
   step 4 but `--snapshot`, which it refuses, and works as the `--rollback-check` of step 4 says, its exits, its
   findings and their remedies the same, with these differences. No snapshot is checked or kept (no `SNAPSHOT`,
   `SNAPSHOT_MISSING` or `SNAPSHOT_AMBIGUOUS`). `PENDING_BATCHES` reads `batches in system.batches, which the drain does
   not replay: <n>`, and `COMMITLOG_UNFLUSHED` `commit log segments holding mutations the rollback would lose (count),
   so the node was not drained after they were written: <list>`, with the remedies of step 4. It checks each sstable of
   DSE 5.1's tables of `system` and `system_schema` against the definition of its table in the node's
   `system_schema.columns`, and the indexes of `system_schema.indexes`: on `SSTABLE_HEADER` (`sstables of system and
   system_schema whose serialization header DSE 5.1's definition of their table does not match: <keyspace>.<table>
   <file> (<what differs>), …`; a table created or altered in the mode with `allow_ddl` leaves such an sstable of
   `system_schema.tables`), `SCHEMA_DEFINITIONS` (`system_schema defines tables of system and system_schema DSE 5.1
   does not have, so its definitions of these keyspaces were written by this software: <list>`) or `SAI_INDEXES` (`SAI
   indexes in system_schema.indexes, whose class DSE 5.1 does not have: <list>`), take the rollback from the snapshot
   from its step 4 (steps 0 to 3 are done); on `SCHEMA_UNREADABLE` (`cannot read system_schema.columns of the data
   directories: <error>`, or `system_schema.indexes`) or `OWN_TABLES_UNREADABLE` (`cannot list the directories of this
   software's own tables, whose files the rollback removes: <list>`), run the check again as root or as DSE's OS user;
   if `SCHEMA_UNREADABLE` stays, take the rollback from the snapshot from its step 4, and if `OWN_TABLES_UNREADABLE`
   stays, stop and report it to the upgrade owner. It also reads `system.local` and `system.paxos`: on `RELEASE_VERSION`
   (`system.local records the release version <version>, which DSE 5.1 cannot parse at its start`) or
   `PAXOS_WITHOUT_TTL` (`system.paxos holds cells written without a TTL, which DSE 5.1 never purges`, after a run of
   the node with `paxos_state_purging` other than `legacy`), take the rollback from the snapshot from its step 4; on
   `LOCAL_UNREADABLE` or `PAXOS_UNREADABLE` (`cannot read system.local of the data directories: <error>`, the same for
   `system.paxos`), as for `SCHEMA_UNREADABLE`; on `NODE_DATA_MISSING` (`no row of system.local in <directories>, so
   they do not hold this node's data`, or the same for the definitions of `system_schema.columns`), the data directories
   are not those of the node: run the check again with `--data-dir` for each data directory of HCD 2.0's
   `cassandra.yaml`, and if it stays, stop and report it to the upgrade owner. Never start DSE 5.1 while a blocking
   finding remains (the one exception: `MARKER_NOT_FOUND`, as step 4 says).
3. <a id="s4-ip3"></a>Remove every path the check's `ROLLBACK_REMOVES` note lists (in place it lists every path, as
   `inputs.to_remove` of its JSON report does): HCD 2.0's commit log segments (`CommitLog-7-*.log`), its saved caches
   (`saved_caches/*`), and the files of HCD 2.0's own tables of `system` and `system_schema`, those DSE 5.1 does not
   have (`peers_v2`, `_paxos_repair_state` and the others; their directories, snapshots and backups stay): DSE 5.1 does
   not load them, and a later upgrade of the node would take them as they are, though DSE 5.1 changes its own tables
   meanwhile (its peers, its Paxos proposals). Keep everything else (its `ROLLBACK_KEEPS` note lists part of it):
   `<metadata_directory>/dse-upgrade-in-progress` and `dse51-resource-index-fill-owed` (as step 6 says), the hints files
   of version 1 with their `.crc32` and `-Statistics.hints` companions, DSE 5.1's own commit log segments
   (`CommitLog-6-*.log`), which DSE 5.1 replays, the `me` sstables, and DSE 5.1's tables of `system` and
   `system_schema` as they are; the `SAI+` component files as step 6 says. Then the drop-in `rolled-back.conf`, DSE's
   configuration, the start of DSE 5.1 and the checks after it as the paragraph after the list of step 6 says, without
   `/tmp/paxos-reads-after-start.cql` (in place there are no Paxos reads).
4. <a id="s4-ip4"></a><a id="s4-logs"></a>What to expect in the logs at the start of DSE 5.1: the INFO `Detected version
   upgrade from <version> to 3.11.3.<build>, snapshotting system keyspace`, where `<version>` is the `release_version`
   HCD 2.0 recorded in `system.local`, with which DSE 5.1 takes a snapshot of the `system` tables, tagged
   `<timestamp>-upgrade-<version>-3.11.3.<build>` (`nodetool clearsnapshot -t <tag>` removes it once it is no longer
   wanted); the WARN `Could not retrieve last known DSE version from system.local.`, after which DSE 5.1 goes on with
   its start. The node can be upgraded again later with section 3: its marker stays, and its section 3b step 1 takes a
   new `pre-hcd-*` snapshot, so remove the one of this upgrade first (`nodetool clearsnapshot -t pre-hcd-<UTC
   timestamp>`).

<a id="s4-failed"></a>**After a start in place that failed.** DSE 5.1 does not start in place, or logs any ERROR at its
start, up to its line `Starting listening for CQL clients` (`Not starting native transport as requested` when it does
not start the client port). HCD 2.0 stays stopped and disabled (the drop-in `rolled-back.conf` of step 3 of the rollback
in place). If DSE 5.1 still runs, run on it `nodetool replaybatchlog` and, with cqlsh, `PAGING OFF;` then the `SELECT`
of step 0 below (the other texts of step 0 are HCD 2.0's), then stop it as "Stopping a node" says: the restore replaces
`system.batches`, so a batch DSE 5.1 still kept at its stop is lost, with the atomicity of its writes. Keep the node's
files as they are, the `pre-hcd-*` snapshot of section 3b step 1 and DSE 5.1's logs, and report to the upgrade owner.
With the upgrade owner's go-ahead, take the rollback from the snapshot from step 4, with these differences. Steps 0 to 3
do not apply. Step 4's `--paxos-rollback` run prints `Precondition, not verified by the tool: HCD 2.0 stopped after a
successful drain, DSE not started`; here it compares with the snapshot the `system.paxos` sstables HCD 2.0 and DSE 5.1
left, and its reads are run as written. What DSE 5.1 took since its start in place is in its sstables, which stay in the
other keyspaces (the restore moves those of `system` and `system_schema` into the quarantine), and, for what it did not
flush, in its own commit log segments (`CommitLog-6-*.log`), which step 4's `--rollback-check` keeps (`ROLLBACK_KEEPS`)
and DSE 5.1 replays at its next start over the restored tables. A finding of that check whose remedy starts HCD 2.0 has
no remedy here: stop and report it. Then steps 5 and 6 as written; the restore replaces `system.local`, its release
version included.

<a id="s4-snapshot"></a>**The rollback from the snapshot.** Steps 0 to 6; steps 0 to 3 are also those of the rollback in
place.

<a id="s4-step0"></a>**0.** Before closing the client port, with cqlsh on this node: `PAGING OFF;` then `SELECT id,
toTimestamp(id), version FROM system.batches;` shows no row older than about two minutes (else `nodetool
replaybatchlog`, and check again): the restore replaces `system.batches`, and in place the batches are replayed by HCD
2.0 before the rollback. `nodetool replaybatchlog` fails while a batch is kept for its version (ERROR `Batch <id> of
system.batches was written by another version of the software, …`), or at a batch that cannot be decoded (`Batch <id> of
system.batches (messaging version <v>) cannot be decoded; …`), and names it; such a batch stays: save it and report it
to the upgrade owner ([RUNBOOK-DSE6.md section 6](RUNBOOK-DSE6.md#s6-batch)), and delete it only once its writes are
found on their replicas or the upgrade owner accepts their loss; until then the rollback check, in place or from the
snapshot, blocks (`PENDING_BATCHES`). A repair (F3, or on DSE 5.1 once no node runs HCD 2.0) restores only the writes
that reached at least one replica.

<a id="s4-step1"></a>**1.** `nodetool disablebinary`, then wait 15 s.

<a id="s4-step2"></a>**2.** The hints for upgraded nodes: DSE 5.1 does not deliver them after the rollback. Repeat every
10 s, for up to 10 minutes, until `ls <hints_dir>` lists no hints file whose name starts with the host id of an upgraded
node (from `nodetool status`), as in section 3b step 0. `nodetool listpendinghints` is not enough: it omits a file still
open, for a target that is down or while the dispatch is paused (`nodetool resumehandoff` resumes it). With such a
target down, go on: the rollback check warns `HINTS_FOR_HCD`, and those hints wait for that node's own rollback or this
node's next upgrade, or are removed and their tables repaired; a hint that waits past the smallest `gc_grace_seconds` of
its tables is dropped at its delivery, so repair those tables then. The hints for DSE 5.1 nodes stay: DSE 5.1 delivers
them.

<a id="s4-step3"></a>**3.** `nodetool drain`, check that it succeeded (exit 0 and `DRAINED`), then
`systemctl stop hcd && systemctl disable hcd`. The time limit runs from the stop. The drop-in that keeps HCD 2.0 from
starting comes once the check passes (step 6, or step 3 of the rollback in place): its remedies may need HCD 2.0
started again.

<a id="s4-step4"></a>**4.** With HCD 2.0 stopped after a successful drain, `system` and `system_schema` not restored yet
and DSE 5.1 not started (when HCD 2.0's `cassandra.yaml` sets `local_system_data_file_directory`, after the first block
of [RUNBOOK-DSE6.md section 4 step 5](RUNBOOK-DSE6.md#s4-step5) (the copy from `local_system_data_file_directory`) and
its undo, as written there; not the rest of that step: the check looks for the snapshot in DSE 5.1's data directories),
run the two rollback modes of the tool, from `<hcd>`, as root or as DSE's OS user, with a Java version HCD 2.0 supports,
as for any HCD 2.0 tool (section 1 item 0; a run that printed no `Result:` line does not count, whatever its exit):
   ```
   <hcd>/tools/bin/dsepreflight --paxos-rollback --snapshot <tag> --cql /tmp/paxos-reads.cql \
       --json /tmp/paxos-$(hostname).json
   <hcd>/tools/bin/dsepreflight --rollback-check --snapshot <tag> \
       --json /tmp/rollback-check-$(hostname).json
   ```
   Both take the same `<tag>`, the one of the snapshot of section 3b step 1 (`pre-hcd-<UTC timestamp>`), which the
   restore of step 6 takes. Use the reads only from a `--paxos-rollback` run that exited 0, or 1 with only entries
   accepted as [PREFLIGHT.md](PREFLIGHT.md) section 5 says, and whose `Snapshot: <tag>` line names that tag: an exit 2
   can leave the files of an earlier run, or a part of this run's. Whenever a remedy below starts HCD 2.0 again, run
   both again after its next drain and stop: the Paxos files list the rounds of the earlier stop.
   * `--paxos-rollback` lists the node's open Paxos rounds and the partitions whose commit the snapshot lacks, and
     writes their serial reads to `/tmp/paxos-reads.cql`, `/tmp/paxos-reads-local-serial.cql` and
     `/tmp/paxos-reads-after-start.cql`, as [RUNBOOK-DSE6.md section 4 steps 5 and 6](RUNBOOK-DSE6.md#s4-step5) say, its
     options, its replication rules and its exits the same, but for `EverywhereStrategy` at `LOCAL_SERIAL`: the
     `LOCAL_QUORUM` of DSE 5.1, like HCD 2.0's, counts every replica of the keyspace, so where that quorum is not up in
     this data center without this node the read runs through this node once DSE 5.1 runs on it where this data center
     has an even number of replicas, and at least that quorum; otherwise the round cannot be protected (`…: the round
     cannot be protected`, `…, and <r> exist: no serial read can succeed`, [PREFLIGHT.md](PREFLIGHT.md) section 5):
     accept that its Paxos state is lost at the rollback, or do not roll back. On this node it reads the data centers,
     and the nodes that cap the replication factor, from the system tables of the `pre-hcd-<timestamp>` snapshot. It
     runs after the drain and before the restore: a run after a complete restore of `system` exits 2 with `no system
     sstable of the data directories [<dirs>] lies outside the snapshot <tag>`; undo the restore, then run it again. A
     partial (interrupted) restore is not detected: undo it before the run. Run the reads of the first two files through
     another node (step 5), and those of the after-start file through this node once DSE 5.1 runs on it (step 6). On a
     single-node cluster, or for a keyspace with one replica, the open rounds cannot be protected (the report says so,
     and keeps exit 1): the Paxos state of the upgrade of those partitions is lost at the rollback, and an open proposal
     of the snapshot can replay over newer data; accept that, or do not roll back. The remedy of each problem it reports
     is in [PREFLIGHT.md](PREFLIGHT.md) section 7.
   * `--rollback-check` exits 0 when DSE 5.1 can start on the files left without losing what they hold (warnings
     allowed), 1 on a blocking finding, 2 on a usage or inspection error. It reads DSE's `cassandra.yaml`; pass
     `--commitlog-dir`, `--hints-dir`, `--metadata-dir` or `--saved-caches-dir` when HCD 2.0's `cassandra.yaml` sets
     other directories than DSE's, and `--snapshot <tag>` (without it the check takes the only `pre-hcd-*` snapshot, as
     `--paxos-rollback` does). Its `ROLLBACK_REMOVES` and `ROLLBACK_KEEPS` notes list what the rollback removes and what
     it keeps. The findings carry no remedy: resolve every blocking finding as [PREFLIGHT.md](PREFLIGHT.md) section 7
     says for its code; never start DSE 5.1 while one remains (the one exception: `MARKER_NOT_FOUND`, below). The
     findings to expect: `TRANSACTION_LOG` or `COMMITLOG_UNFLUSHED` (the node was not drained cleanly: `systemctl start
     hcd`, then repeat from step 1); `SSTABLE_FORMAT` (see "Every sstable at `me` first") and `SSTABLE_WITHOUT_TOC`
     (`systemctl start hcd`, `nodetool upgradesstables -a <keyspace> <table>` for each table named, then repeat from
     step 1); `HINTS_VERSION`, `HINTS_DAMAGED` and `HINTS_UNVERIFIED` block, `HINTS_TRUNCATED`, `HINTS_FOR_HCD` and
     `HINTS_FOR_UNKNOWN_TARGET` warn; `SNAPSHOT_MISSING` or `SNAPSHOT_AMBIGUOUS` (`--snapshot`); `PENDING_BATCHES`
     (`batches in system.batches, which the drain does not replay and the restore replaces: <n>`: `systemctl start hcd`,
     then repeat from step 0, which replays them; a batch the node keeps for a replica it could not reach (its log shows
     `DSE 5.1 compatibility mode: batch <id> is kept in the batchlog and replayed again …`) stays until that replica is
     up again or has left the ring: report it to the upgrade owner; one the node cannot decode, as step 0 says);
     `BATCHES_UNREADABLE` (`cannot read system.batches of the data directories: <error>`: report to the upgrade owner);
     `COMMITLOG_DIRECTORY_MISSING` or `HINTS_DIRECTORY_MISSING` (`no commit log directory at <dir>`, `no hints directory
     at <dir>`: pass `--commitlog-dir` and `--hints-dir` with the directories of HCD 2.0's `cassandra.yaml` when it sets
     other ones than DSE's); `SAI_FILES` warns; `MARKER_NOT_FOUND` (`no dse-upgrade-in-progress in the metadata
     directory <dir>`, or `the metadata directory <dir> does not exist`): pass `--metadata-dir` with the
     `metadata_directory` of HCD 2.0's `cassandra.yaml` (the directory of the path a line `Wrote the DSE 5.1 upgrade
     marker <path>` of HCD 2.0's logs since the drain of section 3b step 2 names). If it is that directory: when those
     logs show `Unable to write the DSE 5.1 upgrade marker` or `Failed to run startup check post-action on`, create the
     marker by hand there (`dse-upgrade-in-progress`, with the line `DSE 5.1 upgrade in progress`, owned by HCD 2.0's
     user) and check again; it may remain, alone among the blocking findings, only when those logs show the start of HCD
     2.0 refused (the ERROR that ended it, "A node refused at its start", below) and none of those lines, nor `Wrote the
     DSE 5.1 upgrade marker`, before it; otherwise stop and report. Any other blocking code (an unreadable input,
     directory or file): fix the option or the permission it names and run the check again; if it stays, stop and
     report.

<a id="s4-step5"></a>**5.** Run the reads of `/tmp/paxos-reads.cql` and `/tmp/paxos-reads-local-serial.cql` through
another node, as [RUNBOOK-DSE6.md section 4 step 6](RUNBOOK-DSE6.md#s4-step6) says for these two files, until every read
has succeeded; do not start DSE 5.1 before. `/tmp/paxos-reads-after-start.cql` runs in step 6, once DSE 5.1 runs.

<a id="s4-restore"></a>**6. Restore and start DSE 5.1.** Restore the `system` and `system_schema` tables of each data
directory from the snapshot the rollback check verified, table by table, with the block of [RUNBOOK-DSE6.md, "Then
restore and start DSE"](RUNBOOK-DSE6.md#s4-restore), its checks and its undo, as written there, the copy from
`local_system_data_file_directory` done before step 4 (`<DSE's OS user>` `cassandra` for a package install); the rest of
that paragraph there is DSE 6's, and the list and the paragraph below take its place. Set `snap` to the tag of the
check's `SNAPSHOT` line (`the restore of system and system_schema takes the snapshot <tag>`), the `<tag>` of step 4 and
of the Paxos report's `Snapshot:` line. If the block stops with `STOP: the newest snapshot is '<other tag>'`, do not
change `snap`: stop and report (the block restores only the newest snapshot, and a snapshot the check did not verify may
lack tables, which the restore would leave empty, `system.local` among them). Then, as the rollback check's report lists
them:
   * remove the commit log segments HCD 2.0 left (`CommitLog-7-*.log`): the `me` sstables carry the node's commit log
     intervals, and DSE 5.1 does not read version 7;
   * keep DSE 5.1's own commit log segments (`CommitLog-6-*.log`): DSE 5.1 replays them;
   * remove the saved caches (`saved_caches/*`);
   * keep `<metadata_directory>/dse-upgrade-in-progress` (while it exists HCD 2.0 refuses to start on the node outside
     the DSE modes) and `dse51-resource-index-fill-owed`; DSE 5.1 reads neither;
   * keep the hints files of version 1 with their `.crc32` and `-Statistics.hints` companions: DSE 5.1 delivers those
     for DSE 5.1 nodes;
   * the `SAI+` component files the check lists (none is expected: the mode refuses an SAI index unless started with
     `allow_ddl`): remove them or leave them for DSE 5.1 to ignore;
   * keep the `me` sstables.

Create the drop-in `rolled-back.conf` of [RUNBOOK-DSE6.md section 4 step 4](RUNBOOK-DSE6.md#s4-step4) (HCD 2.0 must not
start again on this node), `systemctl daemon-reload`; `systemctl show -p RefuseManualStart hcd` must print
`RefuseManualStart=yes` (never check by starting it). Restore DSE's configuration, remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, `systemctl daemon-reload && systemctl enable dse`, check that DSE
runs with its Java 8, and start DSE 5.1. With several data centers, finish this node's data center before any other
(section 3). Then run `/tmp/paxos-reads-after-start.cql` through this node, as [RUNBOOK-DSE6.md section
4](RUNBOOK-DSE6.md#s4-after-start) says, before another replica of its keyspaces is rolled back. Then check P1 and P2,
table counts at `ALL`, serial reads of a few LWT partitions through every node, and no ERROR in its `system.log` (report
every ERROR). The node can be upgraded again later with section 3 (a new snapshot): remove the `pre-hcd-*` snapshot of
this upgrade first, as step 4 of the rollback in place says.

<a id="s4-refused"></a>**A node refused at its start.** HCD 2.0 exits at a refusal of appendix A, so steps 0 to 3 do not
apply: the last drain is DSE 5.1's of section 3b step 2. Fix the cause where appendix A says it can be fixed with the
node upgraded, and start it again. To roll it back instead: `systemctl disable hcd`, then the rollback in place from
its step 2 (if the refusal came before HCD 2.0 wrote its upgrade marker, the check reports `MARKER_NOT_FOUND`, which may
remain only as step 4 says), or, when that check sends the node to the fallback or HCD 2.0's `cassandra.yaml` sets
`local_system_data_file_directory` (HCD 2.0 moves the tables there before it refuses, except at a refusal of A.1 other
than those of the upgrade marker and of the gossiped DSE version, which comes first: then it moved nothing and the node
rolls back in place), the rollback from the snapshot from step 4: a node refused at a schema, compression or
access-control check (A.3, A.4) goes back either way, the `CommitLog-7-*.log` segments of its start removed, whose
writes to the local system tables the rollback check does not count (the restore replaces those tables, or DSE 5.1 does
not have them; in place they stay as the last flush left them). When the check reports `COMMITLOG_UNFLUSHED` (`commit
log segments holding mutations the rollback would lose (count), …` in place, `… the restore does not replace (count), …`
from the snapshot, then `so the node was not drained after they were written: <list>`) or `TRANSACTION_LOG` for such a
node, it needs a start that succeeds and a drain: remove the cause first where the mixed phase allows it, then start it
and go on from step 0. If no start can succeed (a refusal appendix A gives no remedy for in the mode), stop and report:
the way back is the upgrade owner's decision.

<a id="s4-wayback"></a>**A failure after the drain, before HCD 2.0's first start.** If a step of section 3b fails after
the drain and HCD 2.0 has not started on the node since it, DSE 5.1 can start again on its own files. First, if DSE 5.1
still runs, `systemctl stop dse`, and write nothing onto the node yet. HCD 2.0 has not started when all of these hold,
as [RUNBOOK-DSE6.md section 3b, way back 2](RUNBOOK-DSE6.md#s3b-wayback) says: as root, `TZ=UTC journalctl -u hcd
--since "<drain time>"` shows no `Started` line for the unit; no `system.log` of HCD 2.0 (`CASSANDRA_LOG_DIR`,
`<hcd>/logs`) has a line dated after the drain; `<metadata_directory>/dse-upgrade-in-progress` is absent, empty, holds
only the line `DSE 5.1 upgrade in progress` (made by hand, appendix A.2), or says `since <timestamp>` earlier than the
drain (a node rolled back before keeps its marker). Otherwise this is a rollback (above). If this node never ran HCD 2.0
before this attempt, remove the marker if it is empty or holds only `DSE 5.1 upgrade in progress`; otherwise keep it.
Then: if `/etc/systemd/system/hcd.service` exists, put the drop-in `rolled-back.conf` of [RUNBOOK-DSE6.md section 4 step
4](RUNBOOK-DSE6.md#s4-step4) in place and run `systemctl disable hcd`; remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf`; `systemctl daemon-reload`; `systemctl show -p RefuseManualStart
dse` must print `RefuseManualStart=no` and, if HCD 2.0's unit exists, `systemctl is-enabled hcd` must answer `disabled`
and `systemctl show -p RefuseManualStart hcd` `RefuseManualStart=yes` (never check by starting it); check DSE's Java 8;
`systemctl enable dse` and `systemctl start dse`; wait until every node shows this node `UN` and its client port is open
(`nodetool statusbinary`; `nodetool enablebinary` if it is not running); remove the snapshot of section 3b step 1
(`nodetool clearsnapshot -t pre-hcd-<UTC timestamp>`); report to the upgrade owner, saying if the node was down longer
than the time limit of this section.

## <a id="s5"></a>5. After the last node: the switch to `UPGRADING`

`storage_compatibility_mode` is read only when a node starts: it cannot be changed on a running node, so the switch to
`UPGRADING` is a rolling restart that sets `storage_compatibility_mode: UPGRADING`. The upgrade marker, which keeps a
node from starting outside the DSE modes, is deleted by hand while the node is stopped, before its start in `UPGRADING`
(F2), which the marker would refuse. A node's point of no return is its first start in `UPGRADING`: it writes commit log
segments of version 110, which a start in the DSE 5.1 mode refuses (appendix A.2), so it cannot be rolled back. Later,
one more rolling restart sets `NONE` (below).

- <a id="s5-f1"></a>F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 on
  every node and one schema version; on every node `nodetool compatstatus` shows `DSE peers                    : 0`;
  `find <data_dir> -name '*_txn_*.log'` prints nothing on every node; monitoring green. An upgraded node that starts
  with no DSE 5.1 node left logs the WARN `No DSE peers found: once every node runs this software, delete the DSE
  upgrade marker <path> and restart the node with storage_compatibility_mode UPGRADING`: the last node upgraded logs it,
  the cue for this section.
- <a id="s5-f2"></a>F2. One node at a time (with several data centers, one data center after the other): in
  `conf/cassandra.yaml` set `storage_compatibility_mode: UPGRADING` and `stream_entire_sstables: false` ("During this
  rolling restart" below; keep `sstable: selected_format: big`); `nodetool disablebinary`, wait 15 s; `nodetool drain`,
  check it (exit 0 and `DRAINED`); `systemctl stop hcd`. If the drain fails: set `storage_compatibility_mode` back to
  `DSE_5_1`, delete nothing, start the node, wait for `UN`, report, then F2 again (the node has not started outside the
  mode). Then `find <data directories> -name '*_txn_*.log'` must print nothing; if it prints a log, set `DSE_5_1` back
  and start the node (the DSE 5.1 mode completes the logs it wrote), then F2 again from the drain. Then delete
  `<metadata_directory>/dse-upgrade-in-progress` (keep `dse51-resource-index-fill-owed`: F4 needs it); `systemctl start
  hcd`. `nodetool compatstatus` must say `Storage compatibility mode   : UPGRADING`, every node `UN`, table counts at
  `ALL` equal as at section 3b step 7, monitoring green. When the release of the node has a build suffix after its
  numbers (`nodetool version` shows it), the start logs `Detected version upgrade from <numbers> to <release>,
  snapshotting system keyspaces`, as the DSE 5.1 mode records only the numbers of the release, and takes the snapshot
  `<timestamp>-upgrade-<numbers>-<release>` of `system` and `system_schema`: remove it with `nodetool clearsnapshot -t
  <tag>` once the node is in `NONE`. A release of numbers only logs no upgrade and takes no snapshot. From now on the
  node writes big `oa` sstables (the `me` sstables already on disk stay until compacted or rewritten), commit log
  segments of version 110 and hints files of the current version, and no rollback is possible; the first start adds to
  the replicated system keyspaces the tables DSE 5.1 lacks, as [RUNBOOK-DSE6.md F2](RUNBOOK-DSE6.md#s5-f2) lists them. A
  counter write whose counter leader has just started in `UPGRADING` can fail with `UnavailableException` at `QUORUM`: a
  client retry covers it. If the start fails: look the text up in appendix A, fix the cause and start the node again in
  `UPGRADING`; never set `DSE_5_1` back (the files the start wrote are refused in the DSE 5.1 mode).

  **During this rolling restart.** Set `stream_entire_sstables: false` in `cassandra.yaml` on each node as it leaves
  `DSE_5_1`, while other nodes are still in `DSE_5_1`; set it back (or remove it) once no node runs `DSE_5_1`, for
  example at the switch to `NONE`. A node in `DSE_5_1` refuses a stream of a whole sstable DSE 5.1 does not read, which
  fails the operation that sent it (none is expected before F3); it sends none itself. Streams of parts of sstables need
  nothing: a node in `DSE_5_1` writes what it receives as big sstables at `me`, which DSE 5.1 reads, whatever the
  sending node wrote. A fully qualified statement prepared on a session with a keyspace gets another ID on the nodes
  already in `UPGRADING` than on those still in `DSE_5_1`, so a driver that prepares it again on a node of the other
  kind can fail a request with a prepared statement ID mismatch until every node runs `UPGRADING` (appendix C).
- <a id="s5-f3"></a>F3. Every node in `UPGRADING`: `nodetool repair -full -pr`, then
  `nodetool repair -full -pr system_distributed`, on each node in turn (with several data centers, one data center after
  the other). Mandatory, within the deadline of section 1 item 6. Until the `me` sstables of a node are rewritten
  (`nodetool upgradesstables`), they cannot be marked pending repair: run full repairs only, never an incremental one.
- **`nodetool upgradesstables`.** Not required: HCD 2.0 reads `me`. It rewrites a node's `me` sstables at `oa`, after
  which incremental repair can be used; run it after F3 (not during it: both read and write every sstable), on one node
  at a time.
- <a id="s5-f4"></a>F4. The reverse index of the permissions: nothing to run, and no `DROP` of a table, keyspace,
  function or role until every node has filled it and F3 has run, as [RUNBOOK-DSE6.md F4](RUNBOOK-DSE6.md#s5-f4) says.
  The first start in `UPGRADING` adds the table `system_auth.resource_role_permissons_index` that DSE 5.1 lacks, empty.
  Each node wrote at its starts in the DSE 5.1 mode the file `<metadata_directory>/dse51-resource-index-fill-owed` (a
  start that cannot write it is refused, appendix A.2), which makes it fill the index once it runs `UPGRADING`, when the
  live nodes agree on the schema, logging at INFO `Filled system_auth.resource_role_permissons_index with an entry for
  each of the <n> rows of role_permissions`, possibly after the INFO `Filling system_auth.resource_role_permissons_index
  waits for the live nodes to agree on the schema, rescheduling`; the file stays. **Add or replace nodes only after the
  `Filled` line is logged on a node of the upgrade**: a new node has no such file and reads the index as it is, without
  the grants DSE 5.1 made. With `AllowAllAuthorizer` (authorization off on DSE 5.1) no node fills or reads the index and
  none logs that line: `DROP`s, and added or replaced nodes, are allowed once every node runs `UPGRADING` (after a node
  lost for good, a new node only once F3 has finished, section 6); the fill comes at the rolling restart that sets
  `CassandraAuthorizer` (the file is still there), and from that restart the two rules above apply again to the nodes
  that ran in `DSE_5_1` (a node added later has no such file and fills nothing). Such a `DROP` revokes nothing: for each
  resource dropped under `AllowAllAuthorizer` and created again, run `LIST ALL PERMISSIONS ON <resource> NORECURSIVE;`,
  and for each role dropped and created again `LIST ALL PERMISSIONS OF <role>;`, then `REVOKE` as [RUNBOOK-DSE6.md
  F4](RUNBOOK-DSE6.md#s5-f4) says.
- The hints files of version 1 left are delivered after the switch to `UPGRADING`.
- **The switch to `NONE`** and **TTLs past 2038**: as [RUNBOOK-DSE6.md section 5](RUNBOOK-DSE6.md#s5) says, with
  `storage_compatibility_mode: NONE` (keep `sstable: selected_format: big`; the nodes go on writing big `oa`). Until
  every node runs `NONE`, no TTL expiring after 2038 and no bulk load of data with such times; never `NONE` while a node
  is still in the DSE 5.1 mode. A node started in `NONE` by mistake during F2: as RUNBOOK-DSE6.md says (drain it, set
  `UPGRADING`, start it again, nothing to delete; report how long it ran in `NONE`); a TTL past 2038 written through it
  can be stored in the big `me` sstables of the replicas still in the DSE 5.1 mode, without an error, where DSE 5.1
  cannot read it after a rollback (section 4), and a replica of those that stops without a successful drain may fail its
  commit log replay: report it and repair the affected tables after F3.
- Settings that stay (to change later, one rolling restart each, outside this procedure): `paxos_variant: v1` (at least
  as long as [RUNBOOK-DSE6.md section 5](RUNBOOK-DSE6.md#s5) says), `uuid_sstable_identifiers_enabled: false`, `sstable:
  selected_format: big` (while it stays, every start logs the WARN `Trie-based SSTables (bti) should always be the
  default (current is big). …`, with nothing to do).
- Once every node runs `UPGRADING`: grants and role changes (`UNMASK` and `SELECT_MASKED` included), schema changes
  (`DROP` only after F4), `TRUNCATE` and SAI indexes are allowed again; added or replaced nodes, with
  `CassandraAuthorizer`, only after F4's line is logged (with `AllowAllAuthorizer`, as F4 says), and after a node lost
  for good only once F3 has finished.

## <a id="s6"></a>6. Troubleshooting

| Symptom | Where |
|---|---|
| A node refuses to start, or an operation or query is refused | appendix A; the texts shared with the upgrade from DSE 6: [RUNBOOK-DSE6.md appendix A](RUNBOOK-DSE6.md#a) |
| ERROR `Batch <id> of system.batches was written by another version of the software, …`, or `Batch <id> of system.batches (messaging version <v>) cannot be decoded; …` | [RUNBOOK-DSE6.md section 6](RUNBOOK-DSE6.md#s6-batch); before a rollback, section 4 step 0 |
| `Unexpected files detected for sstable …` at DSE 5.1's start after a rollback | [RUNBOOK-DSE6.md section 6](RUNBOOK-DSE6.md#s6-txn); the rollback check refuses while a transaction log is left |
| `schema push (ignored)` in `compatstatus`, a DSE 5.1 schema version changed | section 0: upgrade no further node and report |
| `VIEW_TABLE_ROW` in a report, or a DSE 5.1 node that does not start with `Attempting to load already loaded view`, `MissingColumns` or `No partition columns found` | below |
| A node, DSE 5.1 or HCD 2.0, gone for good during the upgrade | ["A node lost for good"](#s6-lost-node), below |
| A write at consistency `ANY` times out on an upgraded coordinator | section 3b, "Hints during the mixed phase": a hint DSE 5.1 cannot read was refused |

### <a id="s6-view-row"></a>The row a failed `UNRESTRICT ROWS` on a view leaves

On DSE 5.1, `UNRESTRICT ROWS` on a view fails and leaves, on the node that ran it, a row of `system_schema.tables`
named after the view; neither DSE 5.1 nor HCD 2.0 starts that node again with it. The preflight reports it
(`VIEW_TABLE_ROW`), and an upgraded node fails to load the schema with it. The repair ends with the drop of the view, as
every view is dropped (section 1 item 2).

**On a node still running DSE 5.1**, before the first node is upgraded: as a superuser connected to that node, `DELETE
FROM system_schema.tables WHERE keyspace_name = '<keyspace>' AND table_name = '<view>'` (not the view's rows of
`system_schema.columns`, which the view uses, unless a `DROP MATERIALIZED VIEW` already ran on that node: then delete
them too), drain and restart the node, check one schema version with `nodetool describecluster`, then drop the view
(`DROP MATERIALIZED VIEW`, which also removes its `rows/` grants), unless one already ran. Never
`nodetool resetlocalschema`, and no `DROP MATERIALIZED VIEW` of the view while the row is there (it fails on that node
and leaves the row without columns). In the mixed phase, no schema change is made: upgrade no further node and report to
the upgrade owner.

<a id="s6-node-down"></a>**A node already down:**
   * refused at start with `MissingColumns` or `No partition columns found` (a `DROP MATERIALIZED VIEW` ran while the
     row was there): start DSE 5.1 once with `-Dcassandra.ignore_corrupted_schema_tables=true`, run both `DELETE`s above
     (the row of `system_schema.tables` and the view's rows of `system_schema.columns`), restart without the property,
     check `nodetool describecluster`, then revoke the view's `rows/` grants if any is left (the view is gone);
   * refused with `Attempting to load already loaded view`, where the property does not help: with the node stopped,
     move its `system_schema` sstables aside and keep them, start it so that it pulls the schema from its peers, and, if
     the node was not drained, repair it, since its unflushed writes are skipped at the commit log replay; then drop the
     view (`DROP MATERIALIZED VIEW`, which also removes its `rows/` grants) and run the preflight again on every node;
   * an upgraded node that fails to start on such a row: roll it back (section 4), repair it as above on DSE 5.1, then
     upgrade it again.

### <a id="s6-lost-node"></a>A node lost for good during the upgrade

A node, DSE 5.1 or upgraded, that cannot come back: do not run `nodetool removenode` (an upgraded node refuses it with
`storage_compatibility_mode DSE_5_1 refuses removenode: it is not available while the upgrade from DSE is in progress`;
a DSE 5.1 node would stream to and from the upgraded nodes). Remove it with `nodetool assassinate <address>` on an
upgraded node that shows it `DN`, never through a DSE 5.1 node during the mixed phase, then check `nodetool status` on
every node: the node is gone. An upgraded node logs the WARN `assassinate of <address> during the DSE upgrade: nothing
is streamed, so their ranges keep fewer replicas until a repair after the upgrade`. Its ranges keep fewer replicas until
F3 (section 5), whose full repair restores them; with replication factor 1 its data is lost. Add a node in its place
only after the upgrade, as section 5, F4, says, and once F3 has finished: until then the nodes that took over its ranges
hold none of its data. Report it to the upgrade owner.

## <a id="a"></a>Appendix A. Refusal and warning texts of the DSE 5.1 mode

The texts an operator can meet in the DSE 5.1 mode, each with what to do: most texts give no remedy, and those that do
give only part of it. Look a text up by its first words. `<…>` marks a value the node fills in, `…` a part left out
here. A refusal reads `storage_compatibility_mode DSE_5_1 refuses <what>: <reason>[; found: <list>]` and is counted in
`nodetool compatstatus` under `<what>`. "Refused at startup" texts end the start: the node logs them at ERROR and exits.
Override properties go into `conf/jvm-server.options` (or `JVM_EXTRA_OPTS`) as `-D<property>=true`, and none is used
without the upgrade owner's decision.

### <a id="a1"></a>A.1 Configuration of the mode, refused at startup

* `storage_compatibility_mode DSE_5_1 requires sstable.selected_format big, found <format>: DSE 5.1 only reads the big
  format`: set `selected_format: big` in the `sstable` section. With it, every start logs the WARN `Trie-based SSTables
  (bti) should always be the default (current is big). …`: expected, nothing to do.
* `storage_compatibility_mode DSE_5_1 requires paxos_variant v1, found <variant>: DSE 5.1 has no Paxos v2` (or, for
  `v1_without_linearizable_reads_or_rejected_writes`, `…: with it SERIAL and LOCAL_SERIAL reads propose nothing, which
  breaks the linearizability of LWTs against the DSE nodes`): set `paxos_variant: v1`.
* `storage_compatibility_mode DSE_5_1 requires paxos_state_purging legacy, found <value>: the other settings write the
  rows of system.paxos without the TTL by which DSE 5.1 purges them`: set `paxos_state_purging: legacy`, or remove the
  line. A change through JMX (`setPaxosStatePurging`) is refused with the same text.
* `storage_compatibility_mode DSE_5_1 refuses transient_replication_enabled: DSE could not read what it writes after a
  rollback`: set it to `false`.
* `storage_compatibility_mode DSE_5_1 refuses hints_compression: DSE could not read what it writes after a rollback;
  found: <class>[ <options>]: <problem>`: DSE 5.1 could not build the compressor of the hints files written with it, so
  a node rolled back would never deliver them. Set `hints_compression` to `LZ4Compressor` (no option but
  `lz4_compressor_type` `fast` or `high` and `lz4_high_compressor_level` 1 to 17), `SnappyCompressor` or
  `DeflateCompressor` (no option), by the short name or under `org.apache.cassandra.io.compress`, or remove it; remove
  `crc_check_chance`; give an option without a value a value or remove it; then start the node again.
* `storage_compatibility_mode DSE_5_1 requires the sstable checksum type CRC32, found <type>: DSE 5.1 only reads the
  digest Digest.crc32; remove -Dcassandra.sstable.checksums.type …`: remove `-Dcassandra.sstable.checksums.type` from
  the JVM options. The node refuses it at its start; an offline tool or a client (`CQLSSTableWriter`) refuses it where
  it writes an sstable, not at its own start, so tools that only read run with it.
* `storage_compatibility_mode DSE_5_1 requires the default compression selector, but …` and
  `storage_compatibility_mode DSE_5_1 requires flush_compression fast or table, found <value>: …`: remove the property,
  or set `flush_compression: fast`, as the text says.
* `storage_compatibility_mode DSE_5_1 requires sstable version me, but the format was already initialised with
  <version>`: something loaded the sstable format before the mode was applied; remove what was added to HCD 2.0's JVM
  options or `lib/` beyond this runbook's settings and start again; otherwise report.
* `storage_compatibility_mode DSE_5_1 gossips the DSE version 5.1.51: remove
  cassandra.storage_compatibility_mode.dse_version`: remove that `-D` option.
* `The DSE upgrade marker <path> is not of DSE 5.1: set the storage_compatibility_mode of the release it names`: the
  node is part of an upgrade from DSE 6 (its marker names DSE 6). Restart it in its DSE 6 mode (`DSE_6_8` or `DSE_6_9`)
  and follow [RUNBOOK-DSE6.md](RUNBOOK-DSE6.md), never in `DSE_5_1`: its way back is to DSE 6, which this runbook's
  rollback does not handle. A marker whose content does not start with `DSE ` refuses no mode; one that cannot be read
  refuses none either, and the node logs the WARN `Unable to read the DSE upgrade marker <path> (<error>): the release
  it names is not checked`: make the file readable by HCD 2.0's user.
* `storage_compatibility_mode DSE_5_1 refuses network_authorizer, cidr_authorizer, authenticator: it is not available
  while the upgrade from DSE is in progress` (only the settings set are named): until the switch to `UPGRADING`, whose
  first start creates their tables, use `AllowAllNetworkAuthorizer`, `AllowAllCIDRAuthorizer` and
  `PasswordAuthenticator` (not `MutualTlsAuthenticator` or `MutualTlsWithPasswordFallbackAuthenticator`;
  `internode_authenticator: MutualTlsInternodeAuthenticator` is allowed).

Expected at every start in the DSE 5.1 mode (WARN): `Running in storage_compatibility_mode DSE_5_1: the node writes big
me sstables with numeric generations and speaks the pre-4.0 dialect with DSE 5.1 peers`; the other WARNs of every start
are in section 3b step 4. With `uuid_sstable_identifiers_enabled: true`, the WARN `storage_compatibility_mode DSE_5_1
forces uuid_sstable_identifiers_enabled off: DSE 5.1 only parses numeric sstable generations`: set it to `false`.

### <a id="a2"></a>A.2 Files on disk, refused at startup

* `cannot enter storage_compatibility_mode DSE_5_1: the node already ran without it; DSE 5.1 could not read these files
  after a rollback: <files>. Restore the node from its pre-upgrade snapshot` (sstables of the `bti` format or of
  another format than `big`, big sstables newer than `oa`, non-numeric generations, commit log segments above version
  7): the node ran HCD 2.0, or an offline tool, without the mode. Before the switch to `UPGRADING`: stop and report; the
  restore of the node from the snapshot of section 3b step 1 is the upgrade owner's decision. After a start in
  `UPGRADING` (commit log segments `CommitLog-110-…` in the list): the return to the DSE 5.1 mode is not offered; set
  `storage_compatibility_mode: UPGRADING` again and start the node (section 5).
* `storage_compatibility_mode is <mode> but the DSE upgrade marker <path> exists: delete it once every node runs this
  software, or set -Dcassandra.storage_compatibility_mode.ignore_dse_peers=true` (a start outside the DSE modes; the
  refusal comes before the node writes anything): before the switch to `UPGRADING`, set `storage_compatibility_mode:
  DSE_5_1` (with `sstable: selected_format: big`) again and start the node; at the switch, check F1 and delete the
  marker as F2 says. With the override the node logs the WARN `Ignoring the DSE upgrade marker <path>
  (cassandra.storage_compatibility_mode.ignore_dse_peers=true): DSE peers, if any, are unreachable`: never set it while
  a DSE 5.1 node runs.
* `Unable to write <path>, which makes the node fill resource_role_permissons_index with the grants of DSE 5.1`: give
  HCD 2.0's OS user write access to `metadata_directory`, and free space on its disk, then start the node again.

Logged: ERROR `Unable to write the DSE 5.1 upgrade marker <path>: create it by hand, or a later start without the DSE
5.1 mode is not refused`: create the file by hand (`dse-upgrade-in-progress`, with the line `DSE 5.1 upgrade in
progress`, the release the check of appendix A.1 reads, owned by HCD 2.0's OS user). The WARN `Unable to write the
content of the DSE 5.1 upgrade marker <path>: write the line 'DSE 5.1 upgrade in progress' into it, or a start in the
mode of the other DSE release is not refused`: write that line into the file. WARN
`Unable to check for the DSE upgrade marker <path>: the start with storage_compatibility_mode <mode> is not refused by
it`: the metadata directory cannot be searched, so a start outside the modes went ahead without the check of the marker;
make the directory searchable by HCD 2.0's OS user. If a DSE 5.1 node still runs, the node has started outside the mode,
the point of no return (section 5): stop it and report to the upgrade owner.

### <a id="a3"></a>A.3 Schema, compression and column types, refused at startup

* `storage_compatibility_mode DSE_5_1 refuses starting with compressors DSE 5.1 does not read: DSE could not read what
  it writes after a rollback; found: [<keyspace>.<table> (<class>[, encrypted])]` and `storage_compatibility_mode
  DSE_5_1 refuses starting with column types DSE 5.1 does not read: DSE could not read what it writes after a rollback;
  found: [<keyspace>.<table>.<column> (<type>)]`: the tables came with DSE 5.1's schema (the check of section 1 item 2
  or the preflight's `COLUMN_TYPE` missed them, or a schema change was made on a DSE 5.1 node, section 0). Roll the node
  back ("A node refused at its start", section 4); before the first node is upgraded, change the compression (`ALTER
  TABLE`, then `nodetool upgradesstables -a <keyspace> <table>` on every node) or drop the columns on DSE 5.1, as
  section 1 item 2 says, and upgrade the node again; in the mixed phase, upgrade no further node and report.
* At DDL time with `allow_ddl` (without it, a statement that changes the schema is refused by the freeze first, A.5):
  `storage_compatibility_mode DSE_5_1 refuses compressors DSE 5.1 does not read: …; found: […]` and
  `storage_compatibility_mode DSE_5_1 refuses column types DSE 5.1 does not read: …; found: […]`, for a statement after
  which a table or column is unreadable to DSE 5.1 (a compressor DSE 5.1 does not read, an encrypted table, a column
  type DSE 5.1 does not read). The refusal names every such table (by its compressor) or, when none is left, every such
  column, also one the statement does not touch (for example one a schema change pulled from a node outside the mode
  gave). A statement that leaves any of them is refused too, so only one statement that removes them all (the `ALTER
  TABLE ... DROP` of the only such column, the `DROP TABLE` or the compression change of the only such table, a `DROP
  KEYSPACE` that holds them all) gets past the refusal (a schema change that takes the rollback in place away, section
  0); otherwise upgrade no further node and report, as for the refusal at startup above. Do not run a statement that
  makes a table or column unreadable to DSE 5.1 before the switch to `UPGRADING`.
* A start that fails while it loads the schema, on a leftover row of a view (section 6) or on a table compacted by a
  class HCD 2.0 does not have (section 1 item 1b): roll the node back (section 4) and fix it on DSE 5.1 as those
  sections say.

Not refused: a change of a table's compression over JMX (`setCompressionParameters` or `setCompressionParametersJson`
of the table's MBean). Do not use it in `DSE_5_1`: with a compressor DSE 5.1 does not read, the node writes sstables DSE
5.1 cannot read after a rollback.

### <a id="a4"></a>A.4 Access controls and DSE features, refused at startup

* `storage_compatibility_mode DSE_5_1 refuses starting with DSE access controls: this software does not enforce them;
  found: [row-level grant role '<role>' on rows/…: [<permissions>], table <keyspace>.<table> restricted to rows]` (at
  most 100 entries, then `and <n> more`): roll the node back (section 4), remove them on DSE 5.1 (section 1 item 1),
  then section 3 again; the removal on DSE 5.1 is made only while no other node runs HCD 2.0; in the mixed phase,
  upgrade no further node and report. `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true` drops them
  knowingly, which opens access; the node then logs the WARN `Dropping DSE access controls this software does not
  enforce (cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): […]`.
* WARN `No system_auth.role_permissions in the schema: no DSE grant to check`: nothing was checked, and a node DSE 5.1
  ran always has that table: stop the node and report it.
* `storage_compatibility_mode DSE_5_1 refuses starting with DSE features: this software does not support them; remove
  them on DSE as the preflight report says; found: [keyspace <keyspace>, graph keyspace <keyspace>, search index
  <keyspace>.<table>.<index>, materialized view <keyspace>.<view>, directory <data directory>/solr.data, …]`: roll the
  node back (section 4), remove them on DSE 5.1 (section 1 items 1b and 2) and upgrade it again; the schema changes
  among them are made only while no other node runs HCD 2.0 (in the mixed phase, upgrade no further node and report).
* A start that fails when a keyspace is opened with `Unable to find Index class '<class>'` (a custom index of a class
  HCD 2.0 cannot load, SASI among them, created on DSE 5.1 after the preflight or missed by it): roll the node back
  (section 4); the `DROP INDEX` on DSE 5.1 is made only while no other node runs HCD 2.0 (in the mixed phase, upgrade
  no further node and report); then run section 1 item 0 again (new reports, the new schema version that item 5 and P2
  compare against) and upgrade it again from 3a. Never set `-Dcassandra.index.unknown_custom_class.ignore=true` on part
  of the cluster to get past it, as [RUNBOOK-DSE6.md appendix A.4](RUNBOOK-DSE6.md#a4) says.
* WARN `Ignoring the unknown permission 'PROXY.LOGIN' granted to role '<role>' on '<resource>' in
  system_auth.role_permissions; grant an equivalent if one exists (logged once per permission name)` (and
  `PROXY.EXECUTE`): DSE 5.1 grants both to the creator of every role, so the WARN is expected; harmless unless
  applications use proxy login or execution ("Security first", rule 2).

### <a id="a5"></a>A.5 Operations, streams and hints, refused or logged

* `storage_compatibility_mode DSE_5_1 refuses <operation>: it is not available while the upgrade from DSE is in
  progress`, `<operation>` one of `repair`, `decommission`, `move`, `removenode`, `rebuild`, `join`,
  `bootstrap resume`, `import`, `refresh`, `resetlocalschema`, `changing paxos_variant to <variant>`,
  `bootstrapping a new node`, `replacing a node`: wait for the switch to `UPGRADING` (section 1 item 5); a node lost
  for good is assassinated (section 6); a new or replacement node, with `CassandraAuthorizer`, only after F4's line is
  logged (with `AllowAllAuthorizer`, as F4 says), and after a node lost for good only once F3 has finished. A node
  outside the mode that still knows DSE 5.1 peers refuses the same, with its own mode in the text.
* `storage_compatibility_mode DSE_5_1 refuses partition denylist: …` (in the DSE 5.1 mode only): use the denylist after
  the switch to `UPGRADING`.
* WARN `<tag> Refusing the stream #<plan> from <peer>: storage_compatibility_mode DSE_5_1 refuses bulk load: …` (an
  incoming `sstableloader` stream; its sender sees the stream fail): load data after the switch to `UPGRADING`.
* `storage_compatibility_mode DSE_5_1 refuses entire-sstable streams of sstables DSE 5.1 does not read: DSE could not
  read what it writes after a rollback; found: <format>-<version> from <peer>; set stream_entire_sstables: false on
  the nodes outside the mode` (in the stream error of the node in the mode; the stream session fails): set
  `stream_entire_sstables: false` on the sending node, restart it, and run the operation again (section 5, F2).
* `storage_compatibility_mode DSE_5_1 refuses schema change: …` and `storage_compatibility_mode DSE_5_1 refuses role or
  permission change: …`: no schema, grant or role change until the switch to `UPGRADING` (section 1 item 5, "Security
  first" rule 4); `-Dcassandra.storage_compatibility_mode.allow_ddl=true` lifts both, and the `TRUNCATE` refusal below,
  for the recoveries of this runbook only.
* `storage_compatibility_mode DSE_5_1 refuses TRUNCATE: …` (a table of a replicated keyspace, `system_traces`,
  `system_auth` and the other replicated system keyspaces included): no `TRUNCATE` until the switch to `UPGRADING`. A
  node rolled back to DSE 5.1 from the snapshot (section 4) has its truncation records of before the upgrade again: it
  applies the hints other nodes held for it from before the `TRUNCATE`, and it replays to every replica the batches
  restored with its system tables (a batch another node replays is filtered by that node's own record). The truncated
  rows come back, and read repair and the next repair copy them to the other replicas (a `TRUNCATE` leaves no
  tombstone). A `TRUNCATE` through a DSE 5.1 node is not prevented and does the same. A node rolled back in place keeps
  `system.local` as HCD 2.0 left it, the record of the `TRUNCATE` included, and the sstables the `TRUNCATE` removed stay
  removed. The JMX operation `truncate` of `StorageService` is refused with the same text. `allow_ddl` lifts the refusal
  too: run no `TRUNCATE` while it is set.
* `storage_compatibility_mode DSE_5_1 refuses CREATE MATERIALIZED VIEW: …` (with or without `allow_ddl`; with
  `materialized_views_enabled: false`, the default, the client gets `Materialized views are disabled. Enable in
  cassandra.yaml to use.` instead, not counted): section 0, "No materialized views".
* `storage_compatibility_mode DSE_5_1 refuses read with <feature>: …`: section 0, "Some reads are refused".
* WARN `Refused the prepare of the repair session <id> from <peer>: storage_compatibility_mode DSE_5_1 refuses
  incremental repair: …`: an incremental repair started during the upgrade; use full repairs only, after the switch to
  `UPGRADING` (section 5, F3).
* The three WARNs `<connection> refused a message of <peer>: …` below share one limit: at most one of them a minute per
  peer, whichever kind; `nodetool compatstatus` counts each refusal.
* WARN `<connection> refused a message of <peer>: storage_compatibility_mode DSE_5_1 refuses repair message from a DSE
  5.1 peer: …`: a repair started on a DSE 5.1 node (section 0); report it.
* WARN `<connection> refused a message of <peer>: storage_compatibility_mode DSE_5_1 refuses Thrift read from a DSE 5.1
  peer: this software does not serve Thrift clients; set start_rpc: false on the DSE 5.1 nodes; found: the Thrift
  flag`: a Thrift client is left on a DSE 5.1 node: move it to CQL and stop Thrift there (section 1 item 3); report it.
* WARN `<connection> refused a message of <peer>: storage_compatibility_mode DSE_5_1 refuses reads with row-level access
  control from DSE 5.1 peers: this software does not enforce them`: a restriction to rows is there (for example a
  `RESTRICT ROWS` run during the upgrade, or one an upgraded node dropped with `ignore_dse_restrictions`, A.4): upgrade
  no further node and report; `UNRESTRICT ROWS` is a schema change, which the mixed phase forbids, so the restriction is
  removed on DSE 5.1 only once every upgraded node is rolled back (section 4), as section 1 item 1 says.
* WARN `DSE 5.1 compatibility mode: a hint for <host ids> of <tables> was not stored: <reason>; repair the tables`:
  section 3b, "Hints during the mixed phase".
* WARN `DSE 5.1 compatibility mode: batch <id> is kept in the batchlog and replayed again until its mutations reach
  their replicas or it expires: …`: section 3b, "Hints during the mixed phase"; nothing to do, F3 repairs what it
  misses.
* WARN `DSE 5.1 compatibility mode: batch <id> kept in the batchlog is removed at the end of its gc grace before its
  mutations reached <replicas>; repair the tables <tables>`: section 3b, "Hints during the mixed phase"; F3 repairs it.
* WARN (at most every 10 minutes per node) `Hints not acknowledged by DSE node <node>: <n> in file <file>; the file is
  sent again from the first page not acknowledged. If this repeats with the node up, not overloaded and reachable over a
  stable connection, and NodeSync off on DSE 6 nodes, it may be failing to apply a hint, which holds back the hints to
  that node until that hint is applied or expires`: once is harmless. DSE 5.1 acknowledges a hint it drops (one of a
  table it does not know, one whose values fail validation, an expired or truncated one) and a hint for a range it does
  not own, which it stores again for the current replicas. It answers with a failure a hint whose write fails at once (a
  mutation too large for its commit log), and gives no answer to one whose write fails later (it logs that failure at
  DEBUG only) or hangs. A hint with a column it does not know makes it close the connection, so the connection looks
  unstable each time that file is sent. If the WARN repeats for the same file while that DSE 5.1 node is up and not
  overloaded, even when its connection keeps closing, look in its `debug.log` and `system.log` and report it to the
  upgrade owner: the later hints to that node wait until that hint is applied or expires (the smallest
  `gc_grace_seconds` of its tables, capped by `-Dcassandra.maxHintTTL`), or until that DSE 5.1 node is upgraded, and F3
  repairs what they miss. Giving up those hints is the upgrade owner's decision: `nodetool truncatehints <address>` on
  the upgraded node deletes every hint it holds for that node, except a file being sent or written at that moment: check
  with `ls <hints_dir>` that the files for that host id are gone, and run it again if one is left; F3 brings back their
  writes that reached at least one replica (a repair is refused before it; a write acknowledged at consistency `ANY`
  only by the hint is lost with the file).
* In every mode: `Index class '<class>' is the DataStax Enterprise name of the storage-attached index, accepted only in
  a schema loaded from DSE; use 'StorageAttachedIndex' instead`: use `USING 'StorageAttachedIndex'`, after the switch
  to `UPGRADING` (section 2).
* WARN `Ignoring the schema pushes of peers not at this node's messaging version (first: <peer>): in the DSE modes a DSE
  node's schema change does not reach this node`: a schema change was made on a DSE 5.1 node: section 0.
* INFO `Answering with no schema the schema pulls of DSE nodes (first: <peer>): in the DSE modes no schema crosses
  between this node and DSE nodes`: expected.
* INFO `DSE compatibility mode: also listening with TLS only on <address> (ssl_storage_port) for DSE nodes`: expected
  with internode TLS when `ssl_storage_port` differs from `storage_port`.
* WARN `DSE compatibility mode: not retrying the encrypted internode connections to <peer> in plain text; check that it
  accepts TLS on port <port>` (at most once a minute per peer): TLS to that node fails; fix its
  `internode_encryption`, `ssl_storage_port`, certificates or truststores.

## <a id="b"></a>Appendix B. What to remove or change on DSE 5.1 before the upgrade

Everything below is done on DSE 5.1, before section 1 item 0. "Blocks" means the preflight exits 1 (its code in
brackets); "refuses" means an upgraded node also refuses to start, "fails" that its start fails on the schema.

| Feature or setting | What to do on DSE 5.1 | Check |
|---|---|---|
| A release of another line than DSE 5.1 (DSE 5.0 and earlier, DSE 6) | out of scope | blocks [`DSE_RELEASE`, `MIXED_RELEASES`, `PEER_RELEASE`] |
| DSE 5.1 before 5.1.24 | upgrade within DSE 5.1 (section 1, "Required DSE release") | blocks [`DSE_RELEASE`, `MIXED_RELEASES`] |
| sstables below `me` | `nodetool upgradesstables` (section 1 item 2) | blocks [`SSTABLE_FORMAT`] |
| Expiration times past 2038 that an earlier release overflowed | `nodetool scrub --reinsert-overflowed-ttl` on every node (section 1 item 2) | not checked |
| `COMPACT STORAGE` tables | `ALTER TABLE … DROP COMPACT STORAGE`, after `upgradesstables`; the data stays, but CQL then shows the columns `COMPACT STORAGE` hid (such as `column1` and `value`) and may show regular columns as static: adapt the applications to the table's new columns first, or instead move the data on DSE to a new table without `COMPACT STORAGE` | blocks [`COMPACT_STORAGE`] |
| SASI indexes | `DROP INDEX` | blocks [`UNLOADABLE_CLASS`], fails |
| Row-level access control on tables, `rows/` grants | section 1 item 1 | blocks [`ROW_LEVEL_ACCESS`], refuses |
| Materialized views | `DROP MATERIALIZED VIEW` (section 1 item 2) | blocks [`MATERIALIZED_VIEW`], refuses |
| The row a failed `UNRESTRICT ROWS` on a view left | section 6 | blocks [`VIEW_TABLE_ROW`], fails |
| DSE Search, Graph, Analytics, DSEFS, CFS, Advanced Replication, workloads other than Cassandra | section 1 item 1b | blocks [`NON_CORE_WORKLOAD`, `SEARCH_INDEX`, `SOLR_DATA`, `GRAPH_KEYSPACE`, `NON_CORE_KEYSPACE`, `ADVANCED_REPLICATION`, `DSEFS`], refuses |
| Tiered storage, in-memory compaction | `ALTER TABLE … WITH compaction` to a strategy of Apache Cassandra | blocks [`TIERED_STORAGE`, `UNLOADABLE_CLASS`], fails |
| `DateTieredCompactionStrategy` | `ALTER TABLE … WITH compaction = {'class': 'TimeWindowCompactionStrategy', …}` | blocks [`UNLOADABLE_CLASS`], fails |
| Columns of a type HCD 2.0 loads but does not write for DSE 5.1 (a custom type) | drop them, or their tables (section 1 item 2) | blocks [`COLUMN_TYPE`], refuses |
| A dropped column of such a type, or a dropped non-frozen UDT column, that sstables still name | `nodetool upgradesstables -a <keyspace> <table>` on that node (section 1 item 2) | blocks [`DROPPED_COLUMN_TYPE`] |
| Compressors other than LZ4, Snappy, Deflate | section 1 item 2 | refuses; the preflight blocks on encryption [`TDE_TABLE`] and on a class HCD 2.0 cannot load [`UNLOADABLE_CLASS`], not on the rest: the check by hand of section 1 item 2 |
| Thrift (`start_rpc`) | section 1 item 3 | blocks [`THRIFT`] |
| A second native port (`native_transport_port_ssl`) | section 1 item 4 | blocks [`NATIVE_PORTS`] |
| `-Dcassandra.force_3_0_protocol_version=true`, `-Denable-old-dse-state=true` | remove them from the JVM options | blocks [`JVM_OPTIONS`] |
| LDAP or Kerberos, role management other than internal, other DSE security classes | internal authentication | blocks [`AUTH_SCHEME`] |
| Encrypted tables | decrypt (`ALTER TABLE … WITH compression = {'class': 'LZ4Compressor'}`, then `nodetool upgradesstables -a` on every node) | blocks [`TDE_TABLE`], refuses |
| `system_info_encryption` in `dse.yaml` (DSE 5.1 then encrypts `system.batches`, `system.paxos`, its commit log, saved caches and hints files) | `enabled: false` under `system_info_encryption`; step 4's restart on every node, with the `system_key_directory` still in place; then `nodetool upgradesstables -a system batches paxos` on every node, and the wait until the hints files written before are delivered | blocks [`TDE_TABLE`, `HINTS_COMPRESSION` for the files left] |
| `transparent_data_encryption_options` in `cassandra.yaml` (DSE 5.1 then encrypts its commit log) | `enabled: false`; step 4's restart on every node, with the keystore it names still in place | blocks [`TDE_COMMITLOG`] |
| `hints_compression`, or hints files written compressed or encrypted | remove the setting with step 4's restart, then wait, every node up, until DSE has delivered the files written before | blocks [`HINTS_COMPRESSION`] |
| Proxy login or execution used by applications (DSE 5.1 grants it to the creator of every role: harmless otherwise) | make the applications log in as the role they need | warns [`PROXY_GRANT`] |
| DSE snitches (`DseSimpleSnitch`, `DseDelegateSnitch`) | the snitch of the mapping of [RUNBOOK-DSE6.md section 3b step 3](RUNBOOK-DSE6.md#s3b-step3), with the node's data center and rack | warns [`SNITCH`, `EC2_NAMING`] |

## <a id="c"></a>Appendix C. Client applications

The requirements of the drivers, `cqlsh` and the applications, and what applications see during and after the upgrade,
are in [CLIENTS.md](CLIENTS.md): give it to the application teams at step 0b of the order of work (section 1).
