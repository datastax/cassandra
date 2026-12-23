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

# <a id="header"></a>Runbook: in-place upgrade from DSE 6.8/6.9 to HCD 2.0 (version 2.35)

> **Version 2.35, not for production.** It is the operator's text for the upgrade from DSE 6.8 or 6.9: what to do, how
> to check it, and when to stop.
>
> **Upgrading from DSE 5.1?** This runbook covers the upgrade from DSE 6.8 and 6.9 only. The upgrade from DSE 5.1
> has its own procedure, [`RUNBOOK-DSE51.md`](RUNBOOK-DSE51.md), with other settings, checks and rollback steps.

| | |
|---|---|
| From | DataStax Enterprise 6.8 from 6.8.63 or 6.9 from 6.9.19, any later patch release (section 1, "Required DSE release"), DSE core only (the Cassandra workload), one DSE line on every node (6.8 or 6.9) |
| To | HCD 2.0 with the DSE 6 compatibility mode, `storage_compatibility_mode: DSE_6_8` (from DSE 6.8) or `DSE_6_9` (from DSE 6.9) |
| Build required | The tarball of the HCD 2.0 release that contains the whole DSE 6 compatibility work, run on a Java version HCD 2.0 supports (section 1, "Build requirement"; section 3, "Staging, before 3a"). |
| Scope | One or more data centers. Clusters without encrypted (TDE) tables and without a KMIP key provider. |

## <a id="brief"></a>The procedure in brief

An overview for a first reading; follow the numbered sections, not this summary, when doing the work.

A rolling, in-place upgrade: one node at a time stops DSE and starts HCD 2.0 on the same data, commit log, hints and
metadata directories while the other nodes serve clients. Until the switch to `UPGRADING` the upgraded nodes run in the
DSE 6 mode, `storage_compatibility_mode: DSE_6_8` (from DSE 6.8) or `DSE_6_9` (from DSE 6.9): they speak DSE's pre-4.0
internode dialect to DSE nodes and keep their files in formats DSE reads, SAI indexes included, so any upgraded node can
be rolled back on its own (section 4): DSE starts on the files HCD 2.0 left, with the pre-upgrade snapshot as the
fallback. When every node runs HCD 2.0, a rolling restart sets `storage_compatibility_mode: UPGRADING`, the *switch to
`UPGRADING`* (section 5): the point of no return, each node's first start in `UPGRADING` ending its way back to DSE. A
later rolling restart sets `NONE`.

1. **Prepare the cluster, on DSE** (section 1, "Security first", appendices B and C): DSE 6.8 (from 6.8.63) on every
   node, or DSE 6.9 (from 6.9.19) on every node; remove what HCD 2.0 does not support (DSE features outside DSE core,
   `RESTRICT`, row-level access control, scheme permissions, the few materialized views HCD 2.0 does not maintain (the
   others are kept), the `VECTOR` columns of DSE 6.9; a second native port removed in a client cutover agreed with the
   application teams (section 1, "One native port")); pin the drivers, and every `cqlsh` that runs `COPY`, to native
   protocol V4; turn off the NodeSync flag of every replicated table and view; note the storage mode of the DSE release
   (section 2); restart every DSE node once if these changes touched `dse.yaml` or `cassandra.yaml` (step 2 of the order
   of work), with DSE's legacy TLS port turned on if internode TLS runs on DSE 6.9; `system_auth` with replicas in every
   data center (three, or as many as the nodes, recommended), with several data centers on `NetworkTopologyStrategy`
   with the other replicated system keyspaces too, and repaired once changed (item 7).
2. **Run the preflight on every DSE node** until every node and the aggregate are `READY`; record the schema version;
   turn the NodeSync service off; run the full repair right before the first node (section 1, items 0, 3 and 6).
3. **Upgrade the nodes one at a time** (section 3), one data center at a time, the seeds last in each: stage HCD 2.0
   (and a Java version it supports where DSE's Java is not one), pass P0 to P9 (3a), then upgrade the node (3b) and pass
   the gate of step 7. A failure after the drain, before HCD 2.0 starts: start DSE again (3b). Anything else: stop and
   report; a node can be rolled back (section 4).
4. **Switch to `UPGRADING`** (section 5): F1, one more rolling restart with `storage_compatibility_mode: UPGRADING`
   (F2), the full repair (F3), no `DROP` until every node has filled the permissions index and F3 has run (F4); then
   regular repairs, and later one more rolling restart with `storage_compatibility_mode: NONE`. No TTL past 2038 until
   every node runs `NONE`.

From the preflight until the switch to `UPGRADING`: no schema change, no grant, no role change, no topology change (but
the assassination of a node lost for good, section 6) and no repair other than the full repair before the first node.
Upgraded nodes refuse schema, grant and role changes, topology changes and repair; DSE nodes refuse none of these.
`TRUNCATE` runs through any node, also across a rollback (appendix A.7), but not on a table written with LWTs: empty it
with `DELETE` (appendix A.7). The mixed phase, the switch to `UPGRADING` and its repair must finish within the smallest
`gc_grace_seconds` of the tables that take deletes, counted from the start of that repair (section 1 item 6). Every
planned node stop follows "Stopping a node".

```mermaid
flowchart TD
    A["Prepare the cluster on DSE (sections 1, 2), item 7 included"]
    A --> B["dsepreflight on every DSE node of every data center (section 1 item 0)"]
    B --> C{"Every node and the aggregate READY?"}
    C -- no --> D["Fix the findings on DSE"]
    D --> B
    C -- yes --> E["Record the schema version, NodeSync service off, full repair (items 0, 3, 6)"]
    E --> F["Next node: staging (section 3), then P0 to P9 (3a); one data center at a time, seeds last"]
    F --> P{"P0 to P9 all pass?"}
    I["Stop and report; if the upgrade owner decides so, roll back (section 4)"]
    P -- no --> I
    P -- yes --> G["Upgrade the node (3b)"]
    G --> H{"Gate of step 7 passed?"}
    H -- no --> I
    H -- yes --> J{"Every node on HCD 2.0?"}
    J -- no --> F
    J -- yes --> K{"F1 passes? (section 5)"}
    K -- no --> I
    K -- yes --> M["Point of no return: F2, rolling restart in UPGRADING"]
    M --> N["F3 repair; F4 wait for the permissions index"]
    N --> O["Later: rolling restart in NONE"]
```

| State | Allowed | Not allowed |
|---|---|---|
| All nodes on DSE | the changes of section 1 in its order of work; the full repair right before the first node; `TRUNCATE` (not on a table written with LWTs: empty it with `DELETE`, appendix A.7) | after item 0, any schema, access-control, role or topology change |
| Mixed, or all on HCD 2.0 in the DSE 6 mode | rolling back any upgraded node (section 4; with every seed on HCD 2.0, see [section 3b "Seeds"](#s3b-seeds)); `TRUNCATE` (not on a table written with LWTs: empty it with `DELETE`, appendix A.7) | schema, topology, access-control and role changes, repair; DDL, grants and role changes through a DSE node are not prevented: make sure nobody runs them |
| Switch to `UPGRADING` started, and after it | once every node runs `UPGRADING`: schema changes (`DROP` only after F4), grants and role changes, topology operations (after a node lost for good, a new node only once F3 has finished); F3 within the deadline; later, the switch to `NONE` | any schema, grant or role change while a node still runs `DSE_6_8` or `DSE_6_9` (a node already in `UPGRADING` does not refuse it); going back to DSE or to the DSE 6 mode; a TTL that expires after 2038, and a bulk load of data that does, until every node runs `NONE` |

## <a id="use"></a>How to use this runbook

* Every step is done by hand on each node. Each step says what to do, how to check it and what to do otherwise. On any
  deviation that a step does not cover: stop, keep the cluster as it is and report to the upgrade owner.
* Read before planning: "The procedure in brief", "Security first", "Stopping a node", section 0, appendix B (the DSE
  features to remove) and appendix C (the client applications). Appendix A lists the error and refusal texts with their
  remedies.
* Order: section 1 once; for each node, section 3 (staging), 3a and 3b, with section 2's value set in 3b step 3 and its
  check made after the node's first flush of an SAI-indexed table; after the last node, section 5. Section 4 rolls one
  node back at any time before the switch to `UPGRADING`. Section 6 is troubleshooting.
* Section numbers, items, steps and P/T/F checks are stable. Neither `dsepreflight` nor HCD 2.0's messages cite a
  document: [PREFLIGHT.md](PREFLIGHT.md) gives what to do for each finding of the preflight, and appendix A for each
  text of HCD 2.0.
* Commands are for a package install of DSE (`/etc/dse`, `systemctl … dse`) and an HCD 2.0 tarball install; adapt the
  paths for a tarball install of DSE. HCD 2.0 logs in UTC. Keep every output a step asks to save.
* DSE's `cqlsh` without a terminal (`-e`, `-f`, a pipe) prints only the first 100 rows of a query, with no warning: so
  the queries that read every row start with `PAGING OFF;` (DSE's `cqlsh` then prints `Disabled Query paging.`, HCD
  2.0's `PAGING set to OFF`). If such a query typed in `cqlsh` times out, run it again without `PAGING OFF;`: in a
  terminal, `cqlsh` pages with `---MORE---` through every row.

Words used: *DSE node* = a node running DSE 6.8/6.9; *upgraded node* = a node running HCD 2.0 in the DSE 6 mode
(`storage_compatibility_mode: DSE_6_8` or `DSE_6_9`); *outside the mode* = any other `storage_compatibility_mode`;
*mixed phase* = from the first node upgraded until the last node restarts with `storage_compatibility_mode: UPGRADING`;
*the upgrade owner* = the person who decides for the upgrade and to whom deviations are reported.

## <a id="security"></a>Security first: DSE access controls this software does not enforce, and internode TLS

Anything that restricts access in DSE and is ignored here would grant access after the upgrade, so the upgrade fails
fast on them:

1. **Refused (remove them on DSE before the first node):**
   * `RESTRICT` entries: run `UNRESTRICT` for each.
   * Row-level access control (tables and views with the `DSE_RLACA` extension, `rows/…` grants):
     `UNRESTRICT ROWS ON <ks>.<table>` on each such table or view, `REVOKE` the row-level grants, then set
     `authorization_options.allow_row_level_security: false` in `dse.yaml`.
   * `authentication_options.scheme_permissions: true` in `dse.yaml` (with authentication enabled): give the roles that
     must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`), then
     set it to `false`.

   The preflight blocks on all three (`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`); an upgraded node refuses to
   start on the first two (appendix A.3). A `dse.yaml` change needs a restart of each DSE node (step 2 of the order of
   work). The override `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true` lets an upgraded node start
   with the first two dropped knowingly (a WARN at every start where it drops something); only on the upgrade owner's
   decision. It does not change the preflight, nor cover the third.
2. **Dropped, removing access** (the node starts and warns, the preflight warns): `AUTHORIZE FOR` delegations (the
   delegates can no longer grant: where they must, once every node runs `UPGRADING`, grant them `AUTHORIZE` and the
   permissions they are to grant, since HCD 2.0 lets a role grant only permissions it holds; unlike `AUTHORIZE FOR`, the
   role can then use those permissions itself and grant or revoke any permission it holds on the resource, so where the
   delegation must stay limited, have a superuser make the grants); `UPDATE` or `TRUNCATE` granted alone (the pair is
   read as `MODIFY`; where a role needs both, `GRANT MODIFY` on DSE before item 0, or accept the loss); proxy login and
   proxy execution (applications must log in as the role they need before the upgrade; the node warns `Ignoring the
   unknown permission 'PROXY.LOGIN' granted to role '<role>' on '<resource>' in system_auth.role_permissions; grant an
   equivalent if one exists (logged once per permission name)`, and the same for `PROXY.EXECUTE`); other DSE-only
   permissions, and grants on DSE-only resources (`search/…`, `rpc/…`, `authentication_schemes/…`): check that no
   application relies on them. On DSE, `REVOKE MODIFY` removes only a literal `MODIFY`, not the pair `UPDATE` +
   `TRUNCATE`, and `REVOKE UPDATE` or `REVOKE TRUNCATE` does not touch a literal `MODIFY`: to narrow a `MODIFY`, `REVOKE
   MODIFY`, then grant the one to keep (which HCD 2.0 then drops, as above).
3. **Authentication:** only DSE's internal scheme. LDAP, Kerberos and `role_management_options.mode: ldap` block the
   upgrade (preflight); the classes become `PasswordAuthenticator`, `CassandraRoleManager` and `CassandraAuthorizer`
   (section 3b step 3, "DSE settings in HCD 2.0").
4. **From the preflight (section 1 item 0) until the switch to `UPGRADING`, run no `GRANT`, `REVOKE`, `RESTRICT`,
   `UNRESTRICT`, `RESTRICT ROWS` or `UNRESTRICT ROWS` and no role change on any node.** Upgraded nodes refuse them
   (appendix A.7); DSE nodes accept them. An upgraded node checks the DSE access controls once, at its start, on its own
   replica of `system_auth` and the schema; the preflight, run on every DSE node, covers the other replicas, so a
   change after it can reach an upgraded node unchecked.
5. While both products run, each node enforces its own rules: a request may be allowed by one coordinator and refused by
   another. So does `system_keyspaces_filtering`: each node, DSE or HCD 2.0, filters `system`, `system_schema` and the
   schema change events by its own `cassandra.yaml`, so set the same value on every node (section 3b step 3).
6. Internode TLS: an upgraded node never retries in plain text a connection it encrypts to a DSE node (section 1,
   "Internode TLS: no plain-text retry towards DSE nodes").

## <a id="stop"></a>Stopping a node

Whenever one node stops or restarts while the others serve clients (the upgrade, a rollback, the switch to `UPGRADING`,
the restarts of section 1, any later restart):
1. `nodetool disablebinary`.
2. Once it has returned, wait 15 s. To give up the stop here, run `nodetool enablebinary`.
3. `nodetool drain`; check that it succeeded (exit 0 and `DRAINED` in `system.log`); stop the node.

Sections 3b and 4 add steps between the wait and the drain. When the whole cluster stops, drain each node and stop it. A
request refused at `disablebinary` (`Server is shutting down`) was not run and can be retried on another node; a
timed-out request may have run, so retry it only if it is idempotent ([CLIENTS.md](CLIENTS.md) section 3.4).

## <a id="s0"></a>0. Known limitations

* **Not for production; one or more data centers.** Never on a production cluster. `system_auth` with replicas in every
  data center (three, or as many as the nodes, recommended; single-node and small development clusters as they are),
  with several data centers `system_auth` and the other replicated system keyspaces on `NetworkTopologyStrategy` with
  replicas in every data center, and repaired once changed, before the preflight (section 1 item 7). With several data
  centers: one data center at a time, the seeds last in each; a data center with a rolled-back node finished before any
  other node is upgraded; no step while a data center is down (section 3, "Order across data centers"). Clusters of tens
  to hundreds of nodes are out of scope of this version.
* **Benchmark first.** Before the upgrade, benchmark the cluster's workload on HCD 2.0 with the settings that stay after
  the switch (`paxos_variant: v1`, `uuid_sstable_identifiers_enabled: false`, section 5): from F2 on there is no way
  back to DSE.
* **Only DSE core.** No DSE Search, Graph, Analytics, DSEFS/CFS or Advanced Replication: remove them on DSE (appendix
  B).
* **Materialized views are kept.** Views of both DSE formats, those DSE 6.7 and later created
  (`system_schema.views.version` 1, with hidden columns in `system_schema.hidden_columns`) and legacy ones (`version` 0
  or null), keep their data through the upgrade, a rollback (section 4) and after it, with no rebuild, and the upgraded
  nodes maintain them as DSE does. Before the upgrade, drop the few views HCD 2.0 does not maintain and let every view
  build finish (section 1 item 2): the preflight blocks on them (`MATERIALIZED_VIEW`, `VIEW_BUILD`), and an upgraded
  node refuses to start with them (appendix A.4). Views follow the schema freeze of every table: no change of a view, of
  a base table, or of a keyspace or type a view uses until every node runs `UPGRADING` (also not with
  `-Dcassandra.storage_compatibility_mode.allow_ddl=true`, which already ends the rollback in place: DSE nodes keep
  their own schema); the DSE 6 mode refuses `CREATE MATERIALIZED VIEW` in any case. Once every node runs `UPGRADING`,
  views take schema changes as tables do (`DROP MATERIALIZED VIEW` is a `DROP` for F4), and `CREATE MATERIALIZED VIEW`
  makes an HCD 2.0 view, only with `materialized_views_enabled: true` (`false` in the shipped `cassandra.yaml`, which
  calls them experimental and not recommended for production; the views kept from DSE work without it). `nodetool
  rebuild_view <keyspace> <table> [<view> …]`, as on DSE, builds views again from the node's own base rows without
  removing theirs (run it on every replica of the base table for a whole view; refused in the DSE 6 mode and while a
  node knows a DSE peer). Regular repairs cover views as tables (section 5). What differs from DSE:
  * From `UPGRADING` on, three defects of DSE in views of its 6.7 format are fixed: a compaction no longer drops a
    fragment a view read repair wrote, once a TTL in it has passed (on DSE, and in the DSE 6 mode, a deleted value can
    come back, or an update be lost, on that node until the view is repaired); a view row whose key column is set over
    its deleted or expired value, to an empty value or, while the expired cell is not yet compacted away, to the same
    value, gets all its cells (on DSE its other columns can read as null or as older values: with the same value, only
    on the base replicas that have not compacted the expired cell yet); and a view row whose key column is set again to
    an equal value written differently, as a `decimal` `1.0` set to `1.00`, stays if the column is a clustering column
    (on DSE it is gone until the base row is written again) and moves to the new value's partition if it is a partition
    key column (on DSE it stays in the old value's partition). During F2, nodes still in the DSE 6 mode and nodes in
    `UPGRADING` can return different rows of such data, also from the same replicas, and keep different cells of such a
    row; a read repair (above `ONE`, between the replicas it contacts) and F3 settle the cells, but cannot bring back a
    view row that every view replica missed, as on DSE.
  * As on DSE, a node in the DSE 6 mode drops a row of a view of DSE's 6.7 format that lacks its required cells, with
    the deletions it holds, when it reads the row as well as in a compaction; a node in `UPGRADING` keeps such a row
    while it holds a deletion. During F2 the two answer such a row differently: read repair and repair send it again
    at every read or repair that meets it, until every node runs `UPGRADING`. Keep F2 short.
  * Views of DSE's 6.7 format keep DSE's delivery: the deletions of old view entries, and the view updates of base
    writes without paired view replication (read repair, the replay of hints, of the commit log and of a batch on the
    base replica that replays it, and repair and rebuild streaming), go to every replica of the view, pending ones
    included, in every data center, also in `NONE`. Legacy views keep paired delivery, unchanged: their updates go to
    the paired view replica, where DSE 6 also sends the deletions of their old entries to every view replica.
  * Once the cluster keeps views of DSE's 6.7 format, every node runs an HCD 2.0 release that keeps them, also a node
    that replaces another, a new node or a downgrade: an HCD 2.0 release whose DSE 6 mode refuses to start with
    materialized views loads them as legacy views in `UPGRADING` and `NONE`.
  * `SELECT *`, `DESCRIBE` and the drivers' schema metadata do not show the hidden columns, and a hidden column is an
    undefined column in a query, as on DSE. A view of DSE's 6.7 format created again from its `DESCRIBE` output is an
    HCD 2.0 view, into which the sstables of the old view cannot be loaded; `sstableloader` does not load the sstables
    of a view of DSE's 6.7 format. A view created again follows HCD 2.0's rules: a filter on a column outside the base
    table's primary key needs `-Dcassandra.mv.allow_filtering_nonkey_columns_unsafe=true` on the coordinator, every
    column of the view's primary key needs a restriction (`IS NOT NULL`), a single-column partition key too, and at
    most one regular base column may be in its primary key.
  * `ALTER TABLE … ADD` of a regular column adds a hidden column to a view of DSE's 6.7 format that selects its columns
    by name and has none required for the liveness of its rows, as on DSE; a `SELECT *` view gets the column itself.
    `ADD` and `RENAME` refuse the name of a view's hidden column. `ALTER TABLE … DROP` of a column none of the base
    table's views needs for liveness drops it from them when they all have DSE's 6.7 format, as on DSE; otherwise the
    drop is refused, as is the drop of a column a view names in its filter, `IS NOT NULL` included.
  * Legacy views that filter on a column outside their primary key keep DSE's known behaviour: a row whose filtered
    column changes can keep its view row, and one that leaves the filter and comes back can stay missing. `CONTAINS` on
    a frozen collection of decimals in a view's filter matches an element of equal value with another scale (`1.0` and
    `1.00`), which DSE does not.
  * In the DSE 6 mode, an upgraded node writes the `system_distributed.view_build_status` row and `system.built_views`
    flag of a view built on DSE that DSE had not yet replicated, as DSE does at its start.
  * A view of DSE's 6.7 format with several regular base columns in its primary key: DSE fails a write that would
    create or delete the view row of a base row lacking one of them, after writing it to its commit log; an upgraded
    node applies it. Until no DSE node is left, before setting or deleting one of these columns of a base row that
    lacks another of them, or deleting such a row, set those it lacks to `null` in a separate write at `ALL`.
  * As on DSE, a view with a regular base column in its primary key can bring back on a node an older value of a row
    deleted and written again, after a compaction once `gc_grace_seconds` has passed; not fixed.
* **No vector search.** ANN workloads and tables with `VECTOR` columns (DSE 6.9) are not supported by this upgrade:
  remove those columns or tables, or move that data by other means, before section 1 item 0 (appendix B). The preflight
  blocks on them (`VECTOR_COLUMN`).
* **Any DSE 6.8 patch release from 6.8.63, or 6.9 from 6.9.19** (section 1, "Required DSE release"; `dse -v`). Earlier
  releases can deadlock at shutdown while pulling the schema from a node of another release, as in the mixed phase: the
  preflight blocks on them. Before DSE 6.8.65 and 6.9.23 DSE has no persistent hint window: its hints for upgraded nodes
  then grow for the whole mixed phase, so watch the free space of the hints directories of the DSE nodes.
* **No encrypted (TDE) tables, no KMIP key provider: out of scope of this version.** Only clusters without encrypted
  tables, with `transparent_data_encryption_options` disabled and with `system_info_encryption` disabled in `dse.yaml`
  (with it DSE also encrypts the tables `system.batches`, `system.paxos`, `system_backups.backup_configurations` and
  `system_backups.backup_stores`, its commit log, saved caches and hints files: section 1, "Required DSE release"); the
  preflight blocks on all three (`TDE_TABLE`, `TDE_COMMITLOG`). Check on a DSE node that no table uses the `Encryptor`
  compression class, or any class whose name contains `Encrypt`: `PAGING OFF;` then `SELECT keyspace_name, table_name,
  compression FROM system_schema.tables;` and `SELECT keyspace_name, view_name, compression FROM system_schema.views;`;
  the four tables `system_info_encryption` encrypts are the exception: never `ALTER` them (section 1, "Required DSE
  release"). A cluster that uses a KMIP key provider is out of scope of this version.
* **Internode TLS and compression.** `internode_compression` may be `dc` or `all`. With internode TLS (any
  `internode_encryption` but `none`): on HCD 2.0 carry DSE's `server_encryption_options` keys and `ssl_storage_port`,
  and keep `legacy_ssl_storage_port_enabled: false` (section 3b step 3); on DSE 6.9 set `enable_legacy_ssl_storage_port:
  true` on every DSE node before the first upgrade, **required** (section 1, "Internode TLS on DSE 6.9"); on DSE 6.8
  nothing changes. Turning internode TLS on, or changing `internode_encryption`, is DSE's own procedure, finished before
  section 1 item 0 (on DSE 6.8 a node switched to `all` alone does not join the others, so it cannot be done one node at
  a time). With `require_client_auth: true` and `internode_encryption: rack` or `dc`, HCD 2.0 warns at each start that a
  peer claiming its rack or data center bypasses the certificate check: where mutual internode TLS is required, switch
  DSE to `internode_encryption: all` with `require_client_auth: true` that way before the upgrade (on DSE 6.9
  `server_encryption_options.optional` unset or `false`; DSE 6.8 has no `optional` there and refuses the key), and on
  HCD 2.0 carry both and set `server_encryption_options.optional: false` (with `optional` unset and a keystore set, HCD
  2.0 also accepts plain text). Every node, DSE and upgraded, must use the same `ssl_storage_port` and the same
  `storage_port`, with or without TLS, and every DSE node the same `internode_encryption`, in every data center. The
  preflight reports `INTERNODE_TLS` (a warning, or blocking on DSE 6.9.7 and later without DSE's legacy TLS port). After
  the switch to `UPGRADING` the nodes talk on `storage_port` only. A rollback with TLS on DSE 6.9 without DSE's legacy
  TLS port can leave the rolled-back node `DN` on the other DSE nodes: section 4, "With internode TLS on DSE 6.9", and
  section 6.
* **The DSE nodes are restarted after the last rollback, and after some others.** After the last rollback every DSE node
  is restarted, with or without internode TLS, before any repair or other operation; after the rollback of a node that
  HCD 2.0 left without a completed drain, or one that shows the sign of a kept messaging version, the DSE nodes are
  restarted once DSE runs on it, one at a time, before the checks of the restore (section 4, "After the last
  rollback").
* **Serial reads under contention fail with a write timeout.** A contended `SERIAL` or `LOCAL_SERIAL` read coordinated
  by an upgraded node can fail with `WriteTimeout` (write type `CAS`) on native protocol V4, or `CAS_WRITE_UNKNOWN` on
  V5, where DSE answered `ReadTimeout`. The client gets an error and no data; an application that handles a
  `ReadTimeout` of a serial read must handle this one the same way. It stays after the switch to `UPGRADING` while
  `paxos_variant` is `v1`.
* **A schema change run through a DSE node during the mixed phase is not prevented, and nothing reports it
  automatically.** DSE applies it; the upgraded nodes do not, so reads and writes of a new table fail through upgraded
  coordinators (`table <table> does not exist`, or `keyspace <keyspace> does not exist`) and, through DSE, at `ALL`
  (`ReadFailure`/`WriteFailure`); at `QUORUM` they fail whenever DSE needs an upgraded replica. After an `ALTER TABLE …
  ADD`, reads and writes of that table through DSE can fail in the same way (the upgraded replicas log ERROR `…
  unexpected exception caught while deserializing a message`, with `Unknown column <column> during deserialization`),
  and a read through HCD 2.0 of a table or view dropped on DSE times out when it needs a DSE replica. The next upgraded
  node would take DSE's new schema; an index of a class HCD 2.0 cannot load, or a materialized view HCD 2.0 does not
  maintain, created that way is reported by the next node's preflight (P0, `UNLOADABLE_CLASS` or `MATERIALIZED_VIEW`),
  or, if it was created after that P0, makes that node fail to start (appendix A.4). Watch for a `schema push (ignored)`
  line in `nodetool compatstatus` (counted since the node's last start), the WARN `Ignoring the schema pushes of peers
  not at this node's messaging version (first: <peer>): …`, and P9. The only protection is section 1 item 5. If it
  happens: upgrade no further node and report to the upgrade owner. The way back: roll back every upgraded node (section
  4; the restart of every DSE node after the last rollback comes first), then a repair on DSE with the NodeSync flags
  still off, within the smallest `gc_grace_seconds` of the tables that take deletes, counted from the start of the
  repair before the first node; then start again from section 1 item 0 (new reports, a new schema version).
* **Frozen UDT values written before an `ALTER TYPE … ADD`**, as on DSE: reads above `ONE` through a coordinator that
  is not a replica see a digest mismatch and a second read round, which read repair does not clear, until the sstables
  written before the `ALTER` are rewritten. Before item 0, on DSE, run `nodetool upgradesstables -a <keyspace> <table>`
  on the tables whose frozen UDT types were altered.

## <a id="s1"></a>1. Before the first node

<a id="s1-release"></a>**Required DSE release.** Every node runs DSE 6.8 from 6.8.63, or every node runs DSE 6.9 from
6.9.19, any later patch release (`dse -v` gives `6.8.<n>` or `6.9.<n>` on every node): the two lines need different
storage compatibility modes, and earlier releases can deadlock at shutdown while pulling the schema from a node of
another release, as in the mixed phase. If the cluster holds DSE 6.8 and DSE 6.9 nodes, or runs an earlier release,
first upgrade DSE with DSE's own procedure and finish it before anything below. Updating to DSE 6.8.65 or 6.9.26 (the
release of the cluster's line) or later before the upgrade is recommended (the preflight warns on an earlier one:
`DSE_RELEASE`, `PEER_RELEASE_OLD`). Leave `hint_window_persistent_enabled` (from DSE 6.8.65 and 6.9.23) unset or `true`
in DSE's `cassandra.yaml` (if it is `false`, remove the line with the changes of step 2 of the order of work). Leave
`hints_compression` unset in DSE's `cassandra.yaml`: HCD 2.0 cannot deliver a compressed DSE hints file and leaves it in
place (appendix A.10). On every node, `grep -nE '^\s*hints_compression:' /etc/dse/cassandra/cassandra.yaml` must print
nothing. If it prints a line, remove that key and the indented lines below it with the changes of step 2, and, as root,
run `touch /root/hints-uncompressed-since` on that node between DSE's stop and its start of step 2: DSE then writes its
hints uncompressed, but the files written before keep their compression. Before item 0, on each such node, with every
node up, wait until `find <hints_dir> -name '*-v*.hints' ! -name '*-Statistics.hints' ! -newer
/root/hints-uncompressed-since` prints nothing (DSE delivers those files), then `rm /root/hints-uncompressed-since`; if
one stays, report it to the upgrade owner. Do not set the key again during the upgrade. DSE 6.8 and 6.9 also encrypt
their hints files, through their compression, while `dse.yaml` sets `enabled: true` under `system_info_encryption`, a
setting section 0 rules out: set `enabled: false` there with the same restart, on every node, with DSE's whole
`system_key_directory` still in place, its `system/system_table_keytab` included (the restart replays the older commit
log segments, encrypted too); then, once DSE runs with it off on every node, run `nodetool upgradesstables -a system
batches paxos` and `nodetool upgradesstables -a system_backups` on every node (section 0, appendix B), and wait for the
older hints files the same way, with that directory still in place. The key of `system_info_encryption` is the file
`<system_key_directory>/system/system_table_keytab` (its default name), not `system_key`. DSE, not finding that file,
creates a new key, with no warning, and can no longer decrypt its system tables, commit log and hints files written
before (for the hints, `Failed to dispatch hints file <file>: file is corrupted`, then `disk_failure_policy: stop`):
restore the original file with the rest of the directory before restarting DSE, which then delivers the files. The
preflight blocks with `TDE_TABLE` while `system_info_encryption` is enabled, or while the schema still records those
four tables encrypted (DSE not restarted since the setting was turned off, or `system_schema` not flushed since), or
while an sstable of `system.batches`, `system.paxos`, `system_backups.backup_configurations` or
`system_backups.backup_stores` still names an encrypting compressor, or has a CompressionInfo.db that cannot be read,
and with `HINTS_COMPRESSION` while `hints_compression` is set or a DSE hints file on the node is compressed or
encrypted, as its header records (naming the files). The preflight accepts these releases with the note `DSE_RELEASE`
(for example `DSE 6.8.65 is accepted`) and blocks on earlier ones; it blocks on peers of the other line or of an earlier
release, and warns on peers of another patch release of the same line (`MIXED_RELEASES`).

<a id="s1-build"></a>**Build requirement.** Use the HCD 2.0 release of the header's "Build required" (the required build
below): every text, check, override and `nodetool compatstatus` line quoted here comes from it. A quick check of a
tarball: `tools/bin/dsepreflight --help` lists `--paxos-rollback` and `--rollback-check`, and `grep -n 'DSE_6_8'
<hcd>/conf/cassandra.yaml` prints the two lines that name the DSE 6 mode (this does not identify the release). Every
node report of the required build has the note `DSE_RELEASE` `DSE <release> is accepted` and ends with the line
`storage_compatibility_mode to set: <mode>`.

<a id="s1-tls69"></a>**Internode TLS on DSE 6.9: DSE's legacy TLS port** (required). With internode TLS (DSE's
`server_encryption_options.internode_encryption` other than `none`) on DSE 6.9, set on every DSE node, in DSE's
`cassandra.yaml`:
```
server_encryption_options:
    # the other keys of the block unchanged
    enable_legacy_ssl_storage_port: true
```
The key exists from DSE 6.9.7 and is `false` by default; DSE may ship it set to `false` in that block (6.9.26 does):
change that line, do not add a second one. It takes effect at the DSE restarts of step 2 of the order of work, before
the first upgrade; if internode encryption is turned on after step 2, before the first upgrade, set it in that same
rolling restart. After each restart, and again before each node (section 3a, P3), check on every DSE node that `grep -nE
'^\s*enable_legacy_ssl_storage_port:' /etc/dse/cassandra/cassandra.yaml` prints exactly one line ending in `true` (write
`true`, not `yes` or `on`), that `ss -tln '( sport = :7000 or sport = :7001 )'` lists both ports (with the default
`storage_port` and `ssl_storage_port`), and that `nodetool status` shows every node `UN`. The preflight blocks on DSE
6.9.7 and later when the key is not set to a value DSE reads as true (`INTERNODE_TLS` `internode_encryption: <x> on DSE
6.9.<n>, enable_legacy_ssl_storage_port <value>; DSE 6.9.7 and later need it true`: set it as above); it reads the file,
not the running DSE, so keep the check by hand. Nothing else changes: HCD 2.0 keeps `legacy_ssl_storage_port_enabled:
false`. Without the setting the upgrade works, but a rollback needs the extra steps T0 to T3 of section 4. DSE 6.8 has
no such key and refuses it at start: it needs none; every DSE 6.9 release the upgrade accepts has it.

<a id="s1-tls-fallback"></a>**Internode TLS: no plain-text retry towards DSE nodes** (required, DSE 6.8 and 6.9). An
upgraded node never retries in plain text a connection that its `server_encryption_options` encrypt to a DSE node, or to
a node whose messaging version it does not know yet: after a failed TLS connection it retries messages with TLS, and a
stream fails after its encrypted attempts. So TLS must work between the upgraded nodes and every DSE node they encrypt
to: with `internode_encryption: all` every DSE node, with `dc` those of the other data centers, with `rack` those of the
other racks. With `dc` or `rack`, `optional` in `server_encryption_options` has no effect: HCD 2.0 takes the encryption
as optional whatever it says. A DSE node that accepts only plain text where the upgraded node encrypts (for example a
DSE node without internode TLS in a cluster set to `all` without `optional: false`, an unset `optional` counting as
`true` when a keystore is set) stays unreachable from the upgraded nodes until it accepts TLS: finish turning internode
TLS on before item 0 (section 0). An upgraded node that refuses the retry logs, at most once a minute per peer, the WARN
`DSE compatibility mode: not retrying the encrypted internode connections to <peer> in plain text; check that it accepts
TLS on port <port>` (appendix A.9).

<a id="s1-native-port"></a>**One native port** (required). HCD 2.0 deprecates a second native port
(`native_transport_port_ssl`), which does not work properly in a cluster of more than one node, and section 3b step 3
does not carry it. A cluster whose DSE nodes set `native_transport_port_ssl` to a port other than the main port DSE
serves (below) moves to one port on DSE before item 0. While the two differ, DSE serves the main port in plain text
only, whatever `client_encryption_options.optional` says, and `native_transport_port_ssl` with TLS (and, with `optional:
true`, in plain text too); with one port, and `enabled: true` and `optional: true` under `client_encryption_options`, it
serves both on the main port (with `optional: false`, TLS only). So each restart of the move closes the second port of
the restarted node, and every client of that port, with TLS or not, changes to the main port: a client cutover, planned
with the application teams ([CLIENTS.md](CLIENTS.md) section 3.5), done in the restarts of step 2 of the order of work,
which starts only once each team has confirmed it is ready (step 0b):
1. The teams prepare each client of the second port to connect to the main port (step 3's `<port>`) (its contact points
   and port; its TLS settings unchanged), and agree on a window for step 2.
2. In that window, step 2 restarts every DSE node with `native_transport_port_ssl` removed and, under
   `client_encryption_options`, `optional: true` while plain-text clients remain (HCD 2.0 carries it; set `optional:
   false` only once every client uses TLS). From the first restart a client of the second port reaches only the nodes
   not restarted yet: the teams stop those clients, or accept their failures, until step 3. The clients of the main port
   keep working.
3. After step 2's last restart, check every DSE node from a client host, at the address the clients use for it: `cqlsh
   --ssl <address> <port> -e 'SELECT release_version FROM system.local;'` (with `-u <role>` when authentication is on),
   the `[ssl]` section of `cqlshrc` naming `certfile` (the CA of the nodes' certificates) and, with
   `require_client_auth: true`, `usercert` and `userkey` (a client certificate the nodes trust, and its key); `<port>`
   is the main port the clients use (the `-Dcassandra.native_transport_port=` value when DSE's command line sets it,
   otherwise `native_transport_port`). The check passes only if the query returns a row. `ss -tln` on the node no longer
   lists the second port. Then tell the teams to start the clients of the second port on `<port>`, and have them
   confirm that they connect.

The preflight does not check it: on every DSE node, `grep -nE '^\s*native_transport_port(_ssl)?:'
/etc/dse/cassandra/cassandra.yaml` must show no `native_transport_port_ssl`, or one equal to the main port DSE serves:
the `-Dcassandra.native_transport_port=` value when the command line of the running DSE process sets one (appendix A.11
prints it), otherwise the file's `native_transport_port`. DSE reads `native_transport_port_ssl` only from the file.
Carry that main port as HCD 2.0's `native_transport_port` (section 3b step 3).

<a id="s1-order"></a>**Order of work.** The items below keep their numbers, which are not the order in which they
are done. Do them in this order:

**Step 0.** The required DSE release, above, on every node.

**Step 0b.** Appendix C: give [CLIENTS.md](CLIENTS.md) to the application teams. Make the schema changes of its section
3.6 only once each team has confirmed it is ready for them. With a second native port, start step 2 only once each team
has confirmed that its clients of that port are ready for the cutover of "One native port" (CLIENTS.md section 3.5).
Run item 0 only once each team has confirmed its section 3.7 (P8).

**Step 1.** Appendix B and items 1, 1b and 2: remove or disable on DSE what this software does not support (schema and
access-control changes, so before item 0).

<a id="s1-order-2"></a>**Step 2.** The `dse.yaml` and `cassandra.yaml` changes of steps 0 and 1
(`allow_row_level_security`, `scheme_permissions`, `transitional_mode`,
`transparent_data_encryption_options`, `dsefs_options`, `advanced_replication_options`,
`hint_window_persistent_enabled: false` and `hints_compression` removed if set, a second native port removed (in the
window agreed for "One native port", with its checks after the last restart), and with internode TLS on DSE 6.9
`enable_legacy_ssl_storage_port: true`) take effect at DSE's next start (not the NodeSync key: item 3 adds it with
`nodesyncservice disable`): restart every DSE node, one at a time ("Stopping a node"), with every other node up, and
check P1 between nodes. On a node where `hints_compression` was removed, as root, `touch /root/hints-uncompressed-since`
between DSE's stop and its start, then, before step 5, the wait of "Required DSE release". If none of the changes listed
here was needed on any node, no restart is needed: write that down.

**Step 3.** Item 6, first part: read the deadlines, decide on the short `gc_grace_seconds`, save the `nodesync` maps and
turn the NodeSync flag off on every table of the replicated keyspaces (schema changes, before item 0).

**Step 3b.** Item 7 (schema changes and their repair, before item 0; with one data center, `system_auth` only).

**Step 4.** Item 4: note the storage mode of the DSE release (section 2).

**Step 4b.** With several data centers: write down the order of the data centers and, in each, the nodes that are not
seeds, then the seeds (section 3, "Order across data centers"); check every node's seed list, and report one that names
only seeds of data centers that come earlier in that order to the upgrade owner before the first upgrade ([section 3b,
"Seeds"](#s3b-seeds)).

**Step 5.** Item 0: the preflight on every DSE node, the aggregate, the schema version written down, and the check by
hand of appendix A.11 on every DSE node.

**Step 6.** Item 3: NodeSync off on every DSE node; write down the date and time.

**Step 7.** Item 5 applies from now on until the switch to `UPGRADING`.

**Step 8.** Item 6, second part: the full repair, right before the first node, and the check of what it covered; then
item 0's inspection again on every DSE node, for the sstables the repair streamed (`SSTABLE_WITHOUT_TOC`). Then section
3 for the first node.

<a id="s1-item0"></a>**0. Run the preflight inspection on every DSE node** (after any schema change of items 6 and 7).
Unpack the HCD 2.0 tarball anywhere on the node (for example `/tmp/hcd`) without installing it, with a supported Java
for the tool where DSE's Java is not one (section 3, "Staging, before 3a"). On a running node first run `nodetool flush
system_schema && nodetool flush system_auth && nodetool flush system built_views` (one keyspace per command): the tool
reads the sstables, not what DSE has not flushed. Then, as root or as the DSE user:
   ```
   /tmp/hcd/tools/bin/dsepreflight --json /tmp/preflight-<broadcast address>.json
   ```
Pass `--conf-dir`, `--dse-yaml`, `--dse-home` or the directory options if the tool does not find DSE's files. Exit 1 is
a blocking finding (with no `Result:` line printed, a Java the launcher refused: section 3, "Staging, before 3a"), 0
ready (warnings included), 2 not inspected (fix it and run the tool again). The tool reads the node's files only: the
live state is checked by hand, on every node, with P1, P2, P4 and P6 of section 3a. Collect every node's report into one
directory and run `dsepreflight --aggregate <directory>` with the same release of the tool: it exits 1 unless every
report is ready, with one DSE line (different patch releases of the line are a warning), one schema version, one cluster
name, one `storage_port`, and a report for every
DSE node of every `nodes/peers`, one per node. The aggregate checks neither the age of the reports nor the tool release
that wrote them; there is no time limit (collection may take days): use one release of the tool for every report and the
aggregate, take the reports once the change freeze has begun (no schema, role or permission, topology or configuration
change from the first report to the end of the upgrade, other than the NodeSync key of item 3), take a
node's report again if it was restarted with a changed configuration or if the schema, permissions or topology changed
after it, keep one file per node named by its address, and run the aggregate on the complete set just before the first
node is upgraded ([PREFLIGHT.md](PREFLIGHT.md), "Collecting the reports of a large cluster"; the aggregate on a partial
set lists the nodes still missing as `MISSING_REPORT`). Write down that schema version (each JSON report's
`node.schema_version`, or the single version `nodetool describecluster` shows; P9 compares against it). Do not start the
upgrade while any node or the aggregate reports a blocking finding: each finding prints its code and the values found,
and [PREFLIGHT.md](PREFLIGHT.md) gives what to do for each code. Read every warning (lone UPDATE/TRUNCATE grants, proxy
grants, pending hints, the snitch and security classes to carry). The `NODESYNC` warning is expected until item 3 (step
6 of the order of work) adds the key; the inspection again of step 8 must not report it. A table whose sstables lack a
`TOC.txt` file blocks (`SSTABLE_WITHOUT_TOC`; the finding names one sstable per table, `for f in <table
directory>/*-Data.db; do [ -e "${f%Data.db}TOC.txt" ] || echo "$f"; done` lists them all). The usual cause is DSE's
zero-copy streaming during a repair or another streaming operation, which writes no `TOC.txt`. DSE's `system.log` or its
archives then name that sstable's `Data.db` file in one of two lines: `ZeroCopySSTableWriter … Writing entire component
Data.db to <file>` (the whole sstable was streamed, with every other component), or `ZeroCopySSTableWriter … Writing
partial component DATA to <file>` (part of it was streamed, without `Digest.crc32`, and without `Filter.db` when DSE
could not build it: HCD 2.0 rebuilds that filter from the part streamed; if its first start exits on such an sstable,
section 6, "The first start exits"). In both cases, on that DSE node run `nodetool upgradesstables -a <keyspace>
<table>` for each table named, then the inspection again, until the finding is gone; with neither line for that file (an
incomplete copy or restore, a damaged disk), report it. The full repairs of items 6 and 7 create such sstables, so the
inspection runs after them: again at step 8, and at P0 before every node. Keep each report: its
`storage_compatibility_mode to set` feeds section 2; the settings to carry into HCD 2.0 are the table of section 3b step
3. The tool checks the replication of `system_auth` against item 7 (`SYSTEM_AUTH_REPLICATION`, blocking): a data center
with nodes and no replica, `SimpleStrategy` with several data centers, more replicas than the nodes of a data center can
make a `LOCAL_QUORUM` of, a replication HCD 2.0 cannot use (HCD 2.0 reads roles and permissions at
`auth_read_consistency_level`, `LOCAL_QUORUM` by default); in the mixed phase, when the replication can no longer be
changed, upgrade no further node and report to the upgrade owner. When `nodes/peers` is missing, as on a node that never
had a peer, the info `NO_PEERS_FILE` says that the node was counted alone: if `nodetool status` lists other nodes, the
file is lost: report to the upgrade owner. The tool does not check the replication of item 7's other keyspaces, the
per-table NodeSync flag or the short `gc_grace_seconds` (item 6): check them by hand. With several data centers,
aggregate the reports of every node of every data center together, and compare each report's data center and rack (its
`Node:` line) with `nodetool status`; a difference is a stop.

   **EC2 snitches.** If DSE runs `Ec2Snitch` or `Ec2MultiRegionSnitch` (as `endpoint_snitch`, or as the
   `delegated_snitch` of `dse.yaml` behind `DseDelegateSnitch`), whatever names `nodetool status` shows: in HCD 2.0's
   `cassandra-rackdc.properties` on every node set `ec2_naming_scheme=legacy`, and carry `dc_suffix` from DSE's
   `cassandra-rackdc.properties` when it sets one (copy the line as it is: trailing spaces are part of the name);
   otherwise the node comes back in another data center and rack and refuses to start. The preflight warns `EC2_NAMING`
   (`the snitch <snitch> uses the legacy EC2 names (dc=<dc>, rack=<rack>, dc_suffix …)`); an upgraded node on the
   standard names refuses to start on its changed data center or rack (appendix A.2). A snitch class of the same name in
   another package than `org.apache.cassandra.locator` is not taken for these snitches: check how it names data centers.

<a id="s1-item1"></a>**1. Security checks** ("Security first"): run `UNRESTRICT` for every restriction, `UNRESTRICT ROWS
ON <ks>.<table>` on every table or view restricted to rows and `REVOKE` the row-level grants before the first node; then
set `authorization_options.allow_row_level_security: false` in `dse.yaml`. With
`authentication_options.scheme_permissions: true` and authentication enabled, give the roles that must log in `EXECUTE`
on their scheme, make the others unable to log in (`ALTER ROLE … WITH LOGIN = false`), then set it to `false` in
`dse.yaml`. No access-control statement on any node during the upgrade.

<a id="s1-item1b"></a>**1b. Only DSE core: no Search (Solr), Graph, Analytics (Spark, Hive), DSEFS/CFS or Advanced
Replication.** On DSE: drop every search index (`DROP SEARCH INDEX ON <ks>.<table>`) and delete the `solr.data`
directories; migrate elsewhere and drop the graph keyspaces (non-null `graph_engine`) and `dse_analytics`,
`HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, `dse_advrep`, empty or not; restart
every Search, Analytics and Graph node as a plain Cassandra node (no `-s`/`-k`/`-g`; `SOLR_ENABLED`, `SPARK_ENABLED`,
`GRAPH_ENABLED` set to 0) while every other node is up. Leave `solr_admin` and DSE core's keyspaces (`dse_system`,
`dse_security`, `dse_perf`, `dse_leases`, `dse_insights`, `dse_audit`, `dse_system_local`, `dse_insights_local`). An
upgraded node refuses to start while a trace remains in its own schema, data directories or `nodes/local`
(`storage_compatibility_mode <mode> refuses starting with DSE features: …`, appendix A.4); the workloads of the other
nodes are checked only by the preflight of each node (`NON_CORE_WORKLOAD`), so a node restarted with another workload
after its preflight is not seen: restart no node with another workload during the upgrade.

<a id="s1-item2"></a>**2. Materialized views**: kept, but for the few HCD 2.0 does not maintain. On a DSE node,
`PAGING OFF;` then `SELECT keyspace_name, view_name, base_table_name, version, where_clause FROM system_schema.views;`.
Drop on DSE, before item 0, the views outside the system keyspaces that filter with `LIKE` or `OR` anywhere in
`where_clause` (DSE evaluates `OR` in a view's filter as `AND`; HCD 2.0 cannot evaluate `LIKE` in a view), the views
whose `where_clause` names a column their base table no longer has (DSE leaves it there when a `DROP` takes a column the
view has only in an `IS NOT NULL`), and the legacy views (`version` 0 or null) with more than one regular base column in
their primary key, which DSE 6.8 and 6.9 cannot maintain either: their build fails, and so does every write of the base
table that reaches the view on a replica (the preflight blocks on all of them: `MATERIALIZED_VIEW`). For such a legacy
view:
   - drop it with `DROP MATERIALIZED VIEW <keyspace>.<view>`, and check on every node that `system_schema.views` no
     longer has it: the drop can return an error after it is applied;
   - restart each DSE node ("Stopping a node"): until then, the writes to the base table keep failing on it. The restart
     replays the failed writes still in its commit log, also after a drain: before making a failed write again, check
     whether it was applied, as a list append or a counter update would apply twice;
   - let the batchlog deliver the view updates of the replayed writes: wait until `system.batches` is empty on each
     node, which delivers a batch once it is old enough (twice the write request timeout by default; `nodetool
     replaybatchlog` delivers those due), and until no node's hints directory holds a hints file other than a
     `-Statistics.hints` file;
   - if any write to the base table failed, turn its NodeSync flag off first, as item 6 does, then repair it on every
     node (`nodetool repair --full <keyspace> <table>`).

The preflight report also names, with its reason (`MATERIALIZED_VIEW`), a view of DSE's 6.7 format (`version` 1) whose
rows in `system_schema.hidden_columns`, or whose `required_for_liveness` flags, are not those DSE derives from its
definition and its base table (`doesn't have the columns DSE derives for it: …`), and a view whose schema DSE left
inconsistent (`has no base table of id <id>`, `has no column in system_schema.columns`, `has a filter HCD 2.0 cannot
read (…)`, `has the format version <n>, which HCD 2.0 does not know`): drop these too, with `DROP MATERIALIZED VIEW
<keyspace>.<view>`.

An application that needs a dropped view creates it again once every node runs `UPGRADING` (section 0, "Materialized
views are kept", for HCD 2.0's rules). A view restricted to rows: "Security first". Then let every view finish building
on every node: `nodetool viewbuildstatus <keyspace>.<view>` on a DSE node shows `SUCCESS` for every node; the preflight
blocks on a view whose built marker this node lacks in `system.built_views` (`VIEW_BUILD`). With `auto_snapshot` on, DSE
keeps a snapshot of each dropped view (`nodetool listsnapshots`); remove only that one, by its tag, with `nodetool
clearsnapshot -t <tag> -- <keyspace>`, never `nodetool clearsnapshot` without a tag, which removes every snapshot of the
node.

<a id="s1-item3"></a>**3. NodeSync off on every DSE node, for good**: add `enabled: false` under the `nodesync:` block
of DSE's `cassandra.yaml` and run `nodetool nodesyncservice disable`; `nodetool nodesyncservice status` must say it is
not running. Without the yaml key DSE turns NodeSync back on at every start; while it runs, DSE closes and reopens its
connections to upgraded nodes, hundreds of times a minute (`Cannot write message READS.NODESYNC ... to legacy node`),
among them the one that carries its acknowledgements of the hints an upgraded node delivers: the upgraded node then
logs, every few seconds for the same file, `Finished hinted handoff of file <file> to endpoint /<peer>: <host id>,
partially`, and the WARN `Hints not acknowledged by DSE node <node>: <n> in file <file>; the file is sent again from the
first page not acknowledged. …` (at most every 10 minutes per node; section 3b, "Hints to DSE nodes"). Remedy: this item
on every DSE node, the yaml key included; the file then finishes. Write down the date and time (item 6).

<a id="s1-item4"></a>**4. The storage mode of the DSE release**: `DSE_6_8` for DSE 6.8, `DSE_6_9` for DSE 6.9
(section 2); it goes into every node's `cassandra.yaml` before its first start on HCD 2.0.

<a id="s1-item5"></a>**5. No topology or schema changes** for the whole mixed phase: no node added, replaced,
decommissioned, removed or moved (a node lost for good: section 6), no data center added, no repair, no `import` or
`refresh`, no `sstableloader`, no DDL, no `GRANT`, `REVOKE` or role change. Upgraded nodes refuse these (appendix A.7);
on a DSE node they are not prevented (section 0): make sure no application, tool or person runs them through any node
until the switch to `UPGRADING`. `TRUNCATE` stays allowed (not on a table written with LWTs: empty it with `DELETE`,
appendix A.7). `nodetool upgradesstables` stays allowed (it writes sstables DSE reads).

<a id="s1-item6"></a>**6. A full repair first, and a time limit.** Read the deadline: on a DSE node, `PAGING OFF;` then
`SELECT keyspace_name, table_name, gc_grace_seconds, nodesync FROM system_schema.tables;`, `SELECT keyspace_name,
view_name, gc_grace_seconds, nodesync FROM system_schema.views;` and `SELECT keyspace_name, replication FROM
system_schema.keyspaces;` (tables of `LocalStrategy` keyspaces are never repaired). A view has its own
`gc_grace_seconds`, and takes deletes whenever a write to its base table changes a column of the view's primary key or
a filtered column, or deletes base rows, even if the base table itself takes no deletes. Tables with
`gc_grace_seconds` 0 or very short need a decision: they take no deletes, or raise the value on DSE before item 0 (user
tables). DSE's own tables keep their value (a default DSE 6.9 cluster has some at 0 or 60): for them the only decision
is that they take no deletes; otherwise report to the upgrade owner. Here **DSE's keyspaces** are the replicated
`system_*` keyspaces, the `dse_*` keyspaces and `solr_admin`; **user tables** are the tables of the other replicated
keyspaces. DSE's repair skips every table whose NodeSync flag is on (`Skipping anti-entropy repair on tables with
NodeSync enabled`), and HCD 2.0 has no NodeSync: so turn the flag off on **every table of the replicated keyspaces**,
before item 0, on any machine with `cqlsh`, `<node>` being one DSE node (add `-u <superuser> -p <password>` when
authentication is on):
   - save the maps and the replication (the `grep` must print 2 or more; keep the files with the preflight reports):
     ```
     cqlsh <node> -e "PAGING OFF; SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" \
       > nodesync-before.txt
     cqlsh <node> -e "PAGING OFF; SELECT keyspace_name, replication FROM system_schema.keyspaces;" > keyspaces.txt
     grep -c LocalStrategy keyspaces.txt
     ```
   - generate one `ALTER TABLE` per table whose map has `'enabled': 'true'`, outside the `LocalStrategy` keyspaces:
     ```
     nsoff() { awk -F'|' -v q="'" 'FNR == NR { if (index($2, "LocalStrategy")) { k = $1; gsub(/ /, "", k); local[k] = 1 }; next } NF == 3 && index($3, q "enabled" q ": " q "true" q) { k = $1; t = $2; gsub(/ /, "", k); gsub(/ /, "", t); if (!(k in local)) printf "ALTER TABLE \"%s\".\"%s\" WITH nodesync = {%senabled%s: %sfalse%s};\n", k, t, q, q, q, q }' "$@"; }
     nsoff keyspaces.txt nodesync-before.txt > nodesync-off.cql; wc -l < nodesync-off.cql; cat nodesync-off.cql
     ```
     Each line reads `ALTER TABLE "<keyspace>"."<table>" WITH nodesync = {'enabled': 'false'};`; read the list (user
     tables and DSE's; 25 of DSE's on a fresh DSE 6.9.26 cluster, for instance);
   - run it and check: the first `grep -c` must print `0`, `nodesync-off-output.txt` must hold nothing but `Warnings :`
     blocks (and, with `-p`, cqlsh's password warning, and the line `WARNING: cqlsh was built against <x>, but this
     server is <y>.  All features may not work!` when the `cqlsh` used is not DSE's own (HCD 2.0's, for example); a
     `Connection error` means nothing ran); in the check, the next number must be `0` and the last at least the line
     count of `nodesync-off.cql`:
     ```
     cqlsh <node> -f nodesync-off.cql > nodesync-off-output.txt 2>&1; grep -c '^nodesync-off\.cql:[0-9]*:' nodesync-off-output.txt
     cqlsh <node> -e "PAGING OFF; SELECT keyspace_name, table_name, nodesync FROM system_schema.tables;" \
       > nodesync-after.txt
     nsoff keyspaces.txt nodesync-after.txt | wc -l; grep -c "'enabled': 'false'" nodesync-after.txt
     ```
     The same for the views, whose flag `ALTER MATERIALIZED VIEW` sets (the same checks, with these files):
     ```
     cqlsh <node> -e "PAGING OFF; SELECT keyspace_name, view_name, nodesync FROM system_schema.views;" \
       > nodesync-views-before.txt
     nsoff keyspaces.txt nodesync-views-before.txt | sed 's/^ALTER TABLE/ALTER MATERIALIZED VIEW/' \
       > nodesync-views-off.cql
     cqlsh <node> -f nodesync-views-off.cql > nodesync-views-off-output.txt 2>&1
     grep -c '^nodesync-views-off\.cql:[0-9]*:' nodesync-views-off-output.txt
     cqlsh <node> -e "PAGING OFF; SELECT keyspace_name, view_name, nodesync FROM system_schema.views;" \
       > nodesync-views-after.txt
     nsoff keyspaces.txt nodesync-views-after.txt | wc -l; grep -c "'enabled': 'false'" nodesync-views-after.txt
     ```
     If DSE refuses a statement or a flag stays on: for a user table, do not start the upgrade and report it; for a
     table of DSE's keyspaces, report it before going on (its first repair is then F3, its time limit running from item
     3, or from NodeSync's last full pass over it if NodeSync was not keeping up);
   - keep the gap short: the `ALTER`s, item 0 and the repair within a few days, well under the smallest
     `gc_grace_seconds` of the tables that take deletes; if NodeSync was not keeping up before the `ALTER`s (NodeSync
     records, per table and range, its last successful validation in `system_distributed.nodesync_status`), report it to
     the upgrade owner before going on;
   - if the upgrade is abandoned, once every node runs DSE again (after the restarts section 4 requires after the last
     rollback): the repair on DSE with the flags still off, checked as below; to start again from item 0, leave the
     flags off; only when the upgrade is abandoned for good, set on each altered table and view exactly the map saved in
     `nodesync-before.txt` and `nodesync-views-before.txt`, turn NodeSync back on on every node, and delete
     `<metadata_directory>/dse-upgrade-in-progress` on every node that ran HCD 2.0.

Then, right before the first node, on every node in turn (with several data centers, every node of every data center,
one data center after the other): `nodetool repair -full -pr`, then `nodetool repair -full -pr system_distributed`,
saving each output (`| tee`). From the start of that repair, the whole mixed phase, the switch to `UPGRADING` and F3
must finish within the smallest `gc_grace_seconds` of the tables that take deletes: plan the order and pace of the nodes
to fit. Past it, a delete an upgraded node missed can come back: if the deadline is going to be missed, stop and report
to the upgrade owner. Then check what it covered: the `Skipping anti-entropy repair on tables with NodeSync enabled`
lines of the outputs, and, in `cqlsh` on a DSE node, `PAGING OFF;`, `CONSISTENCY ALL;` then `SELECT keyspace_name,
columnfamily_names, started_at, finished_at FROM system_distributed.parent_repair_history;`, keeping the rows started
after this repair: in each keyspace with more than one replica (the replication as it is now, after item 7: run `SELECT
keyspace_name, replication FROM system_schema.keyspaces;` again rather than reading `keyspaces.txt`, saved before item 7
raised the replication of `system_auth` and `dse_security`), every table of `nodesync-off.cql` and every view of
`nodesync-views-off.cql` must be in its keyspace's `columnfamily_names` for every node's run (`{''}` means nothing was
repaired). If a user table was skipped, do not start the upgrade: turn its flag off, then run item 0 and this repair
again. If a table of DSE's keyspaces was skipped, do not start the upgrade: report it to the upgrade owner.

<a id="s1-item7"></a>**7. The replication of the replicated system keyspaces** (with one data center, `system_auth`
only). At step 3b of the order of work. HCD 2.0 reads roles and permissions at `auth_read_consistency_level`
(`LOCAL_QUORUM` by default): with DSE's default for `system_auth`, `SimpleStrategy` with one replica, a login through an
upgraded node fails while the node holding the role's replica is down. Every data center must hold replicas of
`system_auth` (with several data centers, on `NetworkTopologyStrategy` listing each; with one, `SimpleStrategy`, or
DSE's `EverywhereStrategy`, will do), and no data center more than its nodes can make a `LOCAL_QUORUM` of (two replicas
or more on one node, four or more on two, six or more on three never meet it). Three replicas in each data center, or as
many as it has nodes if fewer, are recommended; keep a higher replication factor, up to the nodes of the data center
(more replicas than nodes can raise `LOCAL_QUORUM`: five replicas on three nodes need all three up). Single-node and
small development clusters can be upgraded as they are. With several data centers, in `keyspaces.txt`, each of
`system_distributed`, `system_traces` and DSE's keyspaces replicated per data center (`dse_security`, `dse_leases`,
`dse_perf`, any other `system_*` or `dse_*` keyspace, or `solr_admin`, on `SimpleStrategy` or `NetworkTopologyStrategy`;
leave `EverywhereStrategy` and `LocalStrategy` as they are) follows the rule of `system_auth`: on
`NetworkTopologyStrategy` with every data center listed and replicas in each, three recommended (or as many as it has
nodes if fewer), keeping a higher replication factor up to the nodes of the data center. The preflight (item 0, run
after this item) blocks on `system_auth` where a data center has no replica or `LOCAL_QUORUM` cannot be met with every
node up (`SYSTEM_AUTH_REPLICATION`); it does not check the other keyspaces, nor the recommended three replicas: check
them by hand in `keyspaces.txt`. With one data center too, check `dse_security` there: DSE 5.1 reads a role's options
from it at each new login, and a DSE 6 node reads them through its roles cache (`roles_validity_in_ms`, 120000 ms by
default), both at `QUORUM` for the role `cassandra` and at `LOCAL_ONE` for every other role; with one replica, bring it
to the rule of `system_auth` with the steps below, so that new logins through a DSE node do not depend on one node. If
no keyspace is to change, write it down and go on. Otherwise, in this order:
   1. the NodeSync flag is off on these keyspaces' tables (item 6's first part, its check printed `0`);
   2. through one DSE node, as a superuser, per keyspace, `system_auth` last:
      `ALTER KEYSPACE <keyspace> WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3, '<dc2>': 3};`
      (every data center, its exact name as `nodetool status` shows it, three replicas, or as many as its nodes if
      fewer, a higher replication factor kept up to its nodes; with one data center,
      `ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3};`);
      `DESCRIBE KEYSPACE <keyspace>` shows the new map, `nodetool describecluster` one schema version;
   3. right after, on every node of every data center, one at a time, `nodetool repair -full system_auth`; then, the
      same way, `nodetool repair -full <keyspace>` for each other altered keyspace; saving each output. Every command
      must exit 0 and print no `Skipping anti-entropy repair` line; a failed one is run again, whole, on its node, with
      P1 on every node. Do the `ALTER`s and this repair in a quiet period, without a pause between them. From the
      `ALTER` of `system_auth` until its repair on every node, a role other than `cassandra` can be refused through a
      node, in sessions already open too: `User <role> has no <permission> permission on <resource> or any of its
      parents` (for these statements, `ALTER` on `<keyspace <keyspace>>`), or `Failed to login. Please re-try.` at a new
      login. If one appears, finish `nodetool repair -full system_auth` on every node, then retry what was refused;
   4. then the order of work goes on (step 4).

## <a id="s2"></a>2. The SAI on-disk version: nothing to pin

The storage mode selects it: in the DSE 6 mode the node writes SAI index files in the on-disk version of the DSE release
that `storage_compatibility_mode` names, so that a rolled-back node reads them without rebuilding its indexes. Set the
value of the cluster's DSE release (`dse -v`); the preflight prints it (`storage_compatibility_mode to set: DSE_6_8`).
Keep it while the node runs in the mode: a switch between `DSE_6_8` and `DSE_6_9` is not a valid change, and nothing
checks it; one to or from `DSE_5_1` is refused at startup by the node's upgrade marker, which names the DSE release of
the mode it started in (appendix A.1). Nothing checks the value against the release either: with `DSE_6_9` on a DSE 6.8
cluster a rolled-back node is expected to rebuild, at startup, the index of every sstable HCD 2.0 wrote (`Submitting N
parallel initial index builds`; SAI queries on that node are incomplete until it finishes). If a node ran with the
wrong value, do not delete index files by hand and do not restart it with the other value: it keeps its value until the
end of the mode, or is rolled back (section 4).

| DSE release (`dse -v`) | `storage_compatibility_mode` | SAI version written | index file names DSE writes |
|---|---|---|---|
| 6.8.x | `DSE_6_8` | `aa` | `<sstable>-SAI_<index>_<component>.db`, `<sstable>-SAI_<component>.db` |
| 6.9.x | `DSE_6_9` | `ca` | `<sstable>-SAI+ca+<index>+<component>.db`, `<sstable>-SAI+ca+<component>.db` |

Do not add `-Dcassandra.sai.latest.version` or `-Dcassandra.sai.version.selector.class` to HCD 2.0's JVM options: the
first is ignored in the DSE 6 mode and applies again after the switch to `UPGRADING`, the second would replace the
version the mode selects. Check on each node, after the first flush of an SAI-indexed table (`nodetool flush <keyspace>
<table>`): the new sstable's index files have DSE's name pattern above, not `SAI+ec+` or `SAI+ga+`.

## <a id="s3"></a>3. Per node

<a id="s3-order-dc"></a>**Order across data centers** (with one data center, skip this paragraph). Upgrade one data
center at a time, in the order written down at step 4b of the order of work, one node at a time, the seeds of that data
center last. Never upgrade a node of another data center while one is partly upgraded. After a rollback (section 4),
finish the data center of the rolled-back node first (the node upgraded again, or the data center's other upgraded nodes
rolled back) before any node of another data center; this rule takes precedence over the previous one: the re-upgrade of
a node rolled back in a data center already finished is allowed while another data center is partly upgraded, and
nothing else is upgraded until it is done. Make no upgrade step while a data center is down or unreachable (its nodes
`DN` in `nodetool status`): wait until every node of every data center is `UN`, then check the hints (3b, "Expected load
during the mixed phase") before going on. The checks of 3a and the gate of step 7 cover every node of every data center.

<a id="s3-staging"></a>**Staging, before 3a.** For each node, put HCD 2.0 on it while DSE still runs, so that nothing is
downloaded or installed between the drain and HCD 2.0's start; P0 uses it too. HCD 2.0 and `dsepreflight` need a Java
version HCD 2.0 supports; their launchers refuse an older one, such as Java 8, before doing anything. First write down
the Java DSE runs with (`java -version` as DSE's OS user, and the Java that DSE's start-up configuration names, if it
names one). If it is not a supported version, stage one, `<java>` below, preferably as an unpacked tarball (for example
under `/opt`). Run every `dsepreflight` command of this runbook with a supported Java, as for any HCD 2.0 tool. A Java
the launcher refuses ends the run with exit 1, the exit of a blocking finding, and no report: a run counts only if it
printed its `Result:` line and, with `--json`, wrote that file anew; a check that a finding is absent (way back 3,
section 4 step 5) is never taken from a run that printed no `Result:` line. HCD 2.0's service gets its Java from the
`JAVA_HOME` and `PATH` lines of its unit (section 3b step 3; the launcher reads `JAVA_HOME` first). A distribution's
Java package can take over the system's `java` alternative, and DSE would then start on that Java on the way back or at
a rollback: if it did, set DSE's Java back (`update-alternatives --set java <DSE's java>` on Debian and Ubuntu,
`alternatives --set java <DSE's java>` on RHEL and its derivatives) and the Java that DSE's start-up configuration names
to the value written down. Check `<java>/bin/java -version`, and that `java -version` as DSE's OS user and DSE's
start-up configuration still give the Java written down. Unpack the HCD 2.0 tarball (for example into `/opt/hcd`), owned
by the OS user DSE runs as (`cassandra` for a package install). Keep the tarball file on the node until the node is
upgraded: the way back of 3b may need it.

### <a id="s3a"></a>3a. Preflight, before every node (stop on any deviation)

- <a id="s3a-p0"></a>P0. Run `dsepreflight` on the next node, as in section 1 item 0. `READY` (exit 0) only: a blocking
  finding stops (`SSTABLE_WITHOUT_TOC`, which the full repair of item 6 can cause: rewrite as section 1 item 0 says,
  then run P0 again); in the mixed phase a `PENDING_HINTS` warning for DSE's hints files held for upgraded nodes (3b
  step 0 leaves them for HCD 2.0 to deliver) and the `UPGRADED_PEERS` note are expected. A `PENDING_HINTS` warning for
  host ids not in the ring: report it to the upgrade owner; 3b step 0 stops on those files unless the owner approves
  keeping them. A `PENDING_HINTS` warning `cannot list the hints directory <dir>: <error>` is not: the hints files were
  not checked for `HINTS_COMPRESSION`; make the directory readable by the user running the tool and run it again.
- <a id="s3a-p1"></a>P1. `nodetool status` on every node of every data center: every node `UN` in every node's view.
- <a id="s3a-p2"></a>P2. `nodetool describecluster` on every node of every data center, DSE and upgraded alike, under
  `Schema versions`: before the first upgrade one version, listing every node; in the mixed phase the same two on every
  node, the one written down at section 1 item 0 listing exactly the DSE nodes and another listing exactly the upgraded
  nodes; after the last node, one version listing every node (as F1 requires); no `UNREACHABLE` line (a node down, or
  that did not answer in time): stop on one.
- <a id="s3a-p3"></a>P3. `dse -v` gives a release of the same line (6.8 from 6.8.63, or 6.9 from 6.9.19) on every DSE
  node of every data center ([section 1](#s1-release)). With internode TLS on DSE 6.9: on every DSE node, the check by
  hand of section 1, "Internode TLS on DSE 6.9" (in the mixed phase the only check of the key on the DSE nodes other
  than the next one).
- <a id="s3a-p4"></a>P4. `nodetool nodesyncservice status` says `The NodeSync service is not running`, and DSE's
  `cassandra.yaml` has `enabled: false` under `nodesync:`.
- <a id="s3a-p5"></a>P5.
  `find <data_dir> -name '*-Data.db' -not -path '*/snapshots/*' -not -path '*/backups/*' | grep -- '-big-'` prints
  nothing; otherwise run `nodetool upgradesstables` on DSE first.
- <a id="s3a-p6"></a>P6. `nodetool compactionstats` shows no Validation or Anticompaction, and `nodetool netstats` says
  `Not sending any streams`.
- <a id="s3a-p7"></a>P7. `nodetool compatstatus` on every upgraded node: `Storage compatibility mode   : DSE_6_8` (6.8)
  or `DSE_6_9` (6.9), and under `DSE peers` one line per DSE node of every data center (`<address>:<port> release
  4.0.0.<build>, NET_VERSION <n>, DSE <version>`; `NET_VERSION unknown`, with possibly `release unknown` and no `, DSE
  …` part, for a DSE node whose gossip has not reached this node yet: check again); no `<host id>-<ts>-v1.hints` file in
  its hints directory but those for hosts not in the ring that the upgrade owner approved keeping (section 3b step 0).
- <a id="s3a-p8"></a>P8. Every driver pins native protocol V4, and every `cqlsh` that runs `COPY`, as the application
  teams confirmed (appendix C).
- <a id="s3a-p9"></a>P9. Monitoring green (no failed request, no wrong read); DSE's schema version
  (`nodetool describecluster` on a DSE node) is the one written down at section 1 item 0; no upgraded node shows a
  `schema push (ignored)` line in `nodetool compatstatus` (section 0).
- A DSE node restarted during the mixed phase shows the same two schema versions as the other nodes.

### <a id="s3b"></a>3b. The node itself

<a id="s3b-batches"></a>**Batches, before step 0.** With cqlsh connected to this node: `PAGING OFF;` then
`SELECT id, toTimestamp(id), version FROM system.batches;` shows no row older than about two minutes (if older ones
stay, `nodetool replaybatchlog` if DSE's nodetool has it, otherwise wait, and check again).

<a id="s3b-wayback"></a>**A failure after the drain, before HCD 2.0 starts.** If a step fails after the drain (step 2)
and HCD 2.0 has not started on this node since, DSE can start again on its own files. Tie every check to the drain's UTC
time written down at step 2 (HCD 2.0's logs and its marker write UTC, with a `T` between the date and the time).

**Way back 1.** If DSE still runs, stop it (`systemctl stop dse`). Write nothing onto the node yet. If neither the
staged directory (`<hcd>`, whole or in part) nor `/etc/systemd/system/hcd.service` is there, go to way back 4 (a copy
unpacked elsewhere only for a preflight run, such as `/tmp/hcd`, does not count).

**Way back 2.** HCD 2.0 has not started since the drain when all of these hold:
- as root, `TZ=UTC journalctl -u hcd --since "<drain time>"` shows no `Started` line for the unit (`-- No entries --` is
  expected, and any other line needs a look; if the node rebooted and the journal is kept in memory only, rely on the
  other checks);
- `find <directories> -name 'system.log*' -newermt '<drain time> UTC'`, over those of `CASSANDRA_LOG_DIR` and
  `<hcd>/logs` that exist, lists no file, or only files whose last dated line is older than the drain (for a file:
  `grep -E '^(ERROR|WARN|INFO|DEBUG|TRACE) ' <file> | tail -n 1`; `unzip -p` or `gzip -dc` for an archive);
- `<metadata_directory>/dse-upgrade-in-progress` is absent, empty, holds only the line `DSE 6 upgrade in progress` (made
  by hand, appendix A.2), or says `since <timestamp>` earlier than the drain.

If one of these shows a start, copy nothing for way back 3: go to the paragraph after it.

**Way back 3.** On the stopped node, `dsepreflight` as in section 1 item 0 but with `--json
/tmp/preflight-wayback-$(hostname).json`, run from a scratch copy (the staged tarball file unpacked into
`/tmp/hcd-check`, run as `/tmp/hcd-check/tools/bin/dsepreflight` with the Java of the staging), reports no
`NODE_RAN_HCD` and no `COMMITLOG_VERSION`, and `ls <commit log directory>` lists no `CommitLog-6-*` or
`CommitLog-7-*` file (HCD 2.0's segments; the tool does not report those of version 6, which DSE replays); ignore the
other findings. The check does not count if the run printed no `Result:` line (section 3, "Staging, before 3a"), if the
tool exits 2 or reports a `COMMITLOG_VERSION` `cannot list the commit log directory …`, a `COMMITLOG` `no commit log
directory at …`, a `NOT_A_DSE_NODE` (but with `<metadata_directory>/nodes.migrated` present, HCD 2.0 started outside the
mode since the drain: go to the paragraph after way back 3), an `INSPECTION_ERROR` of the commit log or metadata
directory, or an `UNREADABLE_INPUT`: fix the options (for example `--conf-dir`) or the permissions (run it as root or as
DSE's OS user) and run it again; if it still cannot inspect the node, stop and report. If the tarball or the staged
`<java>` is missing, copy it into a scratch directory (the Java as its tarball or unpacked tree, never a package) from
the staging host or another node, with `scp` or `tar | ssh` through the jump host (do not assume `rsync`, or ssh between
production nodes); never copy another node's `<hcd>`, and never write into `<hcd>` or `CASSANDRA_LOG_DIR` (they hold the
evidence).

If way back 2 or 3 shows that HCD 2.0 started since the drain, DSE must not start: handle a refusal as step 4 says and
start HCD 2.0 again; if HCD 2.0 cannot be brought up, stop and report (the way back is then the upgrade owner's
decision).

**Way back 4.** If this node never ran HCD 2.0 before this attempt (no `pre-hcd-<timestamp>` snapshot older than step
1's, and the upgrade owner's records of earlier upgrades name no earlier upgrade of it), remove the marker if it is
empty or holds only `DSE 6 upgrade in progress`. Keep it if it says `since <timestamp>` earlier than the drain, or if it
is empty or holds only `DSE 6 upgrade in progress` and the node ran HCD 2.0 at an earlier upgrade (made by hand after
`Unable to write the DSE 6 upgrade marker`, or left empty after `Unable to write the content of the DSE 6 upgrade
marker`, appendix A.2). If `/etc/systemd/system/hcd.service` exists, put
`/etc/systemd/system/hcd.service.d/rolled-back.conf` in place (`[Unit]` and `RefuseManualStart=yes` on two lines) and
run `systemctl disable hcd`. Remove `/etc/systemd/system/dse.service.d/hcd-upgraded.conf`, run `systemctl
daemon-reload`; `systemctl show -p RefuseManualStart dse` must print `RefuseManualStart=no` and, if HCD 2.0's unit
exists, `systemctl is-enabled hcd` must answer `disabled` and `systemctl show -p RefuseManualStart hcd`
`RefuseManualStart=yes` (never check by starting it). Remove `/tmp/hcd-check` and any copied Java (keep the tarball
file). Check the Java DSE runs with, and the Java that its start-up configuration names, against the values written down
at the staging; if they differ, set them back as the staging says. Then `systemctl enable dse` and `systemctl start
dse`; wait until every node shows this node `UN` and its client port is open (`nodetool statusbinary`; `nodetool
enablebinary` if it is not running). Remove the snapshot of step 1 (`nodetool clearsnapshot -t pre-hcd-<UTC timestamp>`)
and, as root, its copy of DSE's node metadata directory (`rm -r -- <copies>/pre-hcd-<UTC timestamp>`). Report to the
upgrade owner (saying if the node was down longer than section 4's "Time limit"), fix the cause, and upgrade the node
again from the staging, then 3a.

<a id="s3b-step0"></a>**0.** `nodetool disablebinary`, then wait 15 s. List `<hints_dir>/*-v*.hints` and map the host id
at the start of each name with `nodetool status`: files for DSE nodes — wait until they disappear; files for a host id
not in the ring — stop, unless the upgrade owner approves keeping them: they then stay until F2 of section 5 moves them
out of the hints directory with the node stopped (section 5, F1); files for upgraded nodes — leave them for step 3b. If
you stop here, run `nodetool enablebinary`.

<a id="s3b-step1"></a>**1.** `nodetool flush`, then `nodetool snapshot -t pre-hcd-<UTC timestamp>`; copy
`cassandra.yaml`, `dse.yaml` and `cassandra-rackdc.properties` aside. Then copy DSE's node metadata directory, which the
snapshot does not hold, aside under the snapshot's name: as root, in bash, with `m` DSE's metadata directory (the one
holding `nodes/local` and `nodes/peers`, set as `metadata_directory` in step 3) and `<copies>` an absolute path on the
node's own disk, outside DSE's data, commit log, hints, saved caches and metadata directories, apart from section 4's
`<quarantine>` (neither inside the other), the same for every upgrade of the node:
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
It must print `copied:` (it does again when run once more). On "the copy failed" or "differs" (DSE still runs and may
rewrite a file during the copy), `rm -r -- "$c"` and run it again; if it stops again, or on "no … nodes/local":
`nodetool enablebinary`, `nodetool clearsnapshot -t "$snap"` and `rm -r -- "$c"` (if it exists), then stop and report.
Keep the copy as long as the snapshot. The block makes each copy readable by root only; an existing `<copies>` keeps
its mode: make it readable by root only.

<a id="s3b-step2"></a>**2.** DSE's hints for other nodes delivered (no `*-v*.hints` file left but those of step 0 for
upgraded nodes), then `nodetool drain`; check that it succeeded (exit 0 and `DRAINED`); write down its UTC time with
`date -u '+%Y-%m-%d %H:%M:%S'` once it returns (not from DSE's log); stop DSE.

<a id="s3b-step3"></a>**3.** Make sure DSE cannot start on this node again: `systemctl disable dse`, then create
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf` containing
   ```
   [Unit]
   RefuseManualStart=yes
   ```
and run `systemctl daemon-reload`; `systemctl show -p RefuseManualStart dse` must print `RefuseManualStart=yes` (never
check by starting DSE). DSE must never start on a node that runs HCD 2.0: both would use the same files. Check the
staged `<hcd>` and, if a Java was staged, `<java>/bin/java -version`; if either is missing, put it there now from the
tarball files (HCD 2.0 unpacked into `<hcd>`, owned by the OS user DSE runs as; never the Java as a package); only if
that fails, see the way back above. If `/etc/systemd/system/hcd.service.d/rolled-back.conf` exists, remove it. Create
`/etc/systemd/system/hcd.service` (change `User`, `Group` and the paths; keep the `JAVA_HOME` line with the home
directory of the Java HCD 2.0 runs with, and the `PATH` line with its `bin` directory: `<java>` if one was staged,
otherwise the home directory of DSE's own Java; the heap as DSE's, or leave the two heap lines out; create
`CASSANDRA_LOG_DIR`, a directory of its own owned by that user):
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
   Environment=JAVA_HOME=<java>
   Environment=PATH=<java>/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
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
then `systemctl daemon-reload`; do not enable it yet. In HCD 2.0's `conf/cassandra.yaml` (its refusals: appendix A.1),
carry DSE's settings as "DSE settings in HCD 2.0" below says (with `storage_port` as DSE's, the same on every node, with
or without internode TLS; with internode TLS, see "Internode TLS" below) and set these keys where the shipped file
has them (do not add a second copy; uncomment the ones it has commented out, among them the directories and the
`sstable:` block; it names `paxos_variant` only in a comment: add `paxos_variant: v1`, or leave it out, v1 being the
default; `DSE_6_9` below for DSE 6.9, section 2):
   ```
   storage_compatibility_mode: DSE_6_8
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
Set the storage mode of the DSE release before the first start: a start outside the mode imports DSE's node metadata and
moves `<metadata_directory>/nodes` to `<metadata_directory>/nodes.migrated`, where DSE does not find it after a rollback
(section 4 step 5 puts back the copy of step 1). Leave `flush_compression` unset, or set it to `fast` or `table` (the
DSE 6 mode refuses `adaptive` and `none`). `commitlog_compression` and `hints_compression`, if set, name
`LZ4Compressor`, `SnappyCompressor` or `DeflateCompressor` with options DSE supports (appendix A.1). Nothing to add in
`conf/jvm-server.options`: no `-Dcassandra.trie_index_format_version` line (the DSE 6 mode sets `bb` itself and refuses
another value; a line `=bb` is harmless in the mode and is removed at the switch to `UPGRADING`, section 5), no SAI line
(section 2), and no `-Dcassandra.sstable.compression.selector.class` (refused in the mode, appendix A.1). Do not change
the seed list. With several data centers the node keeps the data center and rack DSE recorded (DSE's
`cassandra-rackdc.properties`, `prefer_local` included, with `GossipingPropertyFileSnitch`); with
`Ec2MultiRegionSnitch`, the private and broadcast addresses as DSE had them.

   **Internode TLS** (the same settings on every node of every data center): carry the keys DSE sets in
   `server_encryption_options` under the names HCD 2.0 accepts (`internode_encryption`, `optional`,
   `require_client_auth`, `require_endpoint_verification`, `keystore`, `keystore_password`, `truststore`,
   `truststore_password`, `store_type`, `protocol`, `accepted_protocols`, `cipher_suites`, `algorithm`; where mutual
   internode TLS is required, set `optional: false` (section 0, "Internode TLS and compression")), not the block as it
   is: leave out DSE's `keystore_type` and `truststore_type` (set `store_type` to their value; make both stores of one
   type first if they differ or DSE names only one of them), `enable_legacy_ssl_storage_port` and the keys DSE's file
   sets to no value. Give the stores absolute paths. Carry `ssl_storage_port` with DSE's value. Keep
   `legacy_ssl_storage_port_enabled: false`. Nothing changes on DSE (on DSE 6.9, section 1 set
   `enable_legacy_ssl_storage_port: true`: leave it; if a DSE node lacks it, report to the upgrade owner before this
   upgrade; it can be set in the mixed phase with a restart of that DSE node as "Stopping a node" says). HCD 2.0 refuses
   to start on a key of `server_encryption_options` it does not have, or one set to no value, with its loader's message
   naming the key: remove that key.

   **DSE settings in HCD 2.0.** The preflight does not print them: carry them from DSE's
   `cassandra.yaml`, `dse.yaml` and `cassandra-rackdc.properties` (the copies of step 1).
   * As they are, when DSE sets them: `cluster_name`, `num_tokens`, `initial_token`,
     `allocate_tokens_for_local_replication_factor`, `partitioner`, `seed_provider` (class and `seeds`),
     `listen_address`, `listen_interface`, `broadcast_address`, `rpc_address`, `storage_port`, `ssl_storage_port`,
     `native_transport_port` (the value of `-Dcassandra.native_transport_port=` on DSE's command line when set; never
     `native_transport_port_ssl`: section 1, "One native port"),
     `saved_caches_directory`, `cdc_raw_directory`, `internode_compression`,
     `server_encryption_options.internode_encryption`, `client_encryption_options.enabled`, `system_keyspaces_filtering`
     (HCD 2.0 applies DSE's rules; preflight `SYSTEM_KEYSPACES_FILTERING`). Without `num_tokens` in DSE's file, the
     number of tokens the node owns (`nodetool ring` on DSE): a node does not start with another number than it owns
     (`IDENTITY_MISMATCH` when DSE's file and `nodes/local` differ). The directories are DSE's (above); DSE's defaults
     when its file sets none are `/var/lib/cassandra/data`, `…/commitlog`, `…/hints`, `…/metadata` (`DEFAULTS_ASSUMED`).
   * Renamed: `native_transport_address` -> `rpc_address`; `native_transport_broadcast_address` ->
     `broadcast_rpc_address`; `native_transport_interface` -> `rpc_interface`; `native_transport_interface_prefer_ipv6`
     -> `rpc_interface_prefer_ipv6`.
   * `client_encryption_options`: the keys DSE sets, under the names HCD 2.0 accepts, with the same rules as
     `server_encryption_options` above (DSE's `keystore_type` and `truststore_type` become `store_type`; leave out the
     keys DSE's file sets to no value).
   * DSE-only keys are not carried: HCD 2.0 refuses to start on a key it does not have.

   | DSE | HCD 2.0 |
   |---|---|
   | `authenticator: com.datastax.bdp.cassandra.auth.DseAuthenticator`, `authentication_options.enabled: true` in `dse.yaml` (internal scheme) | `authenticator: PasswordAuthenticator` |
   | `DseAuthenticator`, `authentication_options.enabled: false` | `authenticator: AllowAllAuthenticator` |
   | `authorizer: com.datastax.bdp.cassandra.auth.DseAuthorizer`, `authorization_options.enabled: true` | `authorizer: CassandraAuthorizer` |
   | `DseAuthorizer`, `authorization_options.enabled: false` | `authorizer: AllowAllAuthorizer` |
   | `role_manager: com.datastax.bdp.cassandra.auth.DseRoleManager` (mode internal) | `role_manager: CassandraRoleManager` |
   | another authenticator, authorizer or role manager class | as it is; a non-DSE class needs its jar built against HCD 2.0 in `lib/` (`UNSUPPORTED_AUTH_CLASS`) |
   | no `endpoint_snitch` (DSE runs `DseSimpleSnitch`), `DseSimpleSnitch` or another `com.datastax.bdp` snitch, or `DseDelegateSnitch` without `delegated_snitch` | `GossipingPropertyFileSnitch`, with `dc=` and `rack=` of `nodes/local` (`nodetool status`) in `cassandra-rackdc.properties` |
   | `DseDelegateSnitch` with `delegated_snitch: X` in `dse.yaml`, X in HCD 2.0 | `X`, configured as X needs |
   | a snitch HCD 2.0 has (e.g. `GossipingPropertyFileSnitch`) | the same, with DSE's `cassandra-rackdc.properties`, whose `dc` and `rack` equal `nodes/local` (`IDENTITY_MISMATCH`) |
   | a third-party snitch | the same, its jar built against HCD 2.0 in `lib/`, or `GossipingPropertyFileSnitch` with the `dc`/`rack` of `nodes/local` |
   | `Ec2Snitch` or `Ec2MultiRegionSnitch` (directly or delegated) | the same, with `ec2_naming_scheme=legacy` and DSE's `dc_suffix` line copied as it is (section 1 item 0) |
   | `audit_logging_options` enabled in `dse.yaml` | HCD 2.0's `audit_logging_options` in `cassandra.yaml` (`AUDIT_LOGGING`) |
   | values encrypted with `config_encryption_active: true` | the decrypted values (`CONFIG_ENCRYPTION`) |

   The roles and grants of `system_auth` are kept (`AUTH_CONFIG_CHANGE`), DSE's `DESCRIBE` grants on keyspaces included.

<a id="s3b-step3b"></a>**3b.** Do not delete DSE's hints files: HCD 2.0 delivers them as they are, never rewriting them,
and deletes each once delivered.

<a id="s3b-step4"></a>**4.** Start it and enable it at boot (`systemctl enable --now hcd`). Expected at this first
start: the WARN `Running in storage_compatibility_mode DSE_6_8: the node writes trie bb sstables with numeric
generations and speaks the pre-4.0 dialect with DSE 6 peers` (or `DSE_6_9`, appendix A.1) and, per DSE commit log
segment, the INFO `Deleted DataStax Enterprise 6 commit log segment <file>, read at the start; any mutations of unknown
tables were skipped`. DSE's hints files are delivered as they are: for each, `Finished hinted handoff of file <host
id>-<ts>-v1.hints to endpoint /<peer>: <host id>` and `Deleted hint file <host id>-<ts>-v1.hints` once its target is up;
a file cut in its last record is delivered up to the cut (WARN `Unexpected EOF replaying hints (…)`), then deleted. A
DSE file without its `-Statistics.hints` companion (DSE stopped while writing it) loads silently; its hints are not
counted in the `HintsOnDisk` metric. A DSE file that cannot be delivered stays in place with a WARN (`Left DSE 6 hints
file …`, `Marked DSE 6 hints file … as corrupt, left in place: …`: appendix A.10). Hints for an upgraded node of tables
or columns the node does not know are skipped (hints for a DSE node are in practice sent as DSE wrote them, not decoded)
with the WARN `Skipped <t> hints of unknown tables and <c> of unknown columns in DSE 6 hints file …` (appendix A.10),
and the file is deleted once the rest of it is delivered. A DSE mutation or hint that also writes a DSE-only table of
the same keyspace and partition (a batch over both) is skipped whole, its writes to the known tables included: a
mutation at the commit log replay of this start, the segment still deleted; a hint for an upgraded node at its delivery,
the hints file still deleted once delivered. Those writes are for F3 too. Then `DSE compatibility mode: connecting to
the DSE peers [<peers>] with the pre-4.0 handshake` (logged only when a saved peer is still a DSE node: absent on a
single node and usually on the last node upgraded, which log `No DSE peers found: …`, below); `nodetool status` all `UN`
here and, while a DSE node remains, on a DSE node, `nodetool compatstatus` listing the DSE nodes under `DSE peers` (P7).
With internode TLS, an INFO per listening address `DSE compatibility mode: also listening with TLS only on <address>
(ssl_storage_port) for DSE nodes` (when `ssl_storage_port` differs from `storage_port`), and with `rack` or `dc` and
`require_client_auth: true` the upstream WARN `Setting require_client_auth is incompatible with 'rack' and 'dc'
internode_encryption values. …` (section 0, "Internode TLS and compression"). With internode TLS, a few seconds of
refused connections to a DSE 6.8 node whose version the node does not know yet are harmless (each attempt chooses the
port again, until that node's gossip arrives). If the node refuses to start, look its text up in appendix A.

   Also expected, at this start or at every start, with nothing to do: the WARNs `Guardrails value "" for
   write_consistency_levels_disallowed does not contain "ANY". …` (the shipped guardrail), `Found unknown system
   directory system.range_xfers …` and `… system.nodesync_checkpoints …`, `Ignoring incremental node sync metadata … as
   it is not supported`, `Origin of <n> sstables is unknown or doesn't match the local node; commitLogIntervals for them
   were ignored` (the sstables of DSE's zero-copy streaming), `Unable to determine block size for commit log directory:
   …`, `num_tokens <n> too high. Values over 16 poorly impact repairs and node bootstrapping/decommissioning. …` (when
   DSE's `num_tokens`, which the node keeps, is above 16), `JMX is not enabled to receive remote connections. …` (local
   JMX, which `nodetool` uses), `No DSE peers found: once every node runs this software, delete the DSE upgrade marker
   <path> and restart the node with storage_compatibility_mode UPGRADING` at the start of a node with no DSE node left
   (a single node, or the last node of the cluster: the switch to `UPGRADING` of section 5 then follows) and, for proxy
   grants, the WARN of "Security first", rule 2.

<a id="s3b-step5"></a>**5.** Expected on the DSE 6.8 nodes whose seed list names the upgraded node, once per
reconnection: `WARN ... Seed gossip version is 11; will not connect with that version` (DSE 6.9 does not log it). Not
expected: `ERROR ... Unexpected error while negotiating internode protocol handshake` — report it (except on a node
rolled back to DSE, at most once per upgraded node at its DSE start: section 4, and on every DSE node while a tool of
this software contacts the DSE nodes, such as a refused `sstableloader`: expected).

<a id="s3b-step6"></a>**6.** After a DSE node restarts, an upgraded node can show it `DN` after the DSE node reports
NORMAL: for a few seconds, and up to a few minutes for a DSE seed restarted while every other seed it lists ran HCD 2.0.
Wait until every upgraded node shows it `UN` before the next step. A DSE node that stays `DN` on an upgraded node while
`nodetool gossipinfo` shows it NORMAL with a growing heartbeat: collect `debug.log` of both nodes and report it. Disable
NodeSync on the restarted DSE node again if its `cassandra.yaml` lacks `enabled: false` (section 1 item 3).

<a id="s3b-step6b"></a>**6b.** On a DSE node: `nodetool gossipinfo` shows the upgraded node with `DSE_GOSSIP_STATE ...
"dse_version":"6.8.1"`, and `system.log` shows one `Detected DSE version downgrade of a node to DSE version 6.8.1` WARN
when the first upgraded node appears (none while another upgraded node already runs) and the INFO `Endpoint grouping
range read will be disabled`: both expected; do not wait for the second. With several data centers, the same on the DSE
nodes of every data center. `SELECT peer, dse_version FROM system.peers WHERE peer = '<upgraded node address>'` shows
6.8.1, and drivers that read `system.peers` through a DSE node see it as DSE 6.8.1; keep them pinned to V4. If 6.8.1
cannot be used, start the upgraded nodes with `-Dcassandra.storage_compatibility_mode.dse_version=none` and every DSE
node with `-Ddse.disable_endpoint_group_range_reads=true` (rolling restart), otherwise SAI queries coordinated by DSE
fail. In `nodetool gossipinfo` on an upgraded node, `X_11_PADDING` and `X2` to `X7` (DSE's states), and in DSE's
`system.peers` the old `server_id`, `jmx_port`, `storage_port_ssl` and `native_transport_port_ssl` of an upgraded node,
are expected.

<a id="s3b-step6c"></a>**6c.** At any point of the mixed phase (a condition to watch for): an upgraded node shows
another upgraded node `DN` for minutes while `nodetool gossipinfo` there shows it NORMAL with a growing heartbeat. Not
expected. Collect `debug.log` of both nodes first. Only while every other node shows every node `UN`, restart the
upgraded node that shows the other `DN`, as in "Stopping a node", and wait until every node shows every node `UN`. While
it is down, requests that need it as a replica can fail. If the view stays after the restart, stop and report. Report it
with the logs in every case.

<a id="s3b-step7"></a>**7.** Gate before the next node: P1 and P2 on every node of every data center; table counts at
ALL and, with several data centers, at `LOCAL_QUORUM` through a node of each data center (all equal); P7 on the new node
with one `DSE peers` line per remaining DSE node of every data center; no `Unexpected error while negotiating internode
protocol handshake` on any DSE node since step 0 (other than those section 4 expects on a rolled-back node, and those of
a tool of this software that contacted the DSE nodes, such as a refused `sstableloader`); monitoring green in every data
center, with only this node briefly unavailable; the hints check of "Expected load during the mixed phase" below on
every DSE node of every data center; on the new node, once an SAI-indexed table has been flushed there (`nodetool flush
<keyspace> <table>`), the SAI check of section 2. Wait at least one minute before the next node.

<a id="s3b-auth-start"></a>**Starting an upgraded node while other replicas are down.** The startup check of the DSE
access controls reads this node's own replica of `system_auth.role_permissions` and the schema, once, before the node
joins: it waits for no other node (the start itself needs one live node to gossip with, a seed: with every other node
down a node that is not a seed fails with `Unable to gossip with any peers`), and the other replicas are covered by the
preflight of every node (hence no grant change after it, "Security first", rule 4). Logins through the node read roles
at `auth_read_consistency_level` (`LOCAL_QUORUM` by default) and fail while too few replicas of its data center are up
(section 1 item 7).

<a id="s3b-seeds"></a>**Seeds.** Do not change seed lists during the mixed phase; upgrade the seeds last (with several
data centers, the seeds of each data center last in it). After a DSE seed restarts, wait for `UN` in every upgraded
node's view before the next node. A DSE node that does not finish starting because it cannot gossip with its seeds
(`Unable to gossip with any peers`, after about 60 s): report it and keep it stopped. A DSE node that is not a seed,
started or rolled back while every seed it lists runs HCD 2.0, aborts its start (`Unable to gossip with any peers`) if
none of those seeds answers: check every node's seed list at step 4b of the order of work and report one that names only
seeds of data centers that come earlier in the order to the upgrade owner before the first upgrade.

<a id="s3b-load"></a>**Expected load during the mixed phase.** Upgraded nodes answer DSE's schema pulls with no schema
and count them in `nodetool compatstatus` (`schema pull (answered with no schema)`): a few per DSE node at each node
start; upgrade large clusters without long pauses. DSE keeps the hints it holds for an upgraded node until that DSE node
is itself upgraded or the upgraded node is rolled back (a node rolled back keeps, the same way, the hints it holds for
nodes still on HCD 2.0: section 4), and, from DSE 6.8.65 and 6.9.23 with DSE's defaults, stops writing hints for it
about three hours (`max_hint_window_in_ms`) after the oldest it holds, usually from that node's stop for its upgrade;
past that, a write through a DSE coordinator that times out on that node reaches it only with read repair or F3 (reads
at `QUORUM` are not affected; at `ONE` or `LOCAL_ONE` served by that node they can miss it). On every DSE node of every
data center, at each gate of step 7 and at the end of a rollback, check the hints directory and its free space, with the
host id of each upgraded node from `nodetool status`:
```
du -sh <hints_dir>
ls -l <hints_dir> | grep -E ' <host id>-[0-9]+-v[0-9]+\.hints$'
df -h <hints_dir>
```
A size that keeps growing fast between checks, or a file system short of space: report it to the upgrade owner. Do not
change `max_hint_window_in_ms`, `hint_window_persistent_enabled` or `hints_compression` on DSE during the upgrade (a
rolling restart).

<a id="s3b-hints"></a>**Hints to DSE nodes.** On each upgraded node watch `system.log` for this WARN (at most every 10
minutes per DSE node):
```
Hints not acknowledged by DSE node <node>: <n> in file <file>; the file is sent again from the first page not acknowledged. If this repeats with the node up, not overloaded and reachable over a stable connection, and NodeSync off on DSE 6 nodes, it may be failing to apply a hint, which holds back the hints to that node until that hint is applied or expires
```
A page of hints is not acknowledged when DSE answers a hint in it with a failure (it could not apply it: a column it
does not know, a mutation too large for its commit log, another write error), or gives no answer in time: the DSE node
is down or overloaded, the connection is unstable, NodeSync runs on it, the message timed out before DSE handled it, or
its write hangs. DSE acknowledges a hint it drops: one of a table it does not know, one whose values fail validation, an
expired or truncated one, and, only with `reject_out_of_token_range_requests: true` (`false` by default), one for a
range the node does not own; with the default it stores that hint again for the current replicas and acknowledges it.
The file is sent again from that page until its hints are applied or expired. Once is harmless. If that DSE node logs
`Cannot write message READS.NODESYNC ... to legacy node`, NodeSync runs there: turn it off on every DSE node as section
1 item 3 says, and the file finishes; do not truncate its hints. Otherwise, repeating across 10-minute periods for the
same file: check that DSE node (down or overloaded: `nodetool status`, `nodetool tpstats` and `system.log` on it) and
the messaging log of the upgraded node. With both nodes and the connection between them healthy, DSE may be failing to
apply a hint of the file (its `system.log` says why: the ERROR `Unexpected error during execution of request …` with a
stack trace, or a WARN): that hint and the hints after it, to that node, wait until it is applied or expires (the
smallest `gc_grace_seconds` of its tables, capped by `-Dcassandra.maxHintTTL`), or until that DSE node is upgraded.
Report it to the upgrade owner. Giving up those hints is the upgrade owner's decision: `nodetool truncatehints
<address>` on the upgraded node deletes every hint it holds for that node, not only that file's, except a file being
sent or written at that moment: check with `ls <hints_dir>` that the files for that host id are gone, and run it again
if one is left; their writes that reached at least one replica come back only with a repair (a write acknowledged at
consistency `ANY` only by the hint is lost with it): HCD 2.0 refuses a repair on a node in the DSE 6 mode, and on a node
outside it while it still knows a DSE peer, so that repair is F3's.

<a id="s3b-hint-files"></a>**Hints files of an upgraded node.** In the DSE 6 mode an upgraded node writes its hints
files at version 1 (`<host id>-<ts>-1.hints`), which DSE delivers after a rollback, with the compression of
`hints_compression` if it is set (appendix A.1 lists what the mode accepts). A hint those files cannot hold (a deletion
or expiration time after 2038, or a hint larger than the hints buffer takes) is not stored, counted in `nodetool
compatstatus` (as `hint DSE 6 cannot read` or `hint larger than the hints buffer takes`) and logged at WARN, at most
once a minute for each reason: `DSE 6 compatibility mode: a hint for <host ids> of <tables> was not stored: <reason>;
repair the tables`. The write reaches those nodes only by a repair: F3 covers it. In practice only a hint too large is
refused: the coordinator caps or refuses a TTL past 2038, and a hint is too large when, serialized for DSE 6, it is
above the larger of `max_mutation_size` and 16 MiB, less a few bytes. A write at consistency `ANY` whose only hint is
refused this way is not acknowledged: the client sees a write timeout. A replayed batch with such a hint writes no hint:
it stays in the batchlog and is replayed again once a replica it missed is up or has left the ring, until its mutations
reach their replicas or it expires, with the WARN (at most once a minute) `DSE 6 compatibility mode: batch <id> is kept
in the batchlog and replayed again until its mutations reach their replicas or it expires: …`; a kept batch that reaches
the end of the smallest `gc_grace_seconds` of its tables first is removed, not counted as replayed, with the WARN `DSE 6
compatibility mode: batch <id> kept in the batchlog is removed at the end of its gc grace before its mutations reached
<replicas>; repair the tables <tables>`: F3 repairs it.

<a id="s3b-tools"></a>**Offline sstable tools** on an upgraded node (`sstabledump`, `sstablemetadata` and the others of
`<hcd>/tools/bin`): run them with HCD 2.0's `conf/cassandra.yaml`, the one of the DSE 6 mode, so that the transaction
logs they write are named for DSE. A client that writes sstables and reads no `cassandra.yaml` (`CQLSSTableWriter`)
writes what the mode writes only with `-Dcassandra.client.storage_compatibility_mode=DSE_6_8` (or `DSE_6_9`).
`sstableloader` streams existing files: during the upgrade an upgraded node refuses each of its stream sessions, and a
DSE node may accept it (section 1 item 5, appendix A.7). `CQLSSTableWriter` run with the property computes an
expiration as an upgraded node does: by default it refuses a TTL that expires after 2038-01-19T03:14:06+00:00, and caps
it at that date with `-Dcassandra.expiration_date_overflow_policy=CAP` (section 5, "TTLs past 2038"). The tools and the
property follow every mode: after the switch to `UPGRADING` and to `NONE`, run the tools with the node's
`cassandra.yaml` and set the property to the node's mode.

Some reads are refused by an upgraded coordinator in the DSE 6 mode, until the switch to `UPGRADING` (map-entry range
predicates and the other features of appendix A.8), although DSE accepts them. A filtered read above CL ONE that
involves a DSE replica can miss a row whose values were written by separate partial updates, as on DSE. Serial reads
under contention: section 0.

## <a id="s4"></a>4. Rolling a node back to DSE

<a id="s4-time"></a>**Time limit.** The node is down from its drain (step 4) until DSE starts: keep that under the hint
window of the other nodes (3 h by default). From DSE 6.8.65 and 6.9.23, if the node ran HCD 2.0 for more than about
three hours, the DSE nodes already stopped hinting it, and those writes wait for a repair, which is refused during the
mixed phase: F3, or, with the upgrade abandoned and every node on DSE, the repair on DSE of section 0. After the last
rollback (no node left on HCD 2.0), repair on DSE as soon as P1 holds on every node after DSE starts (only after the
restart of every DSE node at the end of this section): `nodetool repair -full -pr` and `nodetool repair -full -pr
system_distributed` on every node in turn (with several data centers, one data center after the other), with the
NodeSync flags still off. Every command must exit 0; a failed one is run again, whole, on its node, with P1 on every
node.

<a id="s4-ways"></a>**Two ways back.** The *rollback in place* is the way back: DSE starts on the files HCD 2.0 left in
the DSE 6 mode, and nothing is restored. DSE reads the sstables, the system tables (`system.paxos` and `system.batches`
included), the schema and the truncation records in `<metadata_directory>/nodes/local`; it replays HCD 2.0's commit log
segments (`CommitLog-6-<id>.log`) and delivers its hints files (`<host id>-<ts>-1.hints`) to the nodes that run DSE. The
rows of DSE's incremental repair sessions in `system.repairs`, which HCD 2.0 deletes at its first start (WARN `Unable to
load malformed repair session <id>, removing`, once for each: they lack a column HCD 2.0 needs), stay deleted: DSE no
longer knows those sessions. The snapshot of section 3b step 1 is not used. The *rollback from the snapshot*, steps 0 to
6 and "Then restore and start DSE" below, restores the `system` and `system_schema` tables from that snapshot; it is the
fallback, taken only when:
* `<metadata_directory>/nodes/local` is missing (HCD 2.0 started on the node outside the mode, section 3b step 3: step
  5 puts back DSE's node metadata), checked before anything else (step 1 of the rollback in place);
* DSE does not start in place, or logs at its start an ERROR that "What to expect in the logs at DSE's start" does not
  list: if DSE runs, `nodetool replaybatchlog` on it and the check of step 0 below, then stop it (as "Stopping a node"
  says), and report; with the upgrade owner's go-ahead, take the rollback from the snapshot as "After a start in place
  that failed" says;
* the first start of HCD 2.0 exited on an sstable DSE's streaming wrote in part (section 6, "The first start exits");
* or the upgrade owner decides so.

Neither way removes what HCD 2.0 wrote outside the mode: the file check of the rollback in place (step 4 there) and of
step 5 below stops on it (appendix A.2).

<a id="s4-inplace"></a>**The rollback in place.**
1. <a id="s4-ip1"></a>Before anything else: `<metadata_directory>/nodes/local` exists. If not, take the rollback from
   the snapshot, all its steps. Then steps 0 and 1 below: the batches, then `nodetool disablebinary` and the wait of
   15 s.
2. <a id="s4-ip2"></a>The hints for the nodes that run HCD 2.0: DSE does not deliver hints to a node that runs HCD 2.0,
   so this node delivers them before it leaves. Find the host ids of those nodes (`nodetool status` gives every host
   id; `nodetool compatstatus` lists the DSE peers, the other nodes run HCD 2.0). Repeat every 10 s, for up to 10
   minutes, until `ls <hints_dir>` shows no `<host id>-<ts>-1.hints` file for any of them; for the files that remain,
   step 3 below, for those targets only. A file still left for such a node stays on this node after the rollback, and
   DSE delivers it once that node runs DSE again (its own rollback); until then its writes reach that node only if
   they reached another replica, with the repair of "Time limit" (or F3). The files for DSE nodes stay: DSE delivers
   them.
3. <a id="s4-ip3"></a>Step 4 below: the drain, the stop, `systemctl disable hcd` and the drop-in `rolled-back.conf`. A
   hints file that appears after the stop stays: DSE delivers one for a DSE node, and one for a node that runs HCD 2.0
   is handled as the files that remain at the end of step 2. If the drain does not end with `DRAINED` (a failed copy of
   the truncation records, appendix A.10, is one cause) and the cause cannot be fixed, `systemctl stop hcd` and go on as
   for a node that cannot be drained, below; step 4 of this list copies the records. If HCD 2.0 no longer runs (it
   stopped on an error, or the host restarted) and cannot be drained, do not start it again: `systemctl disable hcd` and
   the drop-in, then go on (without the drain, the DSE nodes are restarted once DSE runs on this node, before the checks
   of the restore: section 4, "After the last rollback"); DSE replays the commit log HCD 2.0 left and the batches it
   kept in `system.batches`, the hints files it left for nodes on HCD 2.0 wait as step 2 says, and the time limit runs
   from the stop. A `TRUNCATE` that HCD 2.0 had not acknowledged when it stopped can be only in its commit log, which
   step 4 does not read: run it again on DSE after the rollback (appendix A.7).
4. <a id="s4-ip4"></a>With HCD 2.0 stopped and DSE not started, as root, from `<hcd>`, with the options of way back 3
   (section 3b) that find DSE's files: `dsepreflight --truncation-records` copies into `nodes/local` the truncation
   records HCD 2.0 keeps in `system.local` that DSE's file lacks (a crash right after a `TRUNCATE`, or a failed copy,
   appendix A.10, leaves it without one). It must exit 0 and print `Nothing to copy: <file> holds every record of
   system.local` or `Copied <n> record(s) into <file>:` with one line per table id. A write of `nodes/local` that DSE
   did not finish is completed first as DSE completes it at its start, with the line `An interrupted write of DSE left
   <file>.old: put back in place of <file>, <file>.txn deleted, as DSE does at its start`. A line `Note: <commit log
   directory> holds <n> commit log segment(s) of HCD 2.0, …` is expected after a stop without a drain (step 3). Then
   `ls -l <metadata_directory>/nodes/local` shows DSE's OS user as its owner, as before the run (the tool keeps the
   owner and the mode of the file). On exit 2 (`the truncation records were not copied: <reason>`), do not start DSE:
   fix the reason and run it again (`… accepts connections, so HCD 2.0 or DSE runs on this node: stop it first`: stop
   the one that runs); if it cannot be fixed, stop and report (DSE would apply writes from before a `TRUNCATE`,
   appendix A.7). Then `dsepreflight` as in way back 3, with
   `--json /tmp/preflight-files-$(hostname).json`, reports no `SSTABLE_FORMAT`, no `COMMITLOG_VERSION`, no
   `NON_DSE_HINTS`, no `TRUNCATION_RECORDS`, no `HINTS_DAMAGED` and no `HINTS_UNVERIFIED`; ignore its other findings
   (`NODE_RAN_HCD`, `PENDING_HINTS` for the hints files that stay, `HINTS_TRUNCATED`: a file a crash cut, of which DSE
   delivers the hints before the cut, logging WARN `Unexpected EOF replaying hints (<file>), likely due to unflushed
   hint file on shutdown; continuing`, then deletes it; the writes of the others come back with the repair, and the
   others) and the exit 1 they can cause; the run counts only as way back 3 says. If it reports one of the first three,
   HCD 2.0 or an offline tool ran outside the mode: stop and report (appendix A.2); `TRUNCATION_RECORDS`: run
   `--truncation-records` again; `HINTS_DAMAGED`: report it; with the upgrade owner's go-ahead, move each file it names,
   with its `.crc32` and `-Statistics.hints` companions, out of the hints directory, then run the check again: its
   writes that reached another replica come back with the repair of "Time limit" (or F3), those acknowledged at
   consistency `ANY` only by the hint are lost; without the go-ahead, stop and report: DSE fails at its start on such a
   file, which the rollback from the snapshot keeps too. `HINTS_UNVERIFIED`: the check could not read the file here,
   which does not make it damaged; run the check again as the user HCD 2.0 runs as (or root), on a host where the
   compressor of the files loads and with a heap that holds their blocks; if it stays, stop and report, and move the
   file out as for `HINTS_DAMAGED` only with the upgrade owner's go-ahead.
5. <a id="s4-ip5"></a>Remove what DSE must not load (paths relative to DSE's base data directory, `/var/lib/cassandra`
   for a package install): `saved_caches/*` (HCD 2.0's caches), `metadata/nodes/.imported-by-hcd`,
   `metadata/nodes/.hcd-import-marker.tmp` and `metadata/nodes/local.txn` (a write of HCD 2.0 that a crash cut). Delete
   `system/_paxos_repair_state/` from each data directory: DSE accepts LWT proposals without updating it, and an upgrade
   of the node later that found it would not rebuild its record of the Paxos proposals left uncommitted, which the Paxos
   repair before the switch to Paxos v2 relies on. Keep everything else: the commit log segments `CommitLog-6-*.log`
   (DSE replays them at its start, then deletes them), the hints files with their `.crc32` and `-Statistics.hints`
   companions (HCD 2.0's `*-1.hints` and DSE's own `*-v1.hints`), the `bb` sstables, the system tables,
   `metadata/nodes/local` and `metadata/nodes/peers`, the directories of HCD 2.0's own system tables (DSE does not load
   them; HCD 2.0 uses them again if the node is upgraded again), and the transaction logs `bb_txn_compaction_<id>.log` a
   drain or a crash left (DSE completes them at its start). Then the check of the transaction logs `bti-*_txn_*.log` of
   "Then restore and start DSE" below, without `-not -path '<quarantine>/*'`. Restore DSE's configuration; remove
   `/etc/systemd/system/dse.service.d/hcd-upgraded.conf`; `systemctl daemon-reload && systemctl enable dse`; start DSE.
   With internode TLS on DSE 6.9 and without DSE's legacy TLS port: T0 before starting DSE, T1 to T3 as soon as it has
   started. With several data centers, finish this node's data center before any other (section 3). After the last
   rollback, every DSE node is restarted before any repair or other operation, and after the rollback of a node that HCD
   2.0 left without a completed drain, or after which the sign shows, the DSE nodes are restarted once DSE runs on it,
   before the checks of the restore in step 6, after its check of the start's log lines (the end of this section).
6. <a id="s4-ip6"></a>At DSE's start, `system.log` shows `Replaying <commit log directory>/CommitLog-6-<id>.log` and
   `Log replay complete, <n> replayed mutations` (WARN `Skipped <n> mutations from unknown (probably removed) CF with id
   <id>` for HCD 2.0's own system tables is expected), then the lines of "What to expect in the logs at DSE's start";
   report any other ERROR. No Paxos read is needed: `system.paxos` stays as HCD 2.0 left it, and DSE reads it. Then,
   after the early restarts of the DSE nodes where "After the last rollback" below calls for them, the checks of the
   paragraph "Then (SAI: …" below, and `ls <hints_dir>` on this node until no `*-1.hints` file for a node that runs DSE
   is left (DSE delivers them once their targets are up; a target down for good: as step 3 says for its hints); those
   for nodes that run HCD 2.0 stay, as step 2 of this list says. A file for a node rolled back after this node can stay
   with the ERROR `Exception in thread Thread[HintsDispatcher:<n>,1,main]`, cause `java.lang.IllegalArgumentException:
   serializedSize() called with non-matching version <version>`, in this node's `system.log`: DSE kept the messaging
   version it used with HCD 2.0 for that node; the file is delivered after the next restart of this node, behind the
   restart gate below (the early restarts, or those after the last rollback, included). The node can be upgraded again
   later with section 3 (a new snapshot).

<a id="s4-failed"></a>**After a start in place that failed.** DSE is stopped, and HCD 2.0 stays stopped and disabled
(the rollback in place up to its step 5 is done). If DSE still ran, `nodetool replaybatchlog` and the check of step 0
ran on it before its stop: the restore replaces `system.batches`, so a batch DSE still kept at its stop is lost, with
the atomicity of its writes. Take the rollback from the snapshot from step 5, with these
differences. Steps 0 to 4 do not apply. Step 5 finds `nodes/local` in place, so its block puts nothing back and stops
with `… nodes/local exists`, expected here: go on with the rest of step 5. Its `--paxos-rollback` run prints
`Precondition, not verified by the tool: HCD 2.0 stopped after a successful drain, DSE not started`; here it compares
with the snapshot the `system.paxos` sstables HCD 2.0 and DSE left, and its reads are run as written: what DSE accepted
since its start and did not flush is in DSE's own commit log segments `CommitLog-680-<id>.log`, which stay, and DSE
replays them at its next start over the restored tables, with every other write it took since its start in place. The
restore below removes the `CommitLog-6-*.log` segments: one is left only when DSE stopped before replaying it (no `Log
replay complete` line in its `system.log` since the start in place); the writes it holds that only this node
acknowledged (consistency `ONE`, `LOCAL_ONE` or `ANY` while the other replicas were down) are lost with it, the others
come back with the repair of "Time limit" (or F3). Then step 6, the restore and DSE's start as written.

<a id="s4-snapshot"></a>**The rollback from the snapshot.** Prepare steps 0 to 6 (the tool, the files, a DSE
coordinator for step 6) before step 1.

<a id="s4-hints"></a>**First drain the hints DSE cannot deliver.** HCD 2.0's hints files in the DSE 6 mode
(`<host id>-<ts>-1.hints`) and DSE's own (`-v1.hints`) stay for DSE, which delivers them to the nodes that run DSE (a
DSE file not yet delivered, in whole or in part, may have some of its hints delivered twice); DSE does not deliver
hints to a node that runs HCD 2.0, so steps 2 and 3 deliver first the `-1.hints` files for those nodes, as step 2 of
the rollback in place says. A `-2.hints` file comes only from a run of HCD 2.0 outside the mode; DSE never delivers
it, and the rollback deletes it: steps 2 and 3 deliver such files first too.

<a id="s4-step0"></a>**0.** Before closing the client port, with cqlsh on this node: `PAGING OFF;` then
`SELECT id, toTimestamp(id), version FROM system.batches;` shows no row older than about two minutes (else
`nodetool replaybatchlog`, and check again). It fails while a batch is kept for its version, or at a batch that cannot
be decoded, and names the batch (section 6): save it, and delete it only once its writes are found on their replicas or
the upgrade owner accepts their loss; a repair restores only the writes that reached at least one replica.

<a id="s4-step1"></a>**1.** `nodetool disablebinary`, then wait 15 s.

<a id="s4-step2"></a>**2.** Repeat every 10 s, for up to 10 minutes, until `ls <hints_dir>` shows no
`<host id>-<ts>-2.hints` file and no `<host id>-<ts>-1.hints` file for a node that runs HCD 2.0 (step 2 of the
rollback in place); a DSE `<host id>-<ts>-v1.hints` file left in place (appendix A.10) stays for DSE.
`nodetool listpendinghints` is not a reliable check: it does not count the file still being written.

<a id="s4-step3"></a>**3.** If files remain: a target that is down, start it; a paused dispatch (not shown by nodetool),
`nodetool resumehandoff`; a DSE target that is up: if `Hints not acknowledged by DSE node` repeats for it, handle it as
section 3b, "Hints to DSE nodes", says (giving up its hints is the upgrade owner's decision: `nodetool truncatehints
<address>` deletes every hint this node holds for that target, except a file being sent or written at that moment: check
with `ls <hints_dir>` that the files for that host id are gone, and run it again if one is left). The `-2.hints` files
still left (targets down for good, host ids not in the ring) are deleted by the restore below: their writes that reached
at least one replica, like those of hints given up, return only with a repair (a write acknowledged at consistency `ANY`
only by the hint is lost), on DSE after the last rollback ("Time limit"), or F3 if the upgrade goes on; the `-1.hints`
files still left for nodes on HCD 2.0 stay, as step 2 of the rollback in place says. Then continue.

<a id="s4-step4"></a>**4.** `nodetool drain`, check that it succeeded (exit 0 and `DRAINED`), then
`systemctl stop hcd && systemctl disable hcd`. The drain also sends each DSE node that is up the messaging version of
DSE for this node, for its start on DSE: with DSE nodes up, HCD 2.0's `system.log` shows for this drain the INFO `Sent
NET_VERSION <version> to the live DSE peers [<peers>] before the shutdown, and each took it: …`. With the WARN `Sent
NET_VERSION <version> to the live DSE peers [<peers>] before the shutdown, and [<peers>] did not confirm it: …`, `Sent
no NET_VERSION before the shutdown: the DSE peers [<peers>] are down, …` or `Could not send a DSE NET_VERSION to the DSE
peers before the shutdown; the drain goes on`, or without any of these lines, handle this rollback as one without a
completed drain ("After the last rollback" below). A DSE node that is down at the drain is not sent the version and is
named in one of those WARNs, so the log alone tells: no `nodetool status` check is needed before the drain. With a DSE
node that does not answer, the drain waits up to `request_timeout` before it goes on. A hints file that appears after
the stop is handled as step 3 says for the files still left. If the drain does not end with `DRAINED` and the cause
cannot be fixed (a failed copy of the truncation records, appendix A.10, is one cause):
`systemctl stop hcd && systemctl disable hcd` all the same; step 5 copies the records, and the writes the drain did not
flush are lost with the `CommitLog-6-*.log` segments the restore removes, but for those that reached another replica,
which come back with the repair of "Time limit" (or F3); the DSE nodes are restarted once DSE runs on this node, before
the checks of the restore ("After the last rollback" below). Then create
`/etc/systemd/system/hcd.service.d/rolled-back.conf` (`[Unit]` and `RefuseManualStart=yes` on two lines), then run
`systemctl daemon-reload`; `systemctl show -p RefuseManualStart hcd` must print `RefuseManualStart=yes` (never check by
starting it). The time limit runs from the stop.

<a id="s4-paxos"></a>**Then protect the node's Paxos rounds and commits, before DSE starts:** the restore replaces
`system.paxos` with the snapshot's, which can lose a value a quorum accepted, bring back an old proposal, or drop a
commit that keeps another replica's older proposal from replaying.

<a id="s4-step5"></a>**5.** With HCD 2.0 stopped after a successful drain and DSE not started (or stopped after a start
in place that failed, as "After a start in place that failed" says, or a first start of HCD 2.0 that exited, section
6, or a drain that failed, step 4), as root: if `<metadata_directory>/nodes/local` is
missing, HCD 2.0 started on this node outside the mode (section 3b step 3) and moved DSE's node metadata to
`nodes.migrated`, with the truncation records it had copied into `nodes/local` while it ran in the mode. Put back that
directory, or, without a `nodes.migrated/local`, the copy that section 3b step 1 made with the newest
`pre-hcd-<timestamp>` snapshot (the one the restore below uses), with the same `<copies>`; what HCD 2.0 left (`nodes/`,
if any, and `nodes.migrated`) is moved next to the copy, never deleted, and the put back is a copy of it:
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
   else
     s="$c/nodes"; [ -f "$c/nodes.migrated/local" ] && s="$c/nodes.migrated"
     if ! cp -a "$s" "$m/nodes"; then echo "STOP: the copy back failed"
     elif [ "$(l "$s")" != "$(l "$m/nodes")" ] || ! diff -r "$s" "$m/nodes"; then echo "STOP: $m/nodes differs from $s"
     else echo "put back from $s: $m/nodes"; l "$m/nodes"; fi
   fi
   ```
It must print `put back from`. On "the copy back failed" or "differs from", `rm -r -- <metadata_directory>/nodes` (a
copy of what was put back) and run it again; on any other `STOP`, stop and report. Then, at every rollback and before
the restore below (which replaces `system.local`), `dsepreflight --truncation-records` as step 4 of the rollback in
place says, with the same exits and the same `ls -l` check: it copies into `nodes/local` the truncation records HCD 2.0
saved in `system.local`, those of a run outside the mode included, and refuses `system.local` of another host id than
the file put back. Then check that HCD 2.0 left no file DSE cannot read, which this section does not remove:
`dsepreflight` as in way back 3 (section 3b), run from `<hcd>` with `--json /tmp/preflight-files-$(hostname).json`, must
report no `SSTABLE_FORMAT` and no `COMMITLOG_VERSION` but one that counts only version 7 (the segments of the drain of a
run outside the mode, removed below); ignore its other findings but `HINTS_DAMAGED` and `HINTS_UNVERIFIED`, and the exit
1 they can cause; the run counts only as way back 3 says. If it reports one of the first two, stop and report: such a
rollback also needs those files dealt with, which this section does not do (appendix A.2 names the choices for the
sstables; for a commit log segment, stop and report). `HINTS_DAMAGED`: the restore keeps the hints files, and DSE fails
at its start on such a file; handle it as step 4 of the rollback in place says: move it with the upgrade owner's
go-ahead, then run the check again, else stop and report. `HINTS_UNVERIFIED`: handle it as step 4 of the rollback in
place says. Then, before the restore below, run the preflight tool of the required build in its rollback mode, with the
Java of the staging:
   ```
   <hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql \
       --json /tmp/paxos-$(hostname).json
   ```
It lists the partitions with an open round, and every partition whose commit the snapshot lacks (a live LWT commit at a
later ballot than the snapshot holds for the partition, within the TTL of `system.paxos`, and, to be safe, one it cannot
compare with the snapshot; a read keeps such a commit only where another replica of the quorum that answers it holds
it), with one serial read each, and writes three files: `/tmp/paxos-reads.cql`, `/tmp/paxos-reads-local-serial.cql` and
`/tmp/paxos-reads-after-start.cql` (step 6). It finds DSE's files as in section 1 item 0, or pass `--conf-dir`,
`--cassandra-yaml`, `--dse-home`, `--dse-yaml`, `--rackdc`, `--data-dir` or `--metadata-dir`. With several
`pre-hcd-<timestamp>` snapshots (always after an earlier rollback and re-upgrade), pass
`--snapshot pre-hcd-<timestamp>`, the newest, which the restore uses. A run after the restore exits 2 with
`no system sstable of the data directories [<dirs>] lies outside the snapshot <tag>`: undo the restore (below), then run
the tool again; it does not see a partial (interrupted) restore: undo that before the run. Exit 2 otherwise: fix and run
again. Use the reads only from a run that exited 0 or 1 and whose `Snapshot: <tag>` line names the snapshot the restore
takes: an exit 2 can leave the files of an earlier run, or a part of this run's. Exit 0: go to step 6. Exit 1: read the
report and run again with the options its problems call for, until only entries that need a decision are left (each run
rewrites the three files):
   * a keyspace with replicas outside this node's data center (also one whose replication names a data center without
     nodes): pass `--serial-consistency <keyspace>=SERIAL` or `=LOCAL_SERIAL` (`*=<level>` for the others), the level
     the application uses, never the other;
   * `this node's data center is unknown: …`: pass `--dc <name>`; `--dc <dc> but … records data center <dc'>`: check
     `--dc`; a keyspace with no replica here although the node holds its Paxos state: check the replication and the
     data center;
   * `cannot read nodes/local: … (<dir>): the data centers are unknown` (or `nodes/peers`): pass `--serial-consistency
     <keyspace>=<level>` for the keyspaces whose replicas may span data centers; if the file cannot be read for its
     permissions, run the tool as root or as the user DSE runs as. This entry keeps exit 1: once every read is named, go
     to step 6, and do not start DSE before every read has succeeded;
   * `cannot read cassandra.yaml …` (DSE's default directories assumed): pass `--conf-dir` or `--cassandra-yaml`, or
     `--data-dir` and `--metadata-dir`; `no system/paxos-<id> in the data directories …`: check `--data-dir`;
   * an open proposal that cannot be protected (replication factor 1, step 6) keeps exit 1: accept that its Paxos state
     is lost at the rollback, or do not roll back;
   * a partition to handle by hand because the quorum of the keyspace's replication factor is above the replicas a read
     can reach (a factor above the number of nodes, for example): `… QUORUM needs <q>, and <m> are up without this node`
     (`LOCAL_QUORUM` at `LOCAL_SERIAL`; with 2 replicas `…, and 2 exist`): where the quorum is no more than the replicas
     that exist (at `LOCAL_SERIAL`, those of this data center) and they are of an even number, run the partition's read
     (`select` in the JSON) at its serial consistency through this node once DSE runs on it, with every other replica
     up, as for `/tmp/paxos-reads-after-start.cql`; with an odd number (a round with this node can then miss the other
     replicas of a round it took part in), or where the quorum is above them (no serial read can succeed), the commit
     is lost at the rollback: accept it, or do not roll back;
   * `EverywhereStrategy` at `LOCAL_SERIAL` with an odd number of replicas in this data center whose quorum an upgraded
     node cannot reach without this node: `…: run the read before DSE starts through a DSE 6 node of data center <dc>
     (DSE 6 needs <q> of the <r>); without one, the round cannot be protected`: run the partition's read (`select` in
     the JSON) at `LOCAL_SERIAL` through a DSE node of this data center before DSE starts here; without one, accept
     that its Paxos state is lost at the rollback, or do not roll back;
   * an sstable of `system.paxos` that cannot be read or listed: check it by hand as in the next entry; the snapshot
     without `system/paxos-<id>/snapshots/<tag>`: check that the snapshot is complete before the restore;
   * an sstable the tool cannot read (a `big` one included), or a partition to handle by hand (the report says why; a
     table in no schema was dropped and needs no read): run HCD 2.0's `tools/bin/sstabledump` on a copy of that
     sstable's files. A row is open when `proposal_ballot` is set (not deleted) and `most_recent_commit_at` is absent or
     older, comparing the 60-bit timestamps of the time UUIDs (for example Python's `uuid.UUID(<ballot>).time`), never
     their text; a row with neither holds only a promise. `cf_id` is the table (`system_schema.tables.id`) and
     `row_key` the serialized partition key: for a single-column key, the column type's own encoding, usable as is for
     native types (`WHERE id = blobAsInt(0x0000000a)`; frozen collections, tuples and UDTs need a literal); for a
     composite key, each component as a 2-byte length, its bytes, then a 0x00 byte. Put the reads found this way in a
     separate file per serial consistency, chosen as in the first entry and filtered by the replication rules of step 6,
     and run them in step 6 with the tool's files (each run of the tool rewrites its own files).

<a id="s4-step6"></a>**6.** Run `/tmp/paxos-reads.cql` (SERIAL) through another node, and
`/tmp/paxos-reads-local-serial.cql` (LOCAL_SERIAL) through another node of this node's data center, a DSE node while one
exists (an upgraded node otherwise): `cqlsh <node> -f <file>`, as a role with `SELECT` on the tables, with every other
replica up. Check the output for errors (Unavailable, timeouts, `CasWriteUnknownResult`) and run the failed reads again
until every read has succeeded; do not start DSE before. The reads hold for 24 hours from step 5's run (`-- Run the tool
again if DSE does not start before <time> …` in each file): if DSE does not start before that time, run step 5 again and
the reads of its new files. A file starting with `-- INCOMPLETE:` or `-- NOTE:` belongs to a run that exited 1: handle
it as in step 5 (after an exit 1 accepted there, run the files of that run). `(0 rows)` is a success. The replication
rules the tool applies, a replication factor above the number of nodes counting as that number: with a total replication
factor of 2 for tables written at `SERIAL`, or a local one of 2 for `LOCAL_SERIAL` (unless the quorum of the schema's
factor is above 2: step 5's partition to handle by hand), no quorum can be formed while this node is down, so those
reads go to `/tmp/paxos-reads-after-start.cql`, which runs through this node once DSE runs on it (after "Then restore
and start DSE"); with a total replication factor of 1, or a local one of 1 for `LOCAL_SERIAL`, this node is the whole
quorum: a partition listed only for a commit the snapshot lacks needs no read, and an open proposal cannot be protected
(its Paxos state is lost at the rollback). For `EverywhereStrategy` at `LOCAL_SERIAL`, an upgraded node counts every
replica of the keyspace for `LOCAL_QUORUM`, DSE 6 those of the data center: the read is in
`/tmp/paxos-reads-local-serial.cql` only where a quorum of every replica is up in this data center without this node,
in `/tmp/paxos-reads-after-start.cql` otherwise with an even number of replicas in this data center, and to handle by
hand (step 5) with an odd number.

<a id="s4-restore"></a>**Then restore and start DSE.** Restore the `system` and `system_schema` tables of each data
directory from the newest `pre-hcd-<timestamp>` snapshot, table by table: in each table directory, move the files HCD
2.0 left into a quarantine of their own (`<quarantine>/pre-hcd-<timestamp>/…`; keep it until DSE runs) and copy the
snapshot's files in, keeping the snapshot; a table directory without that snapshot (HCD 2.0's own tables) is only
emptied into the quarantine. Restore only once per rollback. As root, in bash, once for the node (`<DSE's OS user>`
being `cassandra` for a package install; `<quarantine>` an absolute path on the node's own disk, apart from section 3b
step 1's `<copies>` (neither inside the other), outside DSE's data directories; `dirs` every data directory of DSE, in
the order of `data_file_directories`):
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
   elif ls -d "${Q%/*}"/pre-hcd-* 2>/dev/null; then echo "STOP: an earlier rollback's quarantine (above)"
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
node's last upgrade, run step 5's `--paxos-rollback` again with `--snapshot <that tag>` and step 6's reads of its new
files, then set `snap` to it and run again: `snap` is always the tag of the `Snapshot:` line of the Paxos report whose
reads succeeded; if the newest it names is empty, meaning no snapshot was found, or is another snapshot: stop and
report); on this rollback's restore, done (do not run it again) or interrupted (undo it as below, then run it again); on
an earlier rollback's quarantine, which it lists: that rollback's DSE has run since, so delete it, or move it outside
`<quarantine>` and outside DSE's data directories, then run the block again; when it cannot create the quarantine (fix
the cause, then run it again). To undo an interrupted restore, with the same `snap`, `Q` and `dirs` (it deletes the
copies the block made, never a file that is also the snapshot's, moves the quarantined files back and removes the
quarantine once it is empty):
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
file that is also in the snapshot; the block copies it back when it runs again.) Then remove what HCD 2.0 left (paths
relative to DSE's base data directory, `/var/lib/cassandra` for a package install): `commitlog/CommitLog-7-*.log` (DSE
fails at its start on them: `Unsupported commit log version 7 found; cannot read.`), `commitlog/CommitLog-6-*.log`
(after the drain they hold nothing the restored tables need, and DSE would replay them over the restored `system`
tables), its hints `hints/*-2.hints`, `hints/*-2.crc32`, `hints/*-2-Statistics.hints`, `saved_caches/*`, `<first data
directory>/system/_paxos_repair_state/` (empty: the block has moved its files into the quarantine),
`metadata/nodes/.imported-by-hcd`, `metadata/nodes/.hcd-import-marker.tmp`, `metadata/nodes/local.txn`; keep the `bb`
sstables, the hints files of version 1 (HCD 2.0's `*-1.hints` and DSE's own `*-v1.hints`, with their companions: DSE
delivers them, as step 6 of the rollback in place says), `metadata/nodes/local` and `metadata/nodes/peers` (no DSE
segment `CommitLog-680-*` is expected in the commit log directory, except after a start of DSE in place that failed:
if one is there otherwise, stop and report), and the transaction logs `bb_txn_compaction_<id>.log` that a drain or a
crash left in the table directories of the other keyspaces (DSE completes them at its start). Then `find <DSE's data
directories> -name 'bti-*_txn_*.log' -not -path '<quarantine>/*'` must print nothing: such a log is not expected (in the
DSE 6 mode the node, and the offline tools run with its `cassandra.yaml`, name their logs for DSE; such a log comes only
from HCD 2.0 run outside the mode, such as an offline tool run with another `cassandra.yaml`: section 3b, "Offline
sstable tools"), and DSE ignores it, loading the sstables its transaction made obsolete next to the new ones. If it
prints a log, stop and report before starting DSE; only with the upgrade owner's go-ahead, complete it by hand: when its
last line starts with `COMMIT:`, delete the files of each sstable a `REMOVE:` line names, then the log; otherwise the
files of each sstable an `ADD:` line names, then the log. Restore DSE's configuration; remove
`/etc/systemd/system/dse.service.d/hcd-upgraded.conf`; `systemctl daemon-reload && systemctl enable dse`; start DSE.
**With internode TLS on DSE 6.9 and without DSE's legacy TLS port:** T0 before starting DSE, T1 to T3 as soon as it has
started, then the rest below. **With several data centers**, finish this node's data center before any other (section
3). **After the last rollback**, with or without internode TLS, every DSE node is restarted before any repair or other
operation, and after the rollback of a node that HCD 2.0 left without a completed drain, or after which the sign
shows, the DSE nodes are restarted once DSE runs on it, before the checks below (the end of this section).

<a id="s4-logs"></a>**What to expect in the logs at DSE's start.** The rolled-back node logs at most one ERROR
`Unexpected error while negotiating internode protocol handshake` per upgraded node; none when no other node runs HCD
2.0, and none on the other DSE nodes. Report any other ERROR, more than one such line per upgraded node at each DSE
start of this node, or such lines on another DSE node. `Cannot write message <verb> … to legacy node` on this node or on
another DSE node is the sign of "After the last rollback" below, not a line of the start.

<a id="s4-after-start"></a>Then, once DSE runs on this node (with internode TLS, after T3), run the reads of
`/tmp/paxos-reads-after-start.cql` through this node: `cqlsh <this node> -f /tmp/paxos-reads-after-start.cql`, as a role
with `SELECT` on the tables, with every other replica up, again until every read has succeeded. Do this before the next
node holding a replica of those keyspaces is rolled back: each read finds the later commit another replica holds and
sends it to this node; if those replicas are rolled back before these reads, the commit is lost and an older proposal
can replay over the committed value. A file with `-- No read is needed after DSE starts.` needs nothing.

Then, where "After the last rollback" below calls for them, the early restarts of the DSE nodes, before the checks
below, which run after them (and again after them if the sign shows only during the checks). Then (SAI: nothing to do if
the storage mode was the one of the DSE release, section 2; a DSE 6.8 node that ran `DSE_6_9` is expected to rebuild
those indexes at its start (section 2), SAI queries on the node incomplete until it finishes); keep
`metadata/dse-upgrade-in-progress` (DSE does not read it; while it exists HCD 2.0 refuses to start on the node outside
the mode, appendix A.2): while any node runs HCD 2.0, and, after the last rollback, while the node may be upgraded
again; delete it only when the upgrade is abandoned for good (section 1 item 6); re-apply NodeSync off and internode
compression if they were set after the snapshot. Check P1, P2 and P4, table counts at ALL (with several data centers,
also at `LOCAL_QUORUM` through a node of each), serial reads of a few LWT partitions through every node, and no ERROR in
its `system.log` but the lines above. Before any other node is upgraded or rolled back, run the `ls` line of 3b
("Expected load during the mixed phase") on each DSE node of every data center with this node's host id until it prints
nothing; if a DSE node's files do not shrink between two checks 10 minutes apart, report it. The node can be upgraded
again later with section 3 (a new snapshot).

<a id="s4-tls"></a>**With internode TLS on DSE 6.9** (T0 to T3). With DSE's legacy TLS port on every DSE node, as
section 1 requires, T0 to T3 do not apply. They apply when this node's restored `cassandra.yaml` has an
`internode_encryption` other than `none`, the cluster runs DSE 6.9, and the file does not set
`enable_legacy_ssl_storage_port: true`: the other DSE nodes can then see this node `DN` until one of them is restarted,
and every request it coordinates fails. With DSE's legacy TLS port, or on DSE 6.8, none applies: if a DSE node still
shows this node `DN` 10 minutes after DSE started, see section 6.

<a id="s4-gate"></a>*The restart gate*, for every DSE restart of T2, of the early restarts after a rollback, and of the
restart after the last rollback (while a node runs HCD 2.0, also section 3b step 6): restart DSE as "Stopping a node"
says (`nodetool disablebinary`, wait 15 s, `nodetool drain`, `systemctl restart dse`). Then every 10 s run
`nodetool status` on the restarted node and on the rolled-back node (the last rolled-back node after the last rollback;
the restarted node alone when it is that node). The gate is met when the restarted node shows every node `UN`, the
rolled-back node shows the restarted node `UN`, **and** `nodetool statusbinary` on the restarted node prints `running`.
Watch the clients' errors (`Unavailable`, timeouts) from the restart on; restart the next node only once the gate is met
and they are back to the usual rate; if they go on after the gate, restart no other node, run `nodetool status` on the
coordinators they name, and report. Start no repair until the gate of the last restart is met and the errors are back to
the usual rate. If the gate is not met within 10 minutes of `systemctl restart dse`, stop: restart no other node and
report. Do T2's restarts in a quiet period if you can, never while any node other than the rolled-back one is down.
- <a id="s4-t0"></a>T0. Before starting DSE: if the restored `cassandra.yaml` has a `start_native_transport:` line, set
  it to `false` (T3 restores it); do not add the line if it is absent.
- <a id="s4-t1"></a>T1. As soon as `nodetool` answers on this node: `nodetool disablebinary`, then
  `nodetool statusbinary` must print `not running`. Check that the case applies: `ss -tln` on this node lists
  `storage_port` but not `ssl_storage_port`. If it lists both, skip T2, do T3, then section 6 if a DSE node still shows
  this node `DN` 10 minutes after DSE started.
- <a id="s4-t2"></a>T2. Wait for `Node /<its address> state jump to NORMAL` in this node's `system.log` (from this
  start; if it does not come within 10 minutes of DSE's start, stop and report), then run `nodetool status` on this node
  once: the nodes it shows `DN` are T2's list. If one of them is actually down (its `nodetool` does not answer), stop
  and report.
  * DSE nodes in the list: for each, look in this node's `debug.log` (and its rotated files) since this start for
    `Failed to receive echo reply from /<that node>`. None: it is a restart candidate. Some: wait for
    `Resetting connection pool to /<that node>, too many failed echo attempts: <x>` in `system.log`, then
    `nodetool status` here: `UN`, it is freed; still `DN`, a candidate; neither within 10 minutes of the `NORMAL` line,
    a candidate (the reset comes about two minutes after the first failure with the defaults of `request_timeout_in_ms`
    and `echo_attempts_before_reset`; much later with a larger timeout). Without a `debug.log`, treat each as in the
    second case. Then take the candidates one at a time (with several data centers, those outside this node's data
    center first): just before each turn run `nodetool status` on it; if it shows this node `UN`, skip it; if `DN`,
    restart it behind the restart gate, and take the next only once its gate is met.
  * Upgraded nodes in the list: never restart one. Run `nodetool status` here every 10 s until it shows each `UN`,
    within 10 minutes of the gate of T2's last restart (or of the end of the echo-reset wait); otherwise stop and
    report.
  * Then T3 (at once if the list held nothing).
- <a id="s4-t3"></a>T3. P1 on every node, this one included. If a DSE node that this node showed `DN` showed this node
  `UN` at its turn and P1 now fails on it, stop and report; if a DSE node shows this node `DN` while this node shows it
  `UN`, restart it behind the restart gate, report it, and run P1 again (if it fails again, stop and report). Then
  `nodetool enablebinary` here, and `nodetool statusbinary` must print `running`; restore `start_native_transport` if T0
  changed it. Go on with the checks of the restore above.

<a id="s4-last"></a>**After the last rollback: restart every DSE node** (on DSE 6.8 too, as a precaution). The last
rollback leaves no node on HCD 2.0 (a rollback while another node still runs HCD 2.0 is not the last; if nodes are
upgraded again and all rolled back again, that is a last rollback too). It applies on DSE 6.9 and DSE 6.8, with or
without internode TLS, with or without DSE's legacy TLS port: a DSE node can keep, for a rolled-back node, the messaging
version it used with HCD 2.0, and the rolled-back node then takes that version for that DSE node too; each then refuses
some of its messages to the other. The DSE node can be one that never left DSE. It does not happen on every rollback,
and nothing shows it before something fails. Its signs, on a DSE node towards the rolled-back node, and on the
rolled-back node towards a DSE node, one that never left DSE included: `Cannot write message <verb> … to legacy node`
(for example `READS.MULTI_RANGE_READ`, which fails the SAI queries the rolled-back node coordinates, or
`READS.NODESYNC`), a WARN with the exception message `serializedSize() called with non-matching version` in the
dispatch of hints when the rolled-back node starts, writes to it timing out and hints for it written again without
being delivered, reads at `ALL` timing out, repairs failing.

The drain of step 4, when it ends with `DRAINED` and logs the INFO `Sent NET_VERSION … and each took it` that step 4
names, sends each DSE node that is up the messaging version of DSE for the node, which keeps the rollback clear of this.
A rollback of a node whose HCD 2.0 stopped without that drain (it stopped on an error, the host restarted, the process
was killed, the drain did not end with `DRAINED`, or step 4 found the INFO missing or one of the WARNs it names, a DSE
node down at the drain among them), and a rollback after which the sign shows anyway, need the *early restarts*: once
DSE runs on that node (after T3 where it applies), restart every DSE node of every data center, the node itself
excepted, one at a time behind the restart gate; a node T2 restarted in this rollback is not restarted again. They come
before the checks of the restore ("Then, where …" above, and the hints check of step 6 of the rollback in place), two of
which cannot pass while a DSE node still uses a pre-4.0 version for the node: a hints file of a DSE node for it does not
shrink, and a count at `ALL` through it fails. Run those checks after the restarts; if the sign shows only during the
checks, restart then and run them again. They also come before any other node is upgraded or rolled back and before any
repair. After the last rollback, the restarts below take their place, at that same point.

Once the checks of the restore pass on the last rolled-back node (after T3 where it applies; the hints check may go on
meanwhile), or before those checks where the paragraph above calls for the early restarts, and **before any repair,
before NodeSync is turned back on, and before any other operation**: restart every DSE node of every data center, the
rolled-back nodes included, one at a time behind the restart gate, the last rolled-back node last; a node T2 restarted
in this rollback is not restarted again. Then run the repair on DSE ("Time limit"). If a repair on DSE still fails after
being run again whole with P1 on every node, or a DSE node logs `Cannot write message <verb> … to legacy node` (the
rolled-back nodes included), or a WARN with the exception message `Group <x> does not support messaging version <x>`,
after these restarts, stop and report. DSE logs the two exception messages at WARN with their stack trace in
`system.log` (after `Encountered error on connection … closing the connection` or `Unexpected exception caught in
inbound channel pipeline from <addr>; closing.`) and closes the connection, so the command finds them. Count those
lines, and `called with non-matching version`, on every DSE node after the repair, and again once NodeSync has run since
it was turned back on (rows of `system_distributed.nodesync_status` whose last successful validation started after that
time), from the later of the node's last DSE start and the time DSE started on the last rolled-back node (`t`, as that
node's `system.log` shows it, the same value on every DSE node, in the logs' time zone; rotated files first, oldest
first, uncompressed; `Cannot write message` is the exception line of DSE's WARN `Encountered error on connection …
closing the connection` in `system.log`, and also of an ERROR `Unexpected error writing message …` for the other
messages of the same write and on a connection of large messages; the path is a package install's); it must print `0`,
and any other output is a stop:
```
awk -v t='<YYYY-MM-DD HH:MM:SS>' -v d='[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9][0-9]:[0-9][0-9]:[0-9][0-9]' '
  BEGIN { if (t !~ ("^" d "$")) { print "t not set"; bad = 1; exit 2 } }
  !s && match($0, d) && substr($0, RSTART, RLENGTH) >= t { s = 1; n = 0 }
  /Starting up server gossip/ { n = 0 }
  /Cannot write message .* to legacy node|does not support messaging version|called with non-matching version/ { n++ }
  END { if (bad) exit 2; if (!s) { print "no line at or after t: check t"; exit 1 } print n + 0; exit (n > 0) }
' /var/log/cassandra/system.log
```

## <a id="s5"></a>5. After the last node: the switch to `UPGRADING`

The storage mode is read only when a node starts: it cannot be changed on a running node, so the switch to `UPGRADING`
is a rolling restart that changes one setting, `storage_compatibility_mode`, from `DSE_6_8` or `DSE_6_9` to `UPGRADING`.
The upgrade marker, which keeps a node from starting outside the mode, is deleted by hand while the node is stopped,
before its start in `UPGRADING` (F2); the startup WARN `No DSE peers found: …` (section 3b step 4) gives the same order.
A node's first start in `UPGRADING` is its point of no return: from then on it refuses to start in the DSE 6 mode
(appendix A.2), so it cannot be rolled back. Later, one more rolling restart sets `NONE` (below).

- <a id="s5-f1"></a>F1. Refuse unless all of these hold: `systemctl is-active dse` is inactive on every node; P1 on
  every node of every data center and one schema version; on every node `compatstatus` shows
  `DSE peers                    : 0`; on every node no `<host id>-<ts>-v1.hints` file is left in the hints directory
  (its `-Statistics.hints` and `.crc32` companions, when DSE wrote them, go with it; `ls <hints_dir>`, not `nodetool
  listpendinghints`, section 4 step 2), other than files for a host not in the ring (below): a DSE file still there when
  the node leaves the DSE 6 mode is no longer loaded. A DSE file for a host not in the ring stays on disk: with the
  upgrade owner's go-ahead, move it out of the hints directory while the node is stopped in F2 (before its start in
  `UPGRADING`), with every other file whose name starts with that host id (its `.crc32` and `-Statistics.hints`
  companions); F3 brings back its writes that reached at least one replica (a write acknowledged at consistency `ANY`
  only by the hint is lost with the file). Without that go-ahead, stop. `nodetool truncatehints` cannot name a host that
  is not in the ring, and without an address it deletes every hint of the node. Monitoring green.
- <a id="s5-f2"></a>F2. One node at a time (with several data centers, one data center after the other): set
  `storage_compatibility_mode: UPGRADING`, and set `stream_entire_sstables: false` ("During this rolling restart"
  below), and remove any `-Dcassandra.trie_index_format_version` line from `conf/jvm-server.options` (the DSE 6 mode
  sets `bb` itself; outside it the line would apply again); nothing else to change; `nodetool disablebinary`, wait 15 s;
  `nodetool drain`, check it (exit 0 and `DRAINED`); `systemctl stop hcd`. If the drain fails: set
  `storage_compatibility_mode` back to `DSE_6_8` or `DSE_6_9`, delete nothing, start the node, wait for `UN`, report,
  then F2 again (the node has not started outside the mode). Then `find <data directories> -name '*_txn_*.log'` must
  print nothing; if it prints a log, set the DSE 6 mode back and start the node (the DSE 6 mode completes the logs it
  wrote), then F2 again from the drain. Then, with the upgrade owner's go-ahead of F1, move out of the hints directory
  each DSE hints file for a host not in the ring with every other file whose name starts with that host id (its
  `.crc32` and `-Statistics.hints` companions). Then delete `<metadata_directory>/dse-upgrade-in-progress`; `systemctl
  start hcd`. `compatstatus` must say `Storage compatibility mode   : UPGRADING`, every node `UN`, table counts at ALL
  equal as at section 3b step 7, monitoring green. At this first start the node writes commit log segments of version
  110 and new sstables of the default versions (trie `cc`), adds to the replicated system keyspaces the tables DSE lacks
  (in `system_auth`, empty: `resource_role_permissons_index` when DSE's schema lacks it, `network_permissions`,
  `cidr_permissions`, `cidr_groups`, `identity_to_role`), and reads and writes the `memtable` option of the schema in
  the form of HCD 2.0. A few seconds of several schema versions at the first start in `UPGRADING` are expected (with a
  table that sets a `memtable` option, until every node runs `UPGRADING`: no request fails on it), and so is the WARN
  `Found a legacy log record … with updateTime based on the stats file, ignoring to allow startup to continue`, once per
  such record left from the DSE 6 mode, and the WARN `No DSE6 peer metadata found to migrate, falling back to system
  tables`, which may appear on every node, harmless. A counter write whose counter leader has just started in
  `UPGRADING` can fail with `UnavailableException` at `QUORUM`: a client retry covers it. If the start fails: look its
  text up in appendix A, fix the cause and start the node again in `UPGRADING`. Never set the DSE 6 mode back: only a
  start that ends on its configuration, or because the marker is still there (appendix A.2), leaves the node as it was;
  any later failure comes after the node wrote files DSE cannot read, and a start in the DSE 6 mode is then refused
  (appendix A.2).

  **During this rolling restart.** Set `stream_entire_sstables: false` in `cassandra.yaml` on each node as it leaves
  `DSE_6_8` or `DSE_6_9`, while other nodes are still in the mode; set it back (or remove it) once no node runs a DSE
  mode, for example at the switch to `NONE`. A node in a DSE 6 mode refuses a stream of a whole sstable DSE 6 does not
  read, which fails the operation that sent it (none is expected before F3). Streams of parts of sstables need nothing:
  a node in a DSE 6 mode writes what it receives as trie sstables at `bb`, which DSE 6 reads, whatever the sending node
  wrote. A fully qualified statement prepared on a session with a keyspace gets another ID on the nodes already in
  `UPGRADING` than on those still in the mode, so a driver that prepares it again on a node of the other kind can fail a
  request with a prepared statement ID mismatch until every node runs `UPGRADING` (appendix C).
- <a id="s5-f3"></a>F3. Every node in `UPGRADING`: `nodetool repair -full -pr`, then
  `nodetool repair -full -pr system_distributed`, on each node in turn (with several data centers, one data center after
  the other). Mandatory, within the deadline of section 1 item 6. It repairs the views with the tables, and settles the
  view rows the nodes in the DSE 6 mode and those in `UPGRADING` kept differently during F2 (section 0, "Materialized
  views are kept").
- <a id="s5-f4"></a>F4. The reverse index of the permissions (`system_auth.resource_role_permissons_index`): nothing to
  run. Each node fills it by itself at its first start in `UPGRADING`, in the background once the live nodes agree on
  the schema (tried again every 10 s until then, and after a failure; while it waits it logs, at most once a minute, the
  INFO `Filling system_auth.resource_role_permissons_index waits for the live nodes to agree on the schema,
  rescheduling`), and logs at INFO `Filled system_auth.resource_role_permissons_index with an entry for each of the <n>
  rows of role_permissions`. An exception logs the INFO `Filling system_auth.resource_role_permissons_index failed,
  rescheduling` and the fill is tried again; any other error ends the fill until the node's next start: a node that does
  not log the `Filled` line while the live nodes agree on the schema is restarted ("Stopping a node") once the cause in
  its log is removed. A node added or replaced later fills the index itself at its first start (DSE's `grantables`
  column stays in `role_permissions`); until it has, a `DROP` through it finds the roles without the index. **No
  `DROP`** of a table, keyspace, function or role until every node has logged that line and F3 has run. With
  `AllowAllAuthorizer` (authorization off on DSE) no node fills or reads the index and no node logs that line: a `DROP`
  is allowed once every node runs `UPGRADING`, and F4 comes at the rolling restart that sets `CassandraAuthorizer`,
  whose first start fills the index (no `DROP` from that restart until every node has logged the line). Such a `DROP`
  revokes nothing: the grants on the dropped resource stay in `role_permissions`, and once `CassandraAuthorizer` runs
  they apply again to a resource created later with the same name. For each such resource, once it exists again and
  `CassandraAuthorizer` runs, run `LIST ALL PERMISSIONS ON <resource> NORECURSIVE;` as a superuser and `REVOKE` what it
  lists that is not wanted (both need the resource to exist, and are refused under `AllowAllAuthorizer`). A `DROP ROLE`
  revokes nothing either: the role's own grants stay and apply again to a role created later with the same name; once it
  exists again and `CassandraAuthorizer` runs, run `LIST ALL PERMISSIONS OF <role>;` as a superuser and `REVOKE` what it
  lists that is not wanted. The fill reads `role_permissions` before F3: a grant then held by a minority of the replicas
  of `system_auth` can be missed, and such a grant survives the `DROP` of its resource (the fill does not run again, and
  F3 does not add it). To be certain for a resource, before its `DROP` run `LIST ALL PERMISSIONS ON <resource>
  NORECURSIVE;` as a superuser and `REVOKE` what it lists; before a `DROP KEYSPACE`, run it for `KEYSPACE <ks>`, `ALL
  TABLES IN KEYSPACE <ks>`, `ALL FUNCTIONS IN KEYSPACE <ks>` and each table and function of the keyspace, since the drop
  clears the grants of all of them.
- **The switch to `NONE`.** Once every node runs `UPGRADING` and F3 has finished (a restart fails the repairs it
  interrupts), at a time the upgrade owner chooses: one more rolling restart, one node at a time as in F2, with
  `storage_compatibility_mode: NONE` and, unless done since F2, `stream_entire_sstables` set back or removed ("During
  this rolling restart" in F2; nothing else to change; no file to delete); `compatstatus` must say
  `Storage compatibility mode   : NONE`, every node `UN`, table counts at ALL equal as at section 3b step 7, monitoring
  green. A fill of F4 that the restart interrupts runs again at the node's next start. The formats do not change; what
  `NONE` adds is the longer TTL below. Never set `NONE` while a node is still in the DSE 6 mode. A node started in
  `NONE` by mistake during F2: drain it, set `UPGRADING`, start it again (nothing to delete), and report how long it ran
  in `NONE`: through it a TTL past 2038 was accepted, and until the nodes still in the DSE 6 mode have gone through F2,
  any of them that stops without a successful drain may fail the replay of its commit log with `A local deletion time
  should not be a legacy overflowed value` if such a TTL reached it.
- **TTLs past 2038.** A node keeps the limit of 2038-01-19T03:14:06Z on the expiration and deletion times it creates
  until it runs `NONE`: through it, a TTL that would expire later (above about 11 years now), and every write to a table
  whose `default_time_to_live` is that long, is refused with `Request on table <ks>.<table> with ttl of <n> seconds
  exceeds maximum supported expiration date of 2038-01-19T03:14:06+00:00. …` (`… with default ttl of …` for a table's
  default; `-Dcassandra.expiration_date_overflow_policy=REJECT`, the default) or capped to that date (`CAP`,
  `CAP_NOWARN`). During the switch to `NONE` it depends on the coordinator: a node already in `NONE` accepts such a TTL,
  a node still in `UPGRADING` refuses or caps it; keep the clients from writing such TTLs until every node runs `NONE`.
  Do not bulk-load (`sstableloader`, `nodetool import`) data with expiration or deletion times past 2038 before every
  node runs `NONE`. A known defect, to be fixed separately: on a table of the trie (`bti`) format, the sstables a node
  in `NONE` writes record their largest deletion time capped at 2038, so after 2038 an sstable that holds only data with
  such TTLs can be treated as fully expired and dropped by compaction.
- **NodeSync after the upgrade.** Nothing in HCD 2.0 replaces NodeSync (a `CREATE TABLE` with the `nodesync` option
  warns `The unsupported 'nodesync' table option was ignored.`): after F3, schedule regular repairs (every table that
  takes deletes, in a keyspace with more than one replica, repaired in full at least once within its `gc_grace_seconds`,
  for example as F3 does, with a margin for a repair that must run again).
- Nodes already in `UPGRADING` show peers still in the DSE 6 mode with an `X_11_PADDING` JSON in `nodetool gossipinfo`
  until those restart: harmless.
- Settings that stay (to change later, one rolling restart each): `paxos_variant: v1`,
  `uuid_sstable_identifiers_enabled: false`; the `metadata/nodes.migrated` directory stays.
- `paxos_variant: v1` stays at least until the largest `gc_grace_seconds` (at the time of the upgrade) of the tables
  that used LWTs has passed since the last DSE node was upgraded (before that, a Paxos repair under v2 can lose a
  proposal a DSE coordinator got accepted). After the switch to `UPGRADING` nothing enforces it: it is this procedure's
  rule.
- Once every node runs `UPGRADING`: grants and role changes are allowed again, and so are schema changes (`DROP` only
  after F4), repair and topology operations (a lost HCD 2.0 node can then be removed with `nodetool
  removenode`; a DSE node lost during the upgrade is removed with `nodetool assassinate` before F1, section 6; after a
  node lost for good, a new node only once F3 has finished).

## <a id="s6"></a>6. Troubleshooting

| Symptom | Where |
|---|---|
| A node refuses to start, or an operation or query is refused | appendix A: look the text up by its first words |
| The first start of an upgraded node exits with `Exiting forcefully due to file system exception on startup` | below |
| `Not a DSE 6 messaging version: <n>` on a read of `system.paxos` | below |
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
| `Left DSE 6 hints file <path> in place` or `Marked DSE 6 hints file <file> as corrupt` | appendix A.10 |
| `Skipped <t> hints of unknown tables and <c> of unknown columns in DSE 6 hints file` | appendix A.10 |
| A DSE coordinator fails SAI queries (`Cannot write message … to legacy node`) | section 3b step 6b |
| After a rollback, a repair on DSE fails, writes to the rolled-back node or reads at `ALL` time out, SAI queries through the rolled-back node fail, or a DSE node, the rolled-back node included, logs `Cannot write message <verb> … to legacy node` (for example `READS.MULTI_RANGE_READ`), or a WARN with the exception message `serializedSize() called with non-matching version` or `Group <x> does not support messaging version <x>` | section 4, "After the last rollback": every DSE node is restarted before any repair, with or without internode TLS; after the rollback of a node that HCD 2.0 left without a completed drain, or after which the sign shows, they are restarted one at a time once DSE runs on that node, before the checks of the restore, which then run (again); report it if it happens after the restarts |
| `WriteTimeout` (write type `CAS`) to a serial read | section 0 |
| `schema push (ignored)` in `compatstatus`, DSE schema version changed | section 0 |
| A node, DSE or HCD 2.0, is gone for good (host lost or retired) during the upgrade | below |
| WARN `not retrying the encrypted internode connections to <peer> in plain text` | section 1, "Internode TLS: no plain-text retry towards DSE nodes"; appendix A.9 |

### <a id="s6-paxos"></a>`Not a DSE 6 messaging version: <n>` (a row of `system.paxos`)

A row of `system.paxos` stored with a messaging version that is not DSE 6's, in `proposal_version` or
`most_recent_commit_version`, fails the reads that decode it; such a row comes only from the sstables DSE wrote before
the upgrade. LWTs and Paxos repairs of that partition read `system.paxos` at time zero, which takes expired cells as
live: they fail until the row has expired and a compaction of `system.paxos` has rewritten it. The Paxos rebuild at a
start reads at the current time and can fail only on a proposal of an unknown version, until it expires. To remove the
row sooner, while step 1 returns a write time for the column with the unknown version (none once the cell has expired),
as a superuser connected to each replica in turn: 1. find the row (`PAGING OFF;` then `SELECT row_key, cf_id,
proposal_version, most_recent_commit_version FROM system.paxos;`) and read `SELECT writetime(in_progress_ballot),
writetime(in_progress_read_ballot), writetime(proposal_ballot), writetime(proposal_version),
writetime(most_recent_commit_at), writetime(most_recent_commit_version) FROM system.paxos WHERE row_key = <key> AND
cf_id = <table id>;` 2. `DELETE FROM system.paxos USING TIMESTAMP <largest + 1> WHERE row_key = <key> AND cf_id = <table
id>;` (one row per statement, never a range). 3. The next serial read or LWT of the partition completes the round,
during the mixed phase and after the switch to `UPGRADING` alike; do not run `nodetool repair --paxos-only` before the
time for which section 5 keeps `paxos_variant: v1` has passed. Once the cell with the unknown version has expired, run
`nodetool compact system paxos` instead, on each upgraded replica that logs the error.

### <a id="s6-variant"></a>`storage_compatibility_mode <mode> requires paxos_variant v1, found <variant>`

Set `paxos_variant: v1` (or remove the line) and start again. In the DSE 6 mode a runtime change to
`v1_without_linearizable_reads_or_rejected_writes` is refused with the same text (not counted); a change to a v2 variant
is refused with `storage_compatibility_mode <mode> refuses changing paxos_variant to <variant>: it is not available
while the upgrade from DSE is in progress`, also outside the mode while DSE nodes are still in gossip.

### <a id="s6-batch"></a>A batch of `system.batches` that cannot be decoded

A batch stored at a messaging version HCD 2.0 does not decode (none of its own, of DSE 5.1's 10 and 11 or of DSE 6's) is
kept in `system.batches` without being decoded, in every mode, and logged once (again after a restart of the node) with
the ERROR `Batch <id> of system.batches was written by another version of the software, at messaging version <v> that
this node does not decode; it is kept and not replayed. …`; the other batches are replayed. While it is there, `nodetool
replaybatchlog` replays the others and then fails with `<n> batches of system.batches written by another version of the
software, at a messaging version this node does not decode, are kept and not replayed: <ids>. …` (`1 batch … is kept`
for one; the first ten ids, then `and <m> more`); a decommission the upgrade does not refuse (appendix A.7) is
refused with the same text before it starts.

A batch at a version HCD 2.0 decodes whose decoding fails with an error other than an I/O error (a column of a schema
change that has not reached this node yet, or a damaged row) stops the replay at it: the batches before it are replayed
and deleted, the later ones wait, and the next replay (every 10 seconds) tries it again. The ERROR `Batchlog replay
failed` (at most once a minute) carries the cause `Batch <id> of system.batches (messaging version <v>) cannot be
decoded; the replay stops at it and tries again at its next run. …`; `nodetool replaybatchlog` fails with it. If it
keeps failing while `nodetool describecluster` shows the schema versions of section 3a (P2), the row is damaged: save it
and report it as below.

Either batch's writes may be missing on some replicas. As a superuser on that node: save it (`SELECT id, mutations,
version FROM system.batches WHERE id = <id>`) and report it to the upgrade owner. A batch kept for its messaging version
can be replayed, under the upgrade owner: insert the saved row into `system.batches` of a node running the version that
wrote it and restart that node, whose first replay after a start replays it, before the smallest `gc_grace_seconds` of
the batch's tables has passed since it was written (an older batch is not replayed, nor one naming a table that node
does not have). Delete it (`DELETE FROM system.batches WHERE id = <id>`) only once its writes are found on their
replicas, or the upgrade owner accepts their loss: the saved row keeps its bytes, not its writes, and a repair of the
tables it names after the switch to `UPGRADING` restores only the writes that reached at least one replica. A batch
whose bytes fail with an I/O error (a cut or damaged mutation, a table HCD 2.0 does not have) is skipped and deleted
with the WARN `Skipped batch replay of <id> due to <reason>` (appendix A.10).

### <a id="s6-txn"></a>`Unexpected files detected for sstable [<name>]: last update time [<time>] (<ms>) should have been [<time>] (<ms>)`

Followed by `Cannot remove temporary or obsoleted files for <ks>.<table> due to a problem with transaction log files`.
The stats file of an sstable that a transaction log of HCD 2.0 made obsolete was written again after the log (a level or
repair state changed while the node drained), and the start refuses the log. At DSE's start after a rollback: report it,
and complete the log by hand as section 4 says ("Then restore and start DSE") only with the upgrade owner's go-ahead. At
HCD 2.0's first start in `UPGRADING` (a log written in the DSE 6 mode, which only the DSE 6 mode accepts): F2's check of
the transaction logs after the drain prevents it. If it happens anyway, the node cannot go back to the DSE 6 mode (F2):
report it, and only with the upgrade owner's go-ahead, HCD 2.0 stopped, complete the log by hand, moving the files aside
rather than deleting them: when its last line starts with `COMMIT:`, the files of each sstable a `REMOVE:` line names,
otherwise those of each sstable an `ADD:` line names, then the log itself, every copy of it (one per data directory that
holds one). Then start the node again in `UPGRADING`; keep what was moved until F3 has run.

### <a id="s6-tls-dn"></a>After a rollback with internode TLS, the other DSE nodes show the rolled-back node `DN`

*Symptom:* `nodetool status` on other DSE nodes shows the rolled-back node `DN`, which shows itself `UN`; every request
it coordinates fails with `Unavailable` (one alive replica). *Confirm:* on the rolled-back node `ss -tln` lists
`storage_port` but not `ssl_storage_port`; on the other DSE nodes `system.log` repeats
`Creating SSL handler for <rolled-back node>:<ssl_storage_port>`, `ss -tn` shows no connection to it, and
`nodetool gossipinfo` shows it with `STATUS:<n>:hibernate,true` and `heartbeat:0`. *Remedy:* section 4, "With internode
TLS on DSE 6.9": T1, then T2 (the restart candidates from the rolled-back node's own view after its `NORMAL` line,
behind the restart gate, never an upgraded node), then T3; after the last rollback, the restart of every DSE node.
*Prevention:* DSE's legacy TLS port on every DSE node before the first upgrade (section 1). If it happens with that
setting, or on DSE 6.8, report it.

### <a id="s6-first-start"></a>The first start exits: `Exiting forcefully due to file system exception on startup`

Not expected: HCD 2.0 opens an sstable DSE's zero-copy streaming wrote in part, and rebuilds its missing bloom filter
from the part streamed. If it happens: at the first start in the DSE 6 mode, the ERROR `Exiting forcefully due to file
system exception on startup, disk failure policy "stop"` with `CorruptSSTableException: Corrupted: <table
directory>/bb-<n>-bti`, caused by an `EOFException`: an sstable DSE's zero-copy streaming wrote in part, without
`TOC.txt` (`SSTABLE_WITHOUT_TOC`, section 1 item 0), usually from a full repair run after the inspection. The start had
already written the upgrade marker and a commit log segment, so roll the node back from the snapshot (section 4,
"Two ways back"): steps 0 to 3 do not apply (the node does not run); `systemctl stop hcd && systemctl disable hcd` and
the drop-in of step 4, then steps 5 and 6, the restore, the cleanup and DSE's start. Then, on every DSE node, `nodetool
upgradesstables -a <keyspace> <table>` for the table named; run the inspection again until no node reports
`SSTABLE_WITHOUT_TOC`, and upgrade the node again from 3a.

### <a id="s6-lost-node"></a>A node lost for good during the upgrade

For a DSE node or an HCD 2.0 node that will never come back, never for one that is restarting, being upgraded or rolled
back, or only cut off; every step with the upgrade owner's go-ahead. While the node is in the ring, P1 stops every
further upgrade.
1. Confirm out of band that the node is gone for good (its process stopped, its host retired): no command checks it.
2. `nodetool assassinate <address>` on an upgraded node that shows it `DN` (HCD 2.0 allows it in every mode); never
   through a DSE node during the mixed phase. It logs the expected WARN `assassinate of <address> during the DSE
   upgrade: nothing is streamed, so their ranges keep fewer replicas until a repair after the upgrade`. Then `nodetool
   status` on every node must no longer list it, otherwise stop and report. The node that runs it holds its gossip for
   the ring delay (30 s by default), so the other nodes see it down for about a quarter of a minute: with a replica
   already lost, the ranges it shares with the lost node lose `QUORUM` for that time (unavailable errors and timeouts at
   the clients). Run it at low traffic, from one node only.
3. `nodetool removenode` is refused while the upgrade is in progress (`storage_compatibility_mode <mode> refuses
   removenode: it is not available while the upgrade from DSE is in progress`; on a node outside the mode, while it
   knows DSE peers, the same text with its mode): use step 2. `nodetool removenode force` stays allowed, with the WARN
   `removenode force of [<nodes>] during the DSE upgrade: …`, for a removal that hangs.
4. Until F3, reads at `QUORUM` or `LOCAL_QUORUM` can miss writes that reached only the lost node and one other replica:
   the repair after the upgrade (F3) restores the replicas.
5. No replacement during the upgrade: a new or replacement node refuses to start in a DSE mode, and outside one when it
   knows a DSE peer or sees one in its shadow gossip round (`storage_compatibility_mode <mode> refuses replacing a node:
   …` or `… refuses bootstrapping a new node: …`). Add a new node once every node runs `UPGRADING` and F3 has finished:
   until F3 the nodes that took over the lost node's ranges hold none of its data.
6. After a rollback to DSE, the removed node is back in DSE's ring, down: remove it there with DSE's
   `nodetool removenode`.
7. F1 must not find the node in `compatstatus` (otherwise report it); F3 as usual.

## <a id="a"></a>Appendix A. Error and refusal texts

The texts an operator acts on, from the required build: look a text up by its first words. `<…>` marks a value the node
fills in, `…` a part left out here. "Refused at startup" texts end the start: the node logs them at ERROR and exits.
`<mode>` is the node's `storage_compatibility_mode`. What to do is given here; where a text suggests a remedy (the
override `-Dcassandra.storage_compatibility_mode.ignore_dse_peers=true` of the marker refusal, the restore of `cannot
enter …`, the steps of the batch ERROR), the procedure of this runbook takes precedence. Most refusals of the mode read
`storage_compatibility_mode <mode> refuses <what>: <reason>[; found: <list>]` and are counted in `nodetool compatstatus`
under `Requests refused (upgrade)` by `<what>`. Override properties go into `conf/jvm-server.options` (or
`JVM_EXTRA_OPTS`) as `-D<property>=true`, and none is used without the upgrade owner's decision:
`cassandra.storage_compatibility_mode.allow_ddl` (lifts the freeze of A.7),
`cassandra.storage_compatibility_mode.ignore_dse_restrictions` (A.3),
`cassandra.storage_compatibility_mode.ignore_dse_peers` (A.2).

### <a id="a1"></a>A.1 Configuration of the mode, refused at startup

* `storage_compatibility_mode <mode> refuses commitlog_compression: DSE could not read what it writes after a rollback;
  found: <class>[ <options>]: <problem>` (or `refuses hints_compression`) — the commit log segments and hints files of
  the mode are read by DSE after a rollback, which builds only `LZ4Compressor`, `SnappyCompressor` and
  `DeflateCompressor` (`ZstdCompressor` and `NoopCompressor` are refused, as is an option DSE does not support, such as
  `lz4_high_compressor_level: 18` or any option of `SnappyCompressor` or `DeflateCompressor`); `crc_check_chance` has no
  use there. Use one of these, or remove the key (section 3b
  step 3).
* `storage_compatibility_mode <mode> requires paxos_variant v1, found <variant>: …` — set `paxos_variant: v1`, or remove
  the line (section 6).
* `storage_compatibility_mode <mode> requires paxos_state_purging legacy, found <value>: the other settings write the
  rows of system.paxos without the TTL by which DSE 6 purges them` — set `paxos_state_purging: legacy`, or remove the
  line. A change through JMX (`setPaxosStatePurging`) is refused with the same text.
* `storage_compatibility_mode <mode> requires sstable.selected_format bti, found <format>: DSE 6 only reads its own trie
  format` — set `sstable: selected_format: bti` (section 3b step 3).
* `storage_compatibility_mode <mode> requires the default compression selector, but
  cassandra.sstable.compression.selector.class=<class>: …` — remove that `-D` option from the JVM options.
* `storage_compatibility_mode <mode> requires flush_compression fast or table, found <value>: …` — set
  `flush_compression: fast`, or remove the line (section 3b step 3).
* `storage_compatibility_mode <mode> requires trie index format version bb, but
  cassandra.trie_index_format_version=<value>: DSE 6 cannot read newer trie indexes` — remove the property: the mode
  sets `bb` itself. `… requires trie index format version bb, but the format was already initialised with <version>;
  start with -Dcassandra.trie_index_format_version=bb` — do what it says.
* `cassandra.storage_compatibility_mode.dse_version is '<value>': it must be '6.8.1' or 'none'` — remove the property
  (default `6.8.1`) or set `none` (section 3b step 6b).
* `cassandra.client.storage_compatibility_mode: <value> is not accepted, expected one of [CASSANDRA_4, HCD_1, DSE_6_8,
  DSE_6_9, DSE_5_1, UPGRADING, NONE]` (a client that reads no `cassandra.yaml`, such as `CQLSSTableWriter`) — set the
  property to the node's mode, or remove it (section 3b, "Offline sstable tools").
* `The DSE upgrade marker <path> is not of DSE 6: set the storage_compatibility_mode of the release it names` — the node
  is part of an upgrade from DSE 5.1 (its marker names DSE 5.1). Restart it in `DSE_5_1` and follow
  [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md), never in a DSE 6 mode: it would write sstables and commit log segments DSE 5.1
  cannot read, and the rollback to DSE 5.1 would fail. A marker whose content does not start with `DSE ` refuses no
  mode; one that cannot be read refuses none either, and the node logs the WARN `Unable to read the DSE upgrade marker
  <path> (<error>): the release it names is not checked`: make the file readable by HCD 2.0's user.

Logged at every start in the DSE 6 mode, expected: WARN `Running in storage_compatibility_mode <mode>: the node writes
trie bb sstables with numeric generations and speaks the pre-4.0 dialect with DSE 6 peers`; INFO
`storage_compatibility_mode <mode> sets cassandra.trie_index_format_version=bb, which was not set: …`. With
`uuid_sstable_identifiers_enabled: true`, WARN `storage_compatibility_mode <mode> forces
uuid_sstable_identifiers_enabled off: DSE 6 only parses numeric sstable generations` — set it to `false`. With
`dse_version` `none`, WARN `This node gossips no DSE version (cassandra.storage_compatibility_mode.dse_version=none):
the index range reads of DSE nodes to it fail unless they run with -Ddse.disable_endpoint_group_range_reads=true` —
expected only with the fallback of section 3b step 6b. With `partition_denylist_enabled: true`, WARN
`partition_denylist_enabled is ignored in storage_compatibility_mode <mode>` — nothing to do.

### <a id="a2"></a>A.2 Startup checks, refused at startup

* `cannot enter storage_compatibility_mode <mode>: the node already ran without it; DSE 6 could not read these files
  after a rollback: <files>. Restore the node from its pre-upgrade snapshot` — the node ran HCD 2.0, or an offline tool,
  outside the mode and wrote the files listed, which DSE cannot read and section 4 does not remove (section 4 step 5's
  check stops on them): stop and report. The upgrade owner chooses between a rollback of the node from its snapshot
  (section 4, which restores only `system` and `system_schema`: the tables holding the files listed need their own
  restore from the snapshot, which this procedure does not give) and, only if the node's data is held by
  other replicas, the deletion of the files listed, then the start in the mode, and a repair of the node after the
  switch to `UPGRADING` (F3). If `<metadata_directory>/nodes/local` is missing, that start also moved DSE's node
  metadata to `nodes.migrated`; section 4 step 5 puts back the copy of section 3b step 1. A node set back to the DSE 6
  mode after its start in `UPGRADING` (section 5) gets this refusal, its list holding commit log segments
  `CommitLog-110-…` and/or `cc` sstables: start it in `UPGRADING` again; the way back is closed (F2).
* `storage_compatibility_mode is <value> but the DSE upgrade marker <path> exists: delete it once every node runs this
  software, or set -Dcassandra.storage_compatibility_mode.ignore_dse_peers=true` — the node refuses before it writes
  anything: before the switch to `UPGRADING`, set the DSE 6 mode back; at the switch to `UPGRADING`, check F1 and delete
  the marker as F2 says. The override logs `Ignoring the DSE upgrade marker <path>
  (cassandra.storage_compatibility_mode.ignore_dse_peers=true): DSE peers, if any, are unreachable` at every start: only
  on the upgrade owner's decision, and only once F1 holds.
* `Unable to verify commit log segments on disk: cannot list <directory>` or `Unable to verify sstable files on disk` —
  make the commit log and data directories readable by HCD 2.0's user.
* `Cannot start node if snitch's data center (<dc>) differs from previous data center (<dc>). …` (or `rack`) — with an
  EC2 snitch, set `ec2_naming_scheme=legacy` and DSE's `dc_suffix` (section 1 item 0) and start again; otherwise carry
  the snitch settings as section 3b step 3 says; do not use `ignore_dc` or `ignore_rack`.

Logged: INFO `Wrote the DSE 6 upgrade marker <path>` at the first start, expected. WARN `Unable to write the content of
the DSE 6 upgrade marker <path>: write the line 'DSE 6 upgrade in progress' into it, or a start in the mode of the other
DSE release is not refused` — write that line into the file. ERROR `Unable to write the DSE 6 upgrade marker <path>:
create it by hand, or a later start without the DSE 6 mode is not refused` — create the file by hand with the line `DSE
6 upgrade in progress` (the release the check of appendix A.1 reads), owned by HCD 2.0's user. WARN `Unable to check for
the DSE upgrade marker <path>: the start with storage_compatibility_mode <value> is not refused by it` — the metadata
directory cannot be searched, so a start outside the mode went ahead without the check of the marker: make the directory
searchable by HCD 2.0's user. If a DSE node still runs, the node has started outside the mode, the point of no return:
stop it and report to the upgrade owner. WARN `The DSE node metadata files in <dir> changed since the import recorded by
<marker>: importing DSE's files again. …` — DSE's node metadata changed while the import marker stayed (a rollback
without section 4's cleanup, or a crash of HCD 2.0 between its copy of a truncation record into `nodes/local` and the
rewrite of the marker, appendix A.10): the files are imported again, nothing to do. A node upgraded again after a
rollback with the cleanup, which removes the marker, logs instead the INFO `Wrote the DSE node metadata import marker
<path>; the nodes/ files stay in place for a rollback`, as at its first upgrade. WARN `Failed to archive CC4 nodes
directory from <dir> to <dir>; migration will be attempted again on next restart but is idempotent` at a start outside
the mode — make the metadata directory writable by HCD 2.0's user; the move is tried again at the next start.

### <a id="a3"></a>A.3 DSE access controls, refused at startup

* `storage_compatibility_mode <mode> refuses starting with DSE access controls: this software does not enforce them;
  found: [<entries>]` (each entry `RESTRICT role '<role>' on <resource>: [<permissions>]`, `row-level grant role
  '<role>' on rows/…: [<permissions>]` or `table <ks>.<table> restricted to rows`; at most 100, then `and <n> more`) —
  the node checks its own replica of `system_auth.role_permissions` and the schema, once, before it joins. Roll the node
  back (section 4), remove them on DSE ("Security first"), run section 1 item 0 again (the preflight on every DSE node,
  which sees every replica), then upgrade the node again from section 3. A control already removed on DSE while this
  node was down: once the node is rolled back, DSE's hints deliver the removal; its preflight must no longer report it
  before it is upgraded again; if it still does, stop and report. A row of a partition the node no longer owns: once the
  node is rolled back, `nodetool cleanup system_auth` on it. The override `ignore_dse_restrictions` lets the node start
  and logs `Dropping DSE access controls this software does not enforce
  (cassandra.storage_compatibility_mode.ignore_dse_restrictions=true): [<entries>]`: only on the upgrade owner's
  decision, access opening up accordingly.

Logged, nothing refused: WARN `Dropping DSE AUTHORIZE FOR delegations this software does not have: [<entries>]`
("Security first", rule 2). WARN `No system_auth.role_permissions in the schema: no DSE grant to check` — a node DSE ran
always has that table: stop the node and report it. At the first reads of the grants: WARN `Ignoring the unknown
permission '<p>' granted to role '<role>' on '<resource>' in system_auth.role_permissions; grant an equivalent if one
exists (logged once per permission name)`, WARN `Ignoring the permission '<UPDATE or TRUNCATE>' granted alone to role
'<role>' on '<resource>' in system_auth.role_permissions: MODIFY would also grant <the other>; GRANT MODIFY if both are
needed (logged once per role and resource)`, WARN `Ignoring the grants to role '<role>' on '<resource>' in
system_auth.role_permissions: the name cannot be parsed (<error>) (logged once per resource name)` and `…: resources of
type '<type>' do not exist here (logged once per resource type)`, and INFO `Reading UPDATE and TRUNCATE granted together
to role '<role>' on '<resource>' in system_auth.role_permissions as MODIFY (logged once)` — "Security first", rule 2;
grant what is needed once every node runs `UPGRADING`.

### <a id="a4"></a>A.4 DSE features outside DSE core and materialized views, refused at startup

* `storage_compatibility_mode <mode> refuses starting with DSE features: this software does not support them; remove
  them on DSE as the preflight report says; found: [<traces>]` (`this node's workloads [...]`, `this node's graph true`,
  `this node's workload <w>`, `keyspace <ks>`, `graph keyspace <ks>`, `search index <ks>.<table>.<index>`, `directory
  <data>/solr.data`) — the node checked its schema, its data directories and `nodes/local`
  (an unreadable `nodes/local` fails the start with its read error: make it readable, or restore it from the copy of
  section 3b step 1). A trace of this node: roll it back (section 4), remove the trace on DSE (section 1 items 1b and 2,
  appendix B; [PREFLIGHT.md](PREFLIGHT.md) gives what to do per finding) and upgrade it again. A keyspace or search
  index created on DSE after the preflight: as the next item.
* `storage_compatibility_mode <mode> refuses starting with these materialized views: this node can't maintain them; drop
  them on DSE, or let an unfinished build end there, as the preflight report says; found: [materialized view <ks>.<view>
  <reason>, …]`: the list names every view to deal with; the others are kept. The reason `is not built on this node`
  means that the node has no built marker of the view in `system.built_views`: roll the node back (section 4), let the
  build finish on DSE (`nodetool viewbuildstatus`), run its preflight again and upgrade it again. The other reasons are
  `filters with LIKE`, `filters with OR`, `has more than one regular base column in its primary key`, `filters on column
  <column>, which its base table doesn't have`, `has no base table of id <id>` or `doesn't have the columns DSE derives
  for it: …` — a view of section 1 item 2, or one whose schema DSE left inconsistent (as is a start that fails to load
  the schema with `Materialized view <ks>.<view> has version <n>, which this release doesn't know`): roll the node back
  (section 4) and, if no other node runs HCD 2.0, drop the view on DSE as section 1 item 2 says, run section 1 item 0
  again and upgrade the node again; otherwise make no change on DSE, upgrade no further node and report to the upgrade
  owner (section 0).
* `Unable to find Index class '<class>'` when a keyspace is opened at the start — an index of a class HCD 2.0 cannot
  load, created on DSE after the preflight or one the preflight missed. This is the recovery from a mistake: schema
  changes are forbidden in the mixed phase and upgraded nodes refuse them, but a DSE node cannot be stopped from
  accepting one. Roll the node back (section 4). If no other node runs HCD 2.0, `DROP INDEX <keyspace>.<index>` (or
  `DROP MATERIALIZED VIEW <keyspace>.<view>`) on DSE, run section 1 item 0 again (the preflight on every DSE node, the
  aggregate, the new schema version written down, which P9 compares against), then upgrade the node again from 3a.
  Otherwise the change came from a schema change in the mixed phase: make no change on DSE, upgrade no further node and
  report to the upgrade owner (section 0). Never set `-Dcassandra.index.unknown_custom_class.ignore=true` on part of
  the cluster to get past it: that node loads the index as one that does nothing, and the upgraded nodes without the
  property that take its schema cannot load it (ERROR `Unable to merge schema from <peer>`).

### <a id="a5"></a>A.5 SAI on-disk version: nothing refused

No text: the storage mode selects the SAI on-disk version and nothing checks it at startup (section 2).

### <a id="a6"></a>A.6 Security settings that need tables DSE lacks, refused at startup

* `storage_compatibility_mode <mode> refuses <settings>: it is not available while the upgrade from DSE is in progress`
  (`<settings>` naming those set among `network_authorizer`, `cidr_authorizer` and `authenticator`) — during the upgrade
  use `AllowAllNetworkAuthorizer`, `AllowAllCIDRAuthorizer` and `PasswordAuthenticator` (not `MutualTlsAuthenticator`
  or `MutualTlsWithPasswordFallbackAuthenticator`; `internode_authenticator: MutualTlsInternodeAuthenticator` is
  allowed); set the others once every node runs `UPGRADING`.

### <a id="a7"></a>A.7 Operations refused during the upgrade

`storage_compatibility_mode <mode> refuses <operation>: it is not available while the upgrade from DSE is in progress`,
counted under `<operation>`. Refused on a node in the DSE 6 mode, and on a node outside it while it knows a DSE peer
(`compatstatus` `DSE peers` not 0), with that node's mode in the text:
* `repair`, `decommission`, `move`, `removenode`, `rebuild`, `bootstrap resume`, `join` (a node that has not completed
  its bootstrap), `import`, `refresh`, `resetlocalschema`, `rebuild_view`, `changing paxos_variant to <variant>` (a v2
  variant) — wait for the switch to `UPGRADING` (section 1 item 5); for a node gone for good, section 6, "A node lost
  for good during the upgrade" (`nodetool assassinate`, never `removenode`).
* `bulk load` — logged at WARN by the receiving node, `<tag> Refusing the stream #<plan> from <peer>:
  storage_compatibility_mode <mode> refuses bulk load: …`; the sender (`sstableloader`) sees the stream fail. The load
  may already have reached the DSE nodes: treat it as partial and run it again, whole, once every node runs `UPGRADING`.
* At startup, `bootstrapping a new node` or `replacing a node` (also a new or replacing node outside the mode that knows
  a DSE peer or sees one in its shadow gossip round) — add or replace nodes once every node runs `UPGRADING`, and after
  a node lost for good once F3 has finished (section 6, step 5).

Refused in the DSE 6 mode only:
* `schema change` and `role or permission change` (`GRANT`, `REVOKE`, `CREATE`/`ALTER`/`DROP ROLE` or `USER`,
  `ADD`/`DROP IDENTITY`, even with `IF [NOT] EXISTS`; a schema statement that changes nothing, a `CREATE … IF NOT
  EXISTS` of an existing object or a `DROP … IF EXISTS` of a missing one, runs) — run them after the switch to
  `UPGRADING`. The freeze is lifted by `-Dcassandra.storage_compatibility_mode.allow_ddl=true`, which this procedure
  does not use: DSE nodes read the same schema and `system_auth` rows. A schema change made with it does not reach the
  DSE nodes while the node runs HCD 2.0 (section 0), and after a rollback DSE reads only what it has: a table option DSE
  does not know is replaced by DSE's default (a table created without a `compaction` gets HCD 2.0's default
  `UnifiedCompactionStrategy`, and DSE logs the ERROR `Unexpected error parsing compaction option for <ks>.<table>.
  Defaults will be used instead`). With it, a `GRANT` of a permission DSE does not have (`UNMASK`, `SELECT_MASKED`), or
  a `GRANT ALL`, gets the client warning `<permissions> not granted to role '<role>' on <resource>:
  storage_compatibility_mode <mode> writes only the permissions DSE has`, and a `REVOKE ALL` the client warning `Role
  '<role>' was not granted UNMASK, SELECT_MASKED on <resource>` (those two are never written in the mode): nothing to
  do.
* `CREATE MATERIALIZED VIEW` (with or without `allow_ddl`; with `materialized_views_enabled: false`, the default, the
  client gets `Materialized views are disabled. Enable in cassandra.yaml to use.` instead, not counted) — section 0,
  "Materialized views are kept".
* `partition denylist` (loading, adding or removing an entry) — available after the switch to `UPGRADING`.
* An entire-sstable stream, with its own text: `storage_compatibility_mode <mode> refuses entire-sstable streams of
  sstables DSE 6 does not read: DSE could not read what it writes after a rollback; found: <format>-<version> from
  <peer>; set stream_entire_sstables: false on the nodes outside the mode` (in the stream error of the node in the DSE 6
  mode; the stream session fails) — set `stream_entire_sstables: false` on the sending node, restart it, and run the
  operation again (section 5, F2).

A `REVOKE MODIFY` (or `REVOKE ALL`) on a data resource (`ALL KEYSPACES`, a keyspace or a table) where DSE granted
`UPDATE` or `TRUNCATE` alone (once the freeze is lifted; HCD 2.0 has no `REVOKE UPDATE` or `REVOKE TRUNCATE`) also
removes that grant, with the client warning, also logged at INFO, `Revoked <permission> (a DSE permission), granted
alone to role '<role>' on <resource> and not honoured here`; a `REVOKE MODIFY` can also get the client warning `Role
'<role>' was not granted MODIFY on <resource>`. The DSE grant is removed all the same: nothing to do.

Allowed, with a WARN: `assassinate of <node> during the DSE upgrade: nothing is streamed, so their ranges keep fewer
replicas until a repair after the upgrade` (and the same for `removenode force`) — section 6. `nodetool upgradesstables`
and `recompress_sstables` are allowed. `TRUNCATE` runs, through an upgraded node or a DSE node, and stays in effect
across a rollback: DSE reads the truncation records from `<metadata_directory>/nodes/local`, into which a node in the
DSE 6 mode copies its own (appendix A.10), and section 4 runs `dsepreflight --truncation-records` before DSE starts,
which copies those the file lacks (after a crash, a failed copy, or a run of HCD 2.0 outside the mode). They are lost
when DSE starts without that run having exited 0, or when the restore of section 4 replaced `system.local` before it:
DSE then applies the hints other nodes held for it from before the `TRUNCATE` and its commit log mutations from before
it, and replays to every replica the batches from before it that it kept in `system.batches` (a batch another node
replays is filtered by that node's own record): the truncated rows come back, and read repair and the next repair copy
them to the other replicas (a `TRUNCATE` leaves no tombstone). A `TRUNCATE` HCD 2.0 had not acknowledged when it stopped
without a drain can also be lost: its record can be only in a `CommitLog-6-*.log` segment, which that run does not read
(it prints a note when such segments are left); run that `TRUNCATE` again on DSE after the rollback. If that happened,
report it: truncating the table again also deletes the writes made since, which is the upgrade owner's decision. A node
that runs HCD 2.0 does not filter LWT commits by the truncation records: a commit from before a `TRUNCATE` that reaches
it afterwards is applied (a replica that missed the commit receives it when a later LWT or serial read of the partition
completes it, which can be long after the write), and the row comes back on that replica, then on the others with read
repair and repair. This holds for HCD 2.0 in general, during the upgrade and after it: do not truncate a table written
with LWTs, empty it with `DELETE`. In every mode, `Index class '<class>' is the DataStax Enterprise name of the
storage-attached index, accepted only in a schema loaded from DSE; use 'StorageAttachedIndex' instead` — use `USING
'StorageAttachedIndex'`.

### <a id="a8"></a>A.8 Reads

`storage_compatibility_mode <mode> refuses read with <feature>: it is not available while the upgrade from DSE is in
progress` (`an index hint`, `an SAI optimizer option` (`WITH optimizer_options` on a `SELECT` that filters rows), `a
disjunction (OR) in the WHERE clause`, `a nested group of conditions in the WHERE clause`, `a row-filter expression of
kind <n>`, `a user-defined row-filter expression`, `a map entry compared with <operator>`, `the <operator> operator`,
`GROUP BY with a selector function`, `a LIKE pattern other than '<term>%', '%<term>' or '%<term>%'`, and in the upgrade
from DSE 5.1 `an IN restriction on a filtered column`) — change the query or wait for the switch to `UPGRADING`. For an
SAI optimizer option the client may get `SAI optimizer options are not supported in clusters below DS 20.` instead, and
for an index hint `Index hints are not supported in clusters below DS 12.` (not counted): same remedy.

### <a id="a9"></a>A.9 Gossip, schema and messaging, logged

* WARN `No DSE peers found: once every node runs this software, delete the DSE upgrade marker <path> and restart the
  node with storage_compatibility_mode UPGRADING` — the cue for section 5 once every node runs HCD 2.0.
* INFO `Answering with no schema the schema pulls of DSE nodes (first: <peer>): …` — expected (section 3b, "Expected
  load"). INFO `Answering with a failure the schema pulls of peers not at this node's messaging version (first:
  <peer>): …` — expected while nodes are being switched to `UPGRADING`.
* WARN `Ignoring the schema pushes of peers not at this node's messaging version (first: <peer>): in the DSE modes a DSE
  node's schema change does not reach this node`, and ERROR `… unexpected exception caught while deserializing a
  message` with `Unknown column <column> during deserialization` — a schema change was made on DSE: section 0.
* INFO `storage_compatibility_mode <mode>: <keyspace> keeps its loaded definition until storage_compatibility_mode is
  UPGRADING; tables and columns added then include: [...]` — expected.
* INFO `DSE compatibility mode: connecting to the DSE peers [<peers>] with the pre-4.0 handshake` — expected at a start
  (section 3b step 4) while a saved peer is a DSE node; absent on a single node and usually on the last node upgraded.
  INFO `DSE compatibility mode: <peer> is at messaging version <version>; reconnecting with the 4.0-style handshake` and
  `DSE compatibility mode: <peer> is at messaging version <version> now; remaking the connection made in the dialect` —
  expected when a DSE peer comes back upgraded. WARN `DSE compatibility mode: could not read the saved peers; …` —
  report it if a DSE node stays `DN` here.
* INFO `DSE compatibility mode: also listening with TLS only on <address> (ssl_storage_port) for DSE nodes` — expected
  with internode TLS (section 3b step 4).
* WARN `DSE compatibility mode: not retrying the encrypted internode connections to <peer> in plain text; check that it
  accepts TLS on port <port>`, at most once a minute per peer — TLS to that node fails: fix its `internode_encryption`,
  `ssl_storage_port`, certificates or truststores, or this node's (section 1, "Internode TLS: no plain-text retry
  towards DSE nodes"); until then the connections to it keep failing.
* WARN `<connection> not sending <verb>: the verb does not exist in the pre-4.0 dialect this peer speaks (DSE
  compatibility mode)`, counted as `verb <verb> to a DSE peer` — report any not explained by an operator action.
* WARN `Peer <peer> gossips NET_VERSION <n>: it is not a DSE 6 node, the only kind of peer supported below messaging
  version 4.0 in storage_compatibility_mode <mode>` — a node of another release joined: stop and report. WARN `Ignoring
  the NET_VERSION '<value>' gossiped by <peer>: not a messaging version` — report it.
* INFO `Sent NET_VERSION <version> to the live DSE peers [<peers>] before the shutdown, and each took it: they dial this
  node at DSE version <version> if it comes back as DSE` — expected at every drain of an upgraded node while DSE nodes
  are up. WARN `Sent NET_VERSION <version> to the live DSE peers [<peers>] before the shutdown, and [<peers>] did not
  confirm it: those may dial this node at a pre-4.0 version if it comes back as
  DSE` (the peers named include the DSE nodes that are down), `Sent no NET_VERSION before the shutdown: the DSE peers
  [<peers>] are down, and may dial this node at a pre-4.0 version if it comes back as DSE` or `Could not send a DSE
  NET_VERSION to the DSE peers before the shutdown; the drain goes on` — nothing to do while the node stays on HCD 2.0;
  if it is rolled back, the early restarts of the DSE nodes (section 4, "After the last rollback"). A DSE node can be
  named although it took the version, when its answer needed a new connection: the restarts are the safe side.
* WARN `peer <peer> attempted a pre-4.0 streaming connection (requested version <v>): streaming with DSE peers is not
  supported in storage_compatibility_mode <mode>` — a DSE node tried to stream to this node (a repair or another
  operation run on DSE during the mixed phase): find it and stop it (section 1 item 5).

### <a id="a10"></a>A.10 Commit log, hints, Paxos and batchlog

* INFO `Deleted DataStax Enterprise 6 commit log segment <file>, read at the start; any mutations of unknown tables were
  skipped` — expected once per DSE segment at the first start; nothing to do. WARN `Failed applying mutation for
  keyspace <keyspace> in segment <segment>` — the start fails and the segment stays: stop and report it.
* WARN `Left DSE 6 hints file <path> in place, it cannot be dispatched: <reason>` (a compressed or encrypted file, a
  `-v1` name with another version, a header failing its checksum, a file cut short or with unreadable parameters) — the
  file is not loaded, and F1 fails while it is there. Stop the upgrade and report it: the upgrade owner decides between
  a rollback of this node (DSE delivers its own file) and moving the file, with its `-Statistics.hints` and `.crc32`
  companions (DSE writes them when it closes the file), out of the hints directory while the node is stopped, F3 then
  bringing back its writes that reached at least one replica (a write acknowledged at consistency `ANY` only by the hint
  is lost with the file).
* WARN `Marked DSE 6 hints file <file> as corrupt, left in place: <cause>` (a damaged record, a hint that does not
  decode, or `the hint at byte <n> failed its checksum and was skipped, the rest of the file was dispatched`, after the
  WARN `Failed to read a hint for … - digest mismatch for hint at position <n + 8> …`, which names where the hint's body
  starts) — never the disk failure policy; not sent again until the next start, which tries it again (the hints
  delivered before are sent again; the `CorruptedHintsOnDisk` metric counts every hint of the file). If it stays, report
  it; with the upgrade owner's go-ahead, stop the node and move the file out of the hints directory with its `.crc32`
  and `-Statistics.hints` companions (the files whose names start with the same `<host id>-<timestamp>-v1`), and F3
  brings back its writes that reached at least one replica (a write acknowledged at consistency `ANY` only by the hint
  is lost with the file; `nodetool truncatehints` without an address deletes every hint of the node).
* WARN `Skipped <t> hints of unknown tables and <c> of unknown columns in DSE 6 hints file <file>; last: <…>` (at most
  once a minute per file) — hints of DSE-only tables (such as `system_distributed.nodesync_status`, expected) or of
  tables or columns dropped on DSE while it held them; the hints of unknown columns are lost writes: F3 brings back
  those that reached at least one replica.
* A DSE hints file for a host not in the ring stays on disk (`nodetool listpendinghints` lists that host id with
  `Unknown` as address, rack, DC and status): section 3b step 0 stops on it unless the upgrade owner approves keeping
  it; then F2 of section 5, with the node stopped, moves it out of the hints directory with every other file whose name
  starts with that host id; F3 brings back its writes that reached at least one replica (a write acknowledged at
  consistency `ANY` only by the hint is lost with the file). `nodetool truncatehints` cannot name a host that is not in
  the ring, and without an address it deletes every hint of the node.
* WARN (at most every 10 minutes per node) `Hints not acknowledged by DSE node <node>: <n> in file <file>; the file is
  sent again from the first page not acknowledged. If this repeats with the node up, not overloaded and reachable over a
  stable connection, and NodeSync off on DSE 6 nodes, it may be failing to apply a hint, which holds back the hints to
  that node until that hint is applied or expires` — section 3b, "Hints to DSE nodes".
* WARN `DSE 6 compatibility mode: a hint for <host ids> of <tables> was not stored: <reason>; repair the tables`, WARN
  `DSE 6 compatibility mode: batch <id> is kept in the batchlog and replayed again …` and WARN `DSE 6 compatibility
  mode: batch <id> kept in the batchlog is removed at the end of its gc grace …` — section 3b, "Hints files of an
  upgraded node"; F3 repairs what they miss.
* `Not a DSE 6 messaging version: <n>` on a read of `system.paxos` — section 6.
* ERROR `Batch <id> of system.batches was written by another version of the software, at messaging version <v> that
  this node does not decode; it is kept and not replayed. …`, and `<n> batches of system.batches written by another
  version of the software, …` (`1 batch of …` for one) at a failed `nodetool replaybatchlog` or decommission — section
  6.
* ERROR `Batchlog replay failed`, cause `Batch <id> of system.batches (messaging version <v>) cannot be decoded; …` —
  section 6.
* ERROR `Failed to write the truncation records into DSE's node metadata file (<reason>); the drain and the next start
  write them again` — a copy at a `TRUNCATE` failed; the record stays in `system.local`. The drain and the next start
  copy every record again, and fail while the copy fails: the drain ends without `DRAINED`, the start stops with the
  cause in its ERROR. A failed write or sync is a disk error: the copy at the `TRUNCATE` also applies
  `disk_failure_policy` (`stop` stops the node's transports, `die` stops the node). Fix the cause it names (the
  permissions of `<metadata_directory>/nodes`, a full disk, a failed sync of `<metadata_directory>/nodes`, a
  `local.old`, an unexpected layout of the file: report the last two). A node rolled back without a drain gets the
  records from `dsepreflight --truncation-records` (section 4), which completes a write DSE left (`local.old`) first.
* WARN `Wrote the truncation records into <file> but could not rewrite the import marker: the next start imports DSE's
  node metadata files again` — nothing to do: the next start logs the WARN `… changed since the import …` of appendix
  A.2. WARN `Not writing the truncation records into <file>: an interrupted write left local.old` — report it. WARN
  `DSE 6 compatibility mode: no <file>, so DSE does not see this node's truncation records after a rollback` — the node
  has no `nodes/local`: its rollback is the rollback from the snapshot (section 4, "Two ways back").
* WARN `Skipped batch replay of <id> due to <reason>` — the batch is deleted and its writes are dropped. A table HCD
  2.0 does not have (a DSE-only table, or one dropped before the upgrade) in the reason: nothing to do; any other reason
  (a cut or damaged mutation): repair the tables of the batch after the switch to `UPGRADING`.

### <a id="a11"></a>A.11 The preflight tool (`dsepreflight`)

Node mode (section 1 item 0, P0): exit 0 ready (warnings included), 1 a blocking finding, 2 not inspected. Every finding
has a stable code and a one-line message with the values found; [PREFLIGHT.md](PREFLIGHT.md) gives what to do for each
code, and appendix B lists the blocking codes. `EC2_NAMING` (a warning): `ec2_naming_scheme=legacy` and DSE's
`dc_suffix` in HCD 2.0 (section 1 item 0). `INTERNODE_TLS` (DSE encrypts internode traffic): carry the keys of
`server_encryption_options` HCD 2.0 accepts and `ssl_storage_port`, keeping `legacy_ssl_storage_port_enabled: false`
(section 3b step 3); on DSE 6.9.7 and later it blocks when DSE's `enable_legacy_ssl_storage_port` is not set to a value
DSE reads as true (`…; DSE 6.9.7 and later need it true`: section 1, "Internode TLS on DSE 6.9"); otherwise a warning
(on DSE 6.8, remove the key from DSE's file if it is there). `HINTS_COMPRESSION` (blocking: `hints_compression` set, or
compressed or encrypted DSE hints files left; section 1, "Required DSE release"); `HINTS_UNREADABLE` (a warning: a DSE
hints file whose header cannot be read): run the tool again.

Aggregate mode (`--aggregate <directory>`): exit 0 ready, 1 not ready, 2 usage error. It blocks unless every report is
ready (`NODE_BLOCKED`), with one DSE line (`MIXED_RELEASES`, a warning for different patch releases of the line), one
schema version (`SCHEMA_DISAGREEMENT`), one cluster (`CLUSTER_NAMES`), a report for every DSE node of every
`nodes/peers` (`MISSING_REPORT`), one report per node (`DUPLICATE_REPORT`), readable node reports (`UNREADABLE_REPORT`,
`<file> (not a node report of format 2)` among others: remove that file, or run the tool again on that node), at least
one report (`NO_REPORT`), and one `storage_port` (`MIXED_STORAGE_PORTS`, `the DSE nodes differ in their storage_port:
…`): make the `cassandra.yaml` of every DSE node set the `storage_port` DSE runs with, the same on every node, check
DSE's JVM options as below, run the tool again on those nodes, and carry that `storage_port` into HCD 2.0 unchanged.
`UPGRADED_PEERS` notes the nodes already on HCD 2.0. It warns `INTERNODE_TLS` when the DSE nodes differ in
`internode_encryption` or, with encryption, in `ssl_storage_port`: make them equal on DSE.

The tool reads `cassandra.yaml` only. So, before the first upgrade, on every DSE node while DSE runs, check by hand: (1)
DSE's command line: as root, take the pid of DSE's Java process (`ss -Htlnp` lists each listening port with its
process), then `tr '\0' ' ' < /proc/<pid>/cmdline | grep -oE
'cassandra\.((ssl_)?storage_port|native_transport_port)=[^ ]*'` prints, besides at most one
`cassandra.native_transport_port=` value (the main port DSE serves: section 1, "One native port"), only storage port
values equal to the file's: each `cassandra.storage_port=` value equal to the `storage_port` of its `cassandra.yaml`
(7000 if it sets none) and, with internode encryption, each `cassandra.ssl_storage_port=` value equal to its
`ssl_storage_port` (7001 if it sets none), the same on every DSE node (DSE honours both options over the file); (2)
the port DSE listens on: `grep 'Starting Messaging Service on' <DSE's log directory>/system.log` (if it prints nothing,
the rotated archives, newest first:
`unzip -p <DSE's log directory>/system.log.1.zip | grep 'Starting Messaging Service on'`, then `system.log.2.zip` and so
on, stopping at the first that prints a line; if none does, (1) is the only check). grep prints every start's lines, the
last start's last. In the last start's lines, whatever their number and order, compare the port of the line that is not
the file's `ssl_storage_port` with the `storage_port` the tool compared, the same on every DSE node; a line with neither
of the file's ports means an option overrides one. If internode TLS is on and every line of the last start gives the
file's `ssl_storage_port` (DSE 6.8 with `internode_encryption: all`), (1) is the only check. If the port differs, or (1)
finds another value, apply the `MIXED_STORAGE_PORTS` remedy above before the upgrade.

Rollback mode (`--paxos-rollback`, section 4 steps 5 and 6, for the rollback from the snapshot only): exit 0 with
`READS_LISTED`, `NOTHING_TO_READ` or `NO_READ_NEEDED`; exit 1 with `NEEDS_ATTENTION` (section 4 step 5); exit 2 for a
usage error, an inspection failure or a run after the restore. Its cqlsh files start with `-- INCOMPLETE:` or `-- NOTE:`
after an exit 1.

## <a id="b"></a>Appendix B. DSE features to remove or disable before the upgrade

Everything below is done on DSE, before section 1 item 0. "Blocks" means the preflight exits 1 (its code in brackets);
"refuses" means an upgraded node also refuses to start.

| Feature or setting | What to do on DSE | Check |
|---|---|---|
| DSE Search (Solr) | `DROP SEARCH INDEX ON <ks>.<table>` for each; delete the `solr.data` directories (and `solr_data_dir` of `dse.yaml`); restart Search nodes as plain Cassandra nodes (section 1 item 1b). `solr_admin` stays. | blocks [`SEARCH_INDEX`, `SOLR_DATA`], refuses |
| DSE Graph | migrate the data; drop the keyspaces with a non-null `graph_engine`; restart Graph nodes as plain Cassandra nodes | blocks [`GRAPH_KEYSPACE`], refuses |
| DSE Analytics (Spark, Hive), DSEFS, CFS | migrate what is needed; drop `dse_analytics`, `HiveMetaStore`, `dsefs` (or `dsefs_options.keyspace_name`), `cfs`, `cfs_archive`, empty or not; set `dsefs_options.enabled: false`; restart Analytics nodes as plain Cassandra nodes | blocks [`NON_CORE_KEYSPACE`, `DSEFS`], refuses |
| DSE Advanced Replication | stop it, set `advanced_replication_options.enabled: false`, migrate and drop `dse_advrep`, empty or not; delete its directory | blocks [`ADVANCED_REPLICATION`], refuses |
| Workloads other than Cassandra | restart each such node as a plain Cassandra node (no `-s`, `-k`, `-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` 0 in `/etc/default/dse`) while every other node is up | blocks [`NON_CORE_WORKLOAD`], refuses |
| `RESTRICT`, row-level access control, scheme permissions | "Security first" | blocks [`RESTRICT`, `ROW_LEVEL_ACCESS`, `SCHEME_PERMISSIONS`], refuses (the first two) |
| LDAP or Kerberos, LDAP role management, other DSE security classes | internal authentication (`authentication_options.default_scheme: internal` without `other_schemes`, `role_management_options.mode: internal`) | blocks [`AUTH_SCHEME`] |
| NodeSync | the service off for good (section 1 item 3); the per-table flag off (section 1 item 6); regular repairs after the upgrade (section 5) | warns [`NODESYNC`] (the service and the per-table flag are not checked: P4 and section 1 item 6) |
| Encrypted tables, transparent data encryption | decrypt (`ALTER TABLE … WITH compression = {'class': 'LZ4Compressor'}`, then `nodetool upgradesstables -a` on every node); `transparent_data_encryption_options.enabled: false` and a restart of every node with the keystore it names still in place; `system_info_encryption` off in `dse.yaml` (`enabled: false`), a restart of DSE on every node with its whole `system_key_directory` still in place, `system/system_table_keytab` included, then, once DSE runs with it off on every node, `nodetool upgradesstables -a system batches paxos` and `nodetool upgradesstables -a system_backups` on every node, and, with that directory still in place, the wait until the hints files written before are delivered (`HINTS_COMPRESSION`); the four system tables are not altered (section 1, "Required DSE release": what happens without the directory's original keytab) | blocks [`TDE_TABLE`, `TDE_COMMITLOG`] |
| Tiered storage, DSE-only compaction or compression classes | `ALTER TABLE … WITH compaction = {'class': 'SizeTieredCompactionStrategy'}` (or `LeveledCompactionStrategy`); remove `tiered_storage_options` | blocks [`TIERED_STORAGE`, `UNLOADABLE_CLASS`] |
| Indexes of a class HCD 2.0 cannot load (other than Search; SASI among them) | `DROP INDEX`; recreate as SAI after the switch to `UPGRADING` if needed | blocks [`UNLOADABLE_CLASS`] |
| `VECTOR` columns and ANN workloads (DSE 6.9) | not supported by this upgrade: remove the columns (after dropping the indexes on them; a column of the primary key with its table) or their tables, or move that data by other means; after dropping a column, `nodetool upgradesstables -a <keyspace> <table>` on every node | blocks [`VECTOR_COLUMN`]; warns on dropped vector columns |
| Materialized views that filter with `LIKE` or `OR` or on a column their base table no longer has, or legacy views with several regular base columns in their key; views not built | drop those views (section 1 item 2); let the builds of the others finish | blocks [`MATERIALIZED_VIEW`, `VIEW_BUILD`], refuses |
| JavaScript or other non-Java user-defined functions | rewrite in Java or drop them (and their aggregates) | blocks [`JAVASCRIPT_UDF`, `UDF_LANGUAGE`] |
| `COMPACT STORAGE` tables | `ALTER TABLE … DROP COMPACT STORAGE`; the data stays, but CQL then shows the columns `COMPACT STORAGE` hid (such as `column1` and `value`) and may show regular columns as static: adapt the applications to the table's new columns first, or instead move the data on DSE to a new table without `COMPACT STORAGE` | blocks [`COMPACT_STORAGE`] |
| Legacy authentication tables | check their content is in `roles`, `role_members`, `role_permissions`; drop them | blocks [`LEGACY_AUTH_TABLES`] |
| Keyspaces, types or tables HCD 2.0 cannot load | change them as [PREFLIGHT.md](PREFLIGHT.md) says for the finding | blocks [`UNLOADABLE_KEYSPACE`, `UNLOADABLE_TYPE`, `UNLOADABLE_TABLE`] |
| sstables DSE 6 did not write, or `big` sstables | `nodetool upgradesstables` on DSE (P5) | blocks [`SSTABLE_FORMAT`] |
| Internode TLS on DSE 6.9.7+ without DSE's legacy TLS port | `enable_legacy_ssl_storage_port: true` on every DSE node, at the restarts of step 2 or a rolling restart of its own (section 1, "Internode TLS on DSE 6.9"); in the mixed phase, report to the upgrade owner first (section 3b step 3); check DSE's JVM options by hand (appendix A.11) | blocks [`INTERNODE_TLS`] |
| `hints_compression` in DSE's `cassandra.yaml`, or DSE hints files written compressed or encrypted | remove the key with the restarts of step 2; with every node up, wait until DSE has delivered the files written before (section 1, "Required DSE release"); for encrypted files, `enabled: false` under `system_info_encryption` in `dse.yaml` with the same restart, then, once DSE runs with it off on every node, `nodetool upgradesstables -a system batches paxos` and `nodetool upgradesstables -a system_backups` on every node (the row above), and the same wait with the whole `system_key_directory` still in place | blocks [`HINTS_COMPRESSION`] |
| A second native port (`native_transport_port_ssl` set to another port) | the client cutover to the main port in the restarts of step 2 (section 1, "One native port") | not checked: the `grep` of section 1, "One native port" |
| A DSE release other than 6.8/6.9, DSE 6.8 before 6.8.63 or 6.9 before 6.9.19, or both 6.8 and 6.9 | DSE 6.8 from 6.8.63 on every node, or DSE 6.9 from 6.9.19 on every node (6.9 preferred; DSE requires 6.9.23 or later to move from 6.8.64 or later) | blocks [`DSE_RELEASE`, `MIXED_RELEASES`] |
| DSE nodes that differ in `storage_port` (none set counts as 7000) | the same `storage_port` in every DSE node's `cassandra.yaml`, the one DSE runs with; DSE's JVM options checked by hand (appendix A.11) | blocks [`MIXED_STORAGE_PORTS`] |
| Proxy login or proxy execution used by applications | make the applications log in as the role they need | warns [`PROXY_GRANT`] |
| `authentication_options.transitional_mode` | every client logs in with valid credentials; `transitional_mode: disabled` | warns [`TRANSITIONAL_MODE`] |
| DSE audit logging | configure HCD 2.0's `audit_logging_options` | warns [`AUDIT_LOGGING`] |
| Encrypted configuration values (`config_encryption_active`) | carry the decrypted values into HCD 2.0's configuration | warns [`CONFIG_ENCRYPTION`] |
| Triggers | build each trigger class against HCD 2.0 and install its jar before the node starts | warns [`TRIGGER`] |
| DSE snitches (`DseSimpleSnitch`, `DseDelegateSnitch`) | the snitch of section 3b step 3, "DSE settings in HCD 2.0" (`GossipingPropertyFileSnitch` with the node's data center and rack); with an EC2 snitch (as `endpoint_snitch`, or as `delegated_snitch` behind `DseDelegateSnitch`), section 1 item 0 | warns [`SNITCH`; `EC2_NAMING`] |
| Continuous paging (DSE drivers) | turn it off in the applications (appendix C) | not checked |

## <a id="c"></a>Appendix C. Client applications

The requirements of the drivers, `cqlsh` and the applications, and what applications see during and after the upgrade,
are in [CLIENTS.md](CLIENTS.md): give it to the application teams at step 0b of the order of work (section 1).
