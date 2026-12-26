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

# <a id="header"></a>Client applications: the in-place upgrade from DSE 5.1, 6.8 and 6.9 to HCD 2.0 (version 1.13)

> **Version 1.13, not for production.** For the teams that develop and run the applications of a cluster that is
> upgraded in place from DataStax Enterprise (DSE) 5.1, 6.8 or 6.9 to HCD 2.0: what to change before the upgrade,
> what the applications see while it runs, and what changes after it. The cluster's operator follows a runbook of their
> own and asks each application team to confirm, before the first node is upgraded, that everything under "Before the
> upgrade" is done.

## <a id="phases"></a>1. How the upgrade looks from a client

The operator upgrades one node at a time: each node stops DSE and starts HCD 2.0 on the same data, while the other nodes
serve the clients. The cluster goes through these phases, and the operator announces the start and end of each:

1. **Preparation, on DSE.** The changes of section 3 are made. From the operator's first inspection of the nodes (the
   *preflight*) a freeze starts: no schema, grant or role change, and, from DSE 5.1, no `TRUNCATE` (section 4.2).
2. **The mixed phase.** Some nodes run DSE, the others HCD 2.0 in a DSE compatibility mode. Every node restarts once.
   Either kind of node can coordinate a request.
3. **The switch to `UPGRADING`.** Every node runs HCD 2.0; one more rolling restart takes the nodes out of the
   compatibility mode. From then on the cluster cannot go back to DSE. Once every node has restarted, the freeze ends.
4. **The switch to `NONE`**, later: one more rolling restart, which lifts the limit on TTLs (section 5.2).

A node can also be rolled back to DSE during the mixed phase: for a client, it is one more node restart.

## <a id="differences"></a>2. What differs between DSE 5.1 and DSE 6

Everything in this document applies to both source releases, except what this table says.

| Topic | From DSE 6.8 or 6.9 | From DSE 5.1 |
|---|---|---|
| Protocol a DSE node negotiates by default | `DSE_V2`, which HCD 2.0 does not accept | `DSE_V1`, which HCD 2.0 does not accept |
| What to pin to native protocol V4 | every driver, and `cqlsh` for `COPY` (section 3.2) | every driver, and `cqlsh` (section 3.2) |
| DSE-only client features to turn off | continuous paging, DSE Graph, insights reporting | continuous paging, DSE Graph |
| Native ports | one port for every node: a second port (`native_transport_port_ssl`) is removed before the upgrade (section 3.5) | the same |
| Thrift | none | every Thrift client moves to CQL before the upgrade |
| Columns dropped before the upgrade (section 3.6) | from DSE 6.9, `VECTOR` columns | columns of a custom type |
| Storage-attached indexes (SAI) during the upgrade | they work; some query features are refused until the switch to `UPGRADING` (section 4.3) | none: DSE 5.1 has no SAI; SASI indexes are dropped before the upgrade, and SAI indexes can be created after the switch to `UPGRADING` |
| DSE release an upgraded node advertises (`dse_version` in `system.peers` of DSE nodes) | 6.8.1 | 5.1.51 |
| Grants that stop working after the upgrade | proxy login and execution, a lone `UPDATE` or `TRUNCATE`, `AUTHORIZE FOR` delegations (after the switch to `UPGRADING`, grant the delegate `AUTHORIZE` and the permissions it grants, which it can then use and grant or revoke as it likes on the resource; for a limited delegation, have a superuser grant them), other DSE-only permissions | proxy login and execution, other DSE-only permissions |
| Filtering of `system` and `system_schema` by permissions (`system_keyspaces_filtering`) | kept (section 3.5) | none: DSE 5.1 has no such setting |
| `IN` that the replicas filter, such as `v IN (1, 2) ALLOW FILTERING` | served | refused until the switch to `UPGRADING` (section 4.3) |
| Writes at consistency `ANY` | can time out on an upgraded coordinator (section 4.5) | the same |

## <a id="before"></a>3. Before the upgrade

### <a id="before-protocol"></a>3.1 Drivers: native protocol V4

Pin every driver to native protocol V4 for the whole upgrade. A DSE node negotiates a DSE protocol version by default,
which HCD 2.0 does not accept (it accepts V3 to V5, and V6 as a beta), and a driver negotiates one version per session:
a session opened on a DSE node at a DSE version cannot use the upgraded nodes. An upgraded node answers a connection
at a DSE version with the error `Invalid or unsupported protocol version (<n>); supported versions are (3/v3, 4/v4,
5/v5, 6/v6-beta)` and logs nothing. V4 is accepted by both. For example:

* Java driver 4.x: `advanced.protocol.version = V4`;
* Python driver: `Cluster(protocol_version=4)`;
* other drivers: their setting of the native protocol version.

Keep the pin until the operator announces that every node runs `UPGRADING`. An upgraded node appears in the
`system.peers` table of the DSE nodes as a DSE node (table of section 2), so a DSE driver may treat it as one: the V4
pin keeps it from using DSE protocol features.

### <a id="before-cqlsh"></a>3.2 `cqlsh`

From DSE 5.1: pin protocol V4 in `cqlshrc`, or start `cqlsh` with `--protocol-version 4`:
```
[protocol]
version = 4
```
Without it, DSE 5.1's `cqlsh` negotiates `DSE_V1` with a DSE 5.1 node and V4 with an upgraded node, connection by
connection, and its `COPY` passes the shell's version to its worker connections, which do not fall back.

From DSE 6: pin V4 the same way in every `cqlsh` that runs `COPY`. The shell negotiates its own connection (`DSE_V2`
with a DSE 6 node, V5 with an upgraded node), and `COPY` passes that version explicitly to its worker connections, so
the driver does not fall back: an upgraded node refuses `DSE_V2`, and a DSE 6 node refuses V5 (a beta version there).
Without the pin, `COPY` fails on the nodes of the other release. HCD 2.0's `cqlsh` passes its version to `COPY` the same
way. Remove a DSE protocol pin first (`dse_version` in the `[protocol]` section of `cqlshrc`, `--dse-protocol-version`):
DSE's `cqlsh` refuses both pins together. A `cqlsh` that is not DSE's own (HCD 2.0's, for example) prints `WARNING:
cqlsh was built against <x>, but this server is <y>.  All features may not work!` on a DSE node: harmless.

### <a id="before-features"></a>3.3 DSE-only client features

Turn off continuous paging, DSE Graph and, from DSE 6, insights reporting before the first node is upgraded: an upgraded
coordinator does not serve them, and continuous paging needs a DSE protocol version.

### <a id="before-lb"></a>3.4 Contact points, load balancing and retries

Every node restarts at least three times during the upgrade (section 4.1), one at a time. So:

* List several contact points, and do not pin statements to one host.
* Use the driver's data-center-aware load-balancing policy with the local data center set, as with DSE. The drivers read
  every node's data center and rack from `system.peers`; DSE and upgraded nodes agree on them.
* Retries: a request refused with `Server is shutting down` (error `Overloaded`, code `0x1001`) was not run and can be
  retried on another node. The Python driver 3.29 retries it on the next host by default; the Java driver 4.x only for
  statements marked idempotent (`basic.request.default-idempotence` is `false` by default); for other drivers, check
  their retry policy. A request that timed out may have run: retry it only if it is idempotent.

### <a id="before-auth"></a>3.5 Authentication, encryption and permissions

* **Authentication.** HCD 2.0 announces `org.apache.cassandra.auth.PasswordAuthenticator`; the drivers' plain-text
  authenticator works with both products. Only DSE's internal authentication (user name and password) is supported:
  every application that logs in with LDAP or Kerberos moves to internal authentication before the upgrade. With DSE's
  transitional mode a client could connect without valid credentials; HCD 2.0, with authentication on, lets no client in
  without a valid login, so every client logs in with valid credentials before the upgrade.
* **Proxy login and proxy execution** do not exist in HCD 2.0: every application that uses them logs in as the role it
  needs before the upgrade.
* **Client encryption.** The client TLS settings of the nodes stay as they are, except `optional` (under
  `client_encryption_options`) on a cluster with a second native port: with one port and `enabled: true`, `optional:
  true` serves TLS and plain text on that port and `optional: false` TLS only, so the operator sets `optional: true` in
  the cutover below when plain-text clients remain, and HCD 2.0 keeps it; turning it off, once every client uses TLS, is
  a later change outside the upgrade. A cluster that has a second native port (`native_transport_port_ssl`) moves to one
  port before the upgrade, in a cutover of every client of that port, with TLS or not: while both ports exist, DSE
  serves the main port (`native_transport_port`, or the port DSE's command line sets) in plain text only; each node the
  operator restarts with one port stops serving the second port and serves TLS on the main port. Each team prepares its
  clients of the second port to connect to the main port (contact points and port; TLS settings unchanged) and confirms
  it to the operator. In the window agreed with the operator, those clients stop (or accept failures) from the first
  node's restart until the operator has restarted every node, checked TLS on the main port of each and announced the
  switch; then they start on the main port. Clients that already use the main port keep working.
* **Grants that stop working.** HCD 2.0 does not read some of DSE's grants, and the role then loses what they gave:
  DSE-only permissions and resources (for example the `SEARCH` permissions, `search/…` and `rpc/…` resources) and,
  from DSE 6, an `UPDATE` or a `TRUNCATE` granted alone on a table or keyspace (the two granted together work, as
  `MODIFY`). The operator reports such grants before the upgrade; check that no application role relies on them, or
  have the role granted `MODIFY` on DSE before the freeze where both are wanted.
* **`RESTRICT` (DSE 6) and row-level access control** do not exist in HCD 2.0 and are removed on DSE before the upgrade:
  a role that a `RESTRICT` kept from a permission it is granted (directly or through another role) then has it, and a
  role that row-level access control limited to some rows of a table reads and writes every row its grants on the table
  allow. Check with the operator that no application role relies on them. If the upgrade owner instead keeps them on
  DSE, the DSE nodes enforce them and the upgraded nodes do not: during the mixed phase the same request can then be
  allowed through one coordinator and refused through the other (section 4.8).
* **`system_keyspaces_filtering` (DSE 6)** is kept: the operator carries it to HCD 2.0, which applies DSE's rules on
  every node and in every mode. When the carried setting is `true`, the rules also apply to the server-side `DESCRIBE`
  of HCD 2.0's `cqlsh` (a hidden keyspace is reported as not found), the trace tables need a `SELECT` grant, as on DSE
  (without it `TRACING ON` shows no trace), and schema change events are best effort: a role that is not a superuser can
  miss the `DROPPED` event of a keyspace it could see (unless it has `DESCRIBE` on `ALL KEYSPACES`) and the `CREATED`
  event of a keyspace it creates.
* **Client certificate authentication and network or CIDR restrictions** (HCD 2.0's mutual TLS authenticators, network
  and CIDR authorizers) are not available until the switch to `UPGRADING`.

### <a id="before-schema"></a>3.6 Schema the upgrade does not support

The operator changes these on DSE before the upgrade; the applications must be ready first:

* **Materialized views** are kept, but for the few HCD 2.0 does not maintain, which are dropped: a view that filters
  with `LIKE` or `OR`, or on a column its base table no longer has, and, from DSE 6.8 or 6.9, a view of DSE's legacy
  format with more than one regular base column in its primary key, which DSE cannot maintain either. The base tables
  keep their data; such a view can be created again once every node runs `UPGRADING`, under HCD 2.0's rules (section
  5.1). A view restricted to rows (row-level access control) is unrestricted or, from DSE 5.1, dropped (section 3.5).
* **`COMPACT STORAGE` tables** lose it (`ALTER TABLE … DROP COMPACT STORAGE`). The data stays, but CQL then shows the
  columns `COMPACT STORAGE` hid (such as `column1` and `value`) and may show regular columns as static: adapt the
  application to the table's new columns first, or ask the operator to move the data to a new table instead.
* **User-defined functions in JavaScript** or another language than Java are rewritten in Java or dropped, with their
  aggregates.
* **Indexes HCD 2.0 cannot load** (SASI among them) and DSE Search indexes are dropped; SAI indexes can replace them
  after the switch to `UPGRADING`.
* **DSE Graph, Search, Analytics and DSEFS** are not part of HCD 2.0: their data is migrated elsewhere first.
* From DSE 6.9, **`VECTOR` columns** and the ANN (vector search) queries on them are not supported by the upgrade: the
  columns or their tables are dropped, or their data is moved by other means.
* From DSE 5.1, **columns of a custom type** (a type outside those of Cassandra 3.11 and DSE's geometric and date range
  types) are dropped, or their tables.
* From DSE 5.1, **Thrift** is turned off: move every Thrift client to CQL.

### <a id="before-confirm"></a>3.7 What to confirm to the operator

Before the first node is upgraded, confirm for each application:

1. every driver pins native protocol V4 (and every `cqlsh` from DSE 5.1, and, from DSE 6, every `cqlsh` that runs
   `COPY`);
2. continuous paging, DSE Graph and insights reporting are off;
3. several contact points, the data-center-aware policy with the local data center, and the retry rules of section 3.4;
4. internal authentication with valid credentials, no proxy login or execution, no reliance on the grants of section
   3.5, no reliance on `RESTRICT` or row-level access control of section 3.5 (or the upgrade owner's acceptance of their
   loss), and, with a second native port, its clients moved to the main port and connecting (3.5);
5. no use of the schema of section 3.6 (the materialized views dropped there, the hidden columns of `COMPACT STORAGE`,
   non-Java functions, SASI or Search indexes, `VECTOR` columns and ANN queries, columns of a custom type, Thrift);
6. the handling of the errors of sections 4.3, 4.4 and 4.6, and the consistency levels of section 4.5;
7. no schema, grant or role change, no bulk load and, from DSE 5.1, no `TRUNCATE`, from the start of the freeze until
   the operator ends it (sections 4.2 and 4.7);
8. no TTL that expires after 2038-01-19T03:14:06Z until every node runs `NONE` (section 5.2).

## <a id="during"></a>4. During the upgrade

### <a id="during-restarts"></a>4.1 Node restarts

Each node may restart on DSE during the preparation (settings the operator changes), then for its upgrade, at the switch
to `UPGRADING`, at the switch to `NONE`, and at any rollback. Before each stop the operator closes the node's client
port and waits 15 s: a request refused then with `Server is shutting down` was not run and can be retried on another
node (section 3.4). While a node is down, requests that need it as a replica can fail with `Unavailable` or time out, as
at any rolling restart.

### <a id="during-freeze"></a>4.2 No schema, grant or role change; no `TRUNCATE` from DSE 5.1

From the start of the freeze until the operator announces that every node runs `UPGRADING`, run no DDL (`CREATE`,
`ALTER`, `DROP` of keyspaces, tables, types, indexes, functions), no `GRANT` or `REVOKE` and no role statement, and, in
an upgrade from DSE 5.1, no `TRUNCATE`. Turn off schema migrations run at application start for that time. An upgraded
node refuses them:
```
storage_compatibility_mode <mode> refuses schema change: it is not available while the upgrade from DSE is in progress
storage_compatibility_mode <mode> refuses role or permission change: it is not available while the upgrade from DSE is in progress
storage_compatibility_mode <mode> refuses TRUNCATE: it is not available while the upgrade from DSE is in progress
```
(`<mode>` is `DSE_6_8`, `DSE_6_9` or `DSE_5_1`; the `TRUNCATE` refusal comes only with `DSE_5_1`). In an upgrade from
DSE 6.8 or 6.9, `TRUNCATE` runs through any node, as on DSE, but do not truncate a table written with LWTs, on HCD 2.0
in general (during the upgrade and after it): rows written with LWTs before the `TRUNCATE` can come back through a node
that runs HCD 2.0; empty such a table with `DELETE`. A schema statement that changes nothing runs: a `CREATE … IF NOT
EXISTS` of an existing object or a `DROP … IF EXISTS` of a missing one; a role or permission statement is refused even
with `IF [NOT] EXISTS`. A DSE node does not refuse them, and a schema change run through a DSE node does not reach the
upgraded nodes: reads and writes of a new table then fail through upgraded coordinators (`table <table> does not exist`,
or `keyspace <keyspace> does not exist`) and, through DSE, at `ALL` (`ReadFailure`/`WriteFailure`); at `QUORUM` they
fail whenever DSE needs an upgraded replica. Those of a table that got a column that way can fail through DSE too, and a
read of a table or view dropped through DSE times out through an upgraded node when it needs a DSE replica. The operator
then has to stop the upgrade. In an upgrade from DSE 5.1, a `TRUNCATE` through a DSE node runs, but its rows can come
back on a node the operator rolls back to DSE. An upgraded node refuses `CREATE MATERIALIZED VIEW` with `Materialized
views are disabled. Enable in cassandra.yaml to use.` or, where the operator enabled views, a new view with
`storage_compatibility_mode <mode> refuses CREATE MATERIALIZED VIEW: it is not available while the upgrade from DSE is
in progress` (an `IF NOT EXISTS` of an existing view then runs and changes nothing); a DSE node does not refuse it.

Through an upgraded node in a DSE mode (`DSE_6_8`, `DSE_6_9` or `DSE_5_1`), the `system` and `system_schema` keyspaces
look as on DSE:
* the drivers' schema metadata, which they read from `system_schema`, shows DSE's definitions of those tables and does
  not list the tables HCD 2.0 adds to `system`, `peers_v2` among them; so does `DESCRIBE` in a `cqlsh` that describes
  from that metadata, such as DSE 5.1's. The `cqlsh` of HCD 2.0 runs `DESCRIBE` on the node, which shows the node's own
  definitions: they list the tables HCD 2.0 adds and the port columns of `system.local`;
* `SELECT broadcast_port, listen_port, rpc_port FROM system.local` returns nulls;
* in `DSE_5_1`, `SELECT release_version FROM system.local` shows only the numbers of the release, without a build
  suffix, as DSE 5.1 cannot read one;
* the `id` of `system.compaction_history` is a `uuid`, as on DSE, so `SELECT toTimestamp(id) FROM
  system.compaction_history` is refused.

This is deliberate, so that a node can go back to DSE; it ends with the switch to `UPGRADING`.

### <a id="during-reads"></a>4.3 Reads refused by an upgraded coordinator

Until the switch to `UPGRADING`, an upgraded node refuses some reads that DSE accepts:
```
storage_compatibility_mode <mode> refuses read with <feature>: it is not available while the upgrade from DSE is in progress
```
`<feature>` is one of `an index hint`, `an SAI optimizer option` (`WITH optimizer_options` on a `SELECT` that filters
rows), `a disjunction (OR) in the WHERE clause`, `a nested group of conditions in the WHERE clause`, `a row-filter
expression of kind <n>`, `a user-defined row-filter expression`, `a map entry compared with <operator>`, `the
<operator> operator`, `GROUP BY with a selector function`, `a LIKE pattern other than '<term>%', '%<term>' or
'%<term>%'`, and in the upgrade from DSE 5.1 `an IN restriction on a filtered column`. For an SAI optimizer option the
client may get `SAI optimizer options are not supported in clusters below DS 20.` instead, and for an index hint `Index
hints are not supported in clusters below DS 12.` Change such queries before the upgrade, or expect them to fail
through upgraded coordinators until the switch to `UPGRADING`.

A LIKE pattern with a `_` or an inner `%` (`'a_b'`, `'a%b'`, `'%a_b%'`), or with no wildcard (`'ab'`), is refused: a
DSE replica would answer it with wrong rows. A prefix (`'ab%'`), suffix (`'%ab'`) or substring (`'%ab%'`) match is
served, also with wildcards escaped with `ESCAPE`. In the upgrade from DSE 5.1, an `IN` that the replicas filter is
refused, because a DSE 5.1 replica fails the read: `IN` on a regular column, on a partition key column when the
partition key is not fully restricted, or on a clustering column that follows an unrestricted one. An `IN` that selects
partitions or rows by their key, such as `k IN (1, 2)` or `k = 1 AND c IN (1, 2)`, is served.

As on DSE, a filtered read above consistency `ONE` that involves a DSE replica can miss a row whose values were written
by separate partial updates.

### <a id="during-serial"></a>4.4 Serial reads under contention

A `SERIAL` or `LOCAL_SERIAL` read coordinated by an upgraded node can fail under contention with a `WriteTimeout` of
write type `CAS` on native protocol V4 (`CAS_WRITE_UNKNOWN` on V5), where DSE answers a `ReadTimeout`. The client gets
an error and no data. Handle it as the `ReadTimeout` of a serial read. The drivers' default retry policies rethrow the
V4 `WriteTimeout` of write type `CAS`; `CAS_WRITE_UNKNOWN` is another kind of error, which a driver may retry on the
next host for a statement marked idempotent (the Java driver 4.x does by default; check the driver's retry policy). This
stays after the upgrade as long as the cluster runs Paxos v1, which the operator keeps for some time after the switch to
`UPGRADING`.

### <a id="during-cl"></a>4.5 Consistency levels

* A DSE node keeps the hints it holds for an upgraded node until it is itself upgraded. So a read at `ONE` or
  `LOCAL_ONE` answered by an upgraded node can miss writes made while it restarted. Where stale reads matter, read at
  `QUORUM` or `LOCAL_QUORUM` during the upgrade.
* With several data centers: the data-center-aware policy with the local data center set, `LOCAL_QUORUM` and
  `LOCAL_SERIAL` in a data center being upgraded, not `LOCAL_ONE`. `EACH_QUORUM` and `QUORUM` work too, through DSE and
  upgraded coordinators alike.
* A write at consistency `ANY` can time out on an upgraded coordinator when the only hint it would write is one DSE
  cannot read (a mutation close to the maximum mutation size): write such mutations at another consistency level.

### <a id="during-prepared"></a>4.6 Prepared statements and counters during the switch to `UPGRADING`

* While the nodes restart into `UPGRADING`, a fully qualified statement prepared on a session with a keyspace gets one
  ID on the nodes still in the DSE mode and another on the nodes already in `UPGRADING`, so a driver that prepares it
  again on a node of the other kind can fail the request with a prepared statement ID mismatch. This stops once every
  node runs `UPGRADING`. A statement prepared on a session without a keyspace keeps the same ID on both kinds of node.
* A counter write whose counter leader has just restarted in `UPGRADING` can fail with `UnavailableException` at
  `QUORUM`: a client retry covers it.

### <a id="during-bulk"></a>4.7 No bulk load

No `sstableloader` into the cluster and no sstables written for it with `CQLSSTableWriter` during the upgrade: an
upgraded node refuses the stream, and the operator forbids it on the DSE nodes. A load an upgraded node refused may
already have reached other nodes: run it again, whole, after the switch. Load data after the switch to `UPGRADING` (with
times past 2038 only after the switch to `NONE`, section 5.2), and run `CQLSSTableWriter` with
`-Dcassandra.client.storage_compatibility_mode` set to the nodes' mode, so that it writes what they write.

### <a id="during-access"></a>4.8 Access control in the mixed phase

Each node enforces its own rules: a request may be allowed by one coordinator and refused by another, for example an
application that still uses proxy login, or a role that relies on a grant of section 3.5.

## <a id="after"></a>5. After the upgrade

### <a id="after-freeze"></a>5.1 When the freeze ends

Once the operator announces that every node runs `UPGRADING`, schema changes, grants, role changes and, from DSE 5.1,
`TRUNCATE` are allowed again, with one exception: no `DROP` of a table, keyspace, function or role until the operator
says so (the nodes first rebuild an index of the permissions and the cluster is repaired). Then also:

* SAI indexes can be created (from DSE 5.1, the first time). Name the class `StorageAttachedIndex` (or `USING 'sai'`):
  DSE's class name is refused with `Index class '<class>' is the DataStax Enterprise name of the storage-attached index,
  accepted only in a schema loaded from DSE; use 'StorageAttachedIndex' instead`. In every mode, `DESCRIBE` and the
  schema of a snapshot show an SAI index created on DSE with `USING 'StorageAttachedIndex'`.
* The materialized views kept from DSE keep working, as on DSE; their hidden columns stay hidden from `SELECT *`,
  `DESCRIBE` and the drivers' schema metadata. Views and their base tables take schema changes again; a view of DSE's
  6.7 format gets DSE's rules for `ALTER TABLE … ADD` and `DROP` on its base table. New views are HCD 2.0 views, only if
  the operator enables them (`materialized_views_enabled: true`; HCD 2.0 calls them experimental and not recommended for
  production; the views kept from DSE work without it). Otherwise `CREATE MATERIALIZED VIEW` fails with `Materialized
  views are disabled. Enable in cassandra.yaml to use.` HCD 2.0's rules for a new view, also one created again from a
  dropped view or from the `DESCRIBE` output of a kept one: a filter on a column outside the base table's primary key
  needs the operator's `-Dcassandra.mv.allow_filtering_nonkey_columns_unsafe=true` on the coordinator, every column of
  the view's primary key needs a restriction (`IS NOT NULL`), a single-column partition key too, at most one regular
  base column may be in the primary key, and `LIKE` is refused. The differences between a view kept from DSE and DSE
  itself are in RUNBOOK-DSE6.md section 0, "Materialized views are kept".
* The permissions DSE does not have, such as `UNMASK` and `SELECT_MASKED`, can be granted, and client certificate
  authentication and network or CIDR restrictions can be configured.
* A `CREATE TABLE` with DSE's `nodesync` option succeeds with the client warning `The unsupported 'nodesync' table
  option was ignored.`: HCD 2.0 has no NodeSync; remove the option from the application's schema scripts.
* The protocol pin of section 3.1 can stay; changing it is an ordinary driver change, outside this upgrade.

### <a id="after-ttl"></a>5.2 TTLs past 2038

Until every node runs `NONE`, a node keeps the limit of 2038-01-19T03:14:06Z on the expiration and deletion times it
creates. Through it a write with a TTL that ends after that date, and every write to a table whose
`default_time_to_live` is that long, is refused:
```
Request on table <ks>.<table> with ttl of <n> seconds exceeds maximum supported expiration date of 2038-01-19T03:14:06+00:00. …
```
(`… with default ttl of …` for a table's default), or written with its expiration capped to that date if the operator
chose the capping policy. During the switch to `NONE` it depends on the coordinator. So write no such TTL, and bulk-load
no data with expiration or deletion times past 2038, until the operator announces that every node runs `NONE`.

### <a id="after-serial"></a>5.3 Serial reads

The behaviour of section 4.4 stays while the cluster runs Paxos v1; the operator says when it changes.
