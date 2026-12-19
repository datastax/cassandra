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

# Preflight: the checks of `dsepreflight`

This page describes every check of the preflight tool, `dsepreflight`, and what the operator does for each finding. The
procedure that uses the tool is [RUNBOOK-DSE6.md](RUNBOOK-DSE6.md) (section 1 item 0, section 3a P0, section 4 steps 5
and 6, appendix A.11 and appendix B). The tool's code is in
`tools/dsepreflight/src/org/apache/cassandra/tools/dsepreflight/`. If this page and the tool's output ever disagree, the
output wins. Words used: the *mixed phase* runs from the first node upgraded until the last node restarts with
`storage_compatibility_mode: UPGRADING`; an *upgraded node* runs HCD 2.0 in a DSE compatibility mode
(`storage_compatibility_mode: DSE_6_8`, `DSE_6_9` or `DSE_5_1`); `bti` is the trie-based sstable format; `bb` the
version of `bti` DSE 6.8 and 6.9 write; `me` is the version of the big sstable format DSE 5.1 reads and writes. P0 to P9
are the checks of runbook section 3a. Parts 1 to 6 below describe the tool on a DSE 6.8 or 6.9 node; on a DSE 5.1
node it takes another inspection and has one more mode, the rollback check, both in "7. DSE 5.1 nodes", whose procedure
is [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md).

## 1. What the tool is for

Before a DSE node is upgraded to HCD 2.0, the tool inspects it and says whether it can be upgraded. Each thing it
reports is a **finding**: a stable code, a severity and a one-line message with the values found. The tool gives no
remedy: this page gives the one of every code. A node with no blocking finding is `READY`, else `BLOCKED`.

**Where it runs.** On the DSE node itself, from the unpacked HCD 2.0 tarball (`<hcd>/tools/bin/dsepreflight`), with a
Java version HCD 2.0 supports, as for any HCD 2.0 tool (the tarball does not need to be installed). Its launcher refuses
an older Java, such as Java 8, with exit 1, the exit of a blocking finding, and no report: a run counts only if it
printed its `Result:` line and, with `--json`, wrote that file anew. DSE can be running or stopped. Run it as root or as
the user DSE runs as, so that it can read DSE's files.

**What it reads.** Offline, from DSE's files:

| Input | Where the tool finds it (each can be overridden by an option) |
|---|---|
| DSE's `cassandra.yaml` | `/etc/dse/cassandra/` (package install), else `<dse home>/resources/cassandra/conf/` |
| DSE's `dse.yaml` | `/etc/dse/dse.yaml`, else `<dse home>/resources/dse/conf/dse.yaml` |
| `cassandra-rackdc.properties` | next to `cassandra.yaml` |
| The DSE installation (`ds_version.txt`) | `--dse-home`, else `DSE_HOME`, else `/opt/dse`, else `/usr/share/dse` |
| Data, metadata, commit log, hints dirs | those of `cassandra.yaml`, else DSE's defaults in `/var/lib/cassandra` |
| `nodes/local` and `nodes/peers` | DSE's metadata directory: this node's release, identity, workloads, its peers |
| The schema and the grants | the trie sstables of `system_schema` and `system_auth.role_permissions` |
| sstables, hints, commit log segments | their file names (also the transaction logs, and the header of DSE hints) |

The YAML files are read as plain YAML maps, never through HCD 2.0's configuration loader, so DSE-only keys do not
stop the tool. The tool runs as a client: it does not read the configuration of the HCD 2.0 tarball it runs from. It
reads no live state: the runbook checks the running cluster by hand (section 6 below).

**What it writes.** Only its own output: the screen report, and the files named with `--json` (and `--cql` in the
Paxos rollback mode), each written to a new temporary file next to it and then renamed. It never writes to DSE's
data, configuration or metadata, and opens no sstable that it could change: a `big` sstable of the tables it reads is
not opened on a DSE 6 node (`UNREADABLE_SCHEMA`), and is opened from a scratch copy on a DSE 5.1 node. No secret
reaches the output, and `system_auth.roles` is not read.

**Flush first.** The schema and the grants are read from sstables, so a change a running DSE node has not flushed yet
(a `GRANT`, a `RESTRICT`, a schema change) is not seen. Run `nodetool flush system_schema` and
`nodetool flush system_auth` right before the tool, one keyspace per command, as nodetool reads a second argument as a
table (the note `SSTABLES_ONLY` is in every report).

## 2. Modes, command lines and exit codes

The usage, as the tool holds it (`--help` prints it 120 columns wide, so the third line wraps there):

```
usage: dsepreflight [options]   inspect this DSE 6 or DSE 5.1 node
       dsepreflight --aggregate <directory> [--json <file>]   check the reports of a cluster
       dsepreflight --paxos-rollback [options]   list the open Paxos rounds and lost commits of a node to roll back to DSE
       dsepreflight --rollback-check [options]   check a node to roll back to DSE 5.1 (--in-place: without the restore)
       dsepreflight --truncation-records [options]   copy the truncation records of a node to roll back to DSE 6
```

| Mode | When |
|---|---|
| Node | On every DSE node before the first upgrade (section 1 item 0), on the next node before each upgrade (P0), and on a node rolled back to DSE 6 before DSE starts (the file check of section 4) |
| Aggregate | Once the JSON report of every node is in one directory (section 1 item 0); it reads only the reports |
| Paxos rollback | On a node rolled back to DSE from the snapshot, HCD 2.0 drained and stopped, `system` not restored yet (section 4) |
| Rollback check | DSE 5.1 only: 7.4 below |
| Truncation records | On a node rolled back to DSE 6, HCD 2.0 stopped, DSE not started, `system` not restored (section 4): 5a below |

Typical command lines:

```
<hcd>/tools/bin/dsepreflight --json /tmp/preflight-<broadcast address>.json

<hcd>/tools/bin/dsepreflight --aggregate <directory> [--json <file>]
<hcd>/tools/bin/dsepreflight --paxos-rollback --cql /tmp/paxos-reads.cql \
    --json /tmp/paxos-$(hostname).json
```

**Options.**

| Option | Mode | Meaning |
|---|---|---|
| `--dse-home <dir>` | all but aggregate | DSE's installation (`ds_version.txt`); the launcher passes `DSE_HOME`, but not to `--aggregate` |
| `--conf-dir <dir>`, `--cassandra-yaml <file>` | all but aggregate | Where DSE's `cassandra.yaml` is |
| `--aggregate <directory>`, `--paxos-rollback`, `--rollback-check`, `--truncation-records` | mode | Select the mode (above) |
| `--dse-yaml <file>` | node | DSE's `dse.yaml` (accepted and ignored by `--paxos-rollback` and `--truncation-records`) |
| `--rackdc <file>` | node, Paxos rollback | DSE's `cassandra-rackdc.properties` |
| `--data-dir <dir>` (repeatable), `--metadata-dir <dir>` | all but aggregate | Instead of those of `cassandra.yaml` |
| `--commitlog-dir <dir>`, `--hints-dir <dir>` | node, rollback check | Instead of those of `cassandra.yaml` |
| `--json <file>` | all but truncation records | Also write the report as JSON |
| `--snapshot <tag>` | both rollback modes | The snapshot the rollback restores (not with `--in-place`); default: the only `pre-hcd-*` |
| `--dc <name>`, `--serial-consistency <ks>=<level>`, `--cql <file>` | Paxos rollback | Section 5 |
| `--jvm-options <file>` | node, DSE 5.1 nodes only | "7. DSE 5.1 nodes" |
| `--saved-caches-dir <dir>`, `--in-place` | rollback check | "7. DSE 5.1 nodes" |
| `-h`, `--help` | all | Print the help |

An option a mode does not take is a usage error (exit 2), and so is an option the tool does not have
(`Unrecognized option`).

**Exit codes.**

| Mode | 0 | 1 | 2 |
|---|---|---|---|
| Node | `READY` (warnings allowed) | `BLOCKED`: a blocking finding | usage or inspection error |
| Aggregate | `READY` | the cluster is not ready (any blocking finding) | usage error, not a directory, error |
| Paxos rollback | every partition listed covered by the reads, or needing none | `NEEDS_ATTENTION` | usage or error |
| Rollback check | the node can go back to DSE 5.1 (warnings allowed) | a blocking finding | usage or error |
| Truncation records | `nodes/local` holds every record of `system.local` (copied now, or already) | never | usage error, or records not copied |

**The JSON report.** A node report is one JSON object with `tool` (`dsepreflight`), `format_version` (2), `kind`
(`node`), `software_version` (the HCD 2.0 release of the tool), `generated_at`, `hostname`, `source` (`DSE 6` or `DSE
5.1`), `result` (`READY` or `BLOCKED`), `node` (`host_id`, `broadcast_address`, `listen_address`, `cluster_name`,
`data_center`, `rack`, `release_version`, `dse_version`, `installed_dse_version`, `schema_version`, and the raw
`storage_port`, `ssl_storage_port` and `internode_encryption` of DSE's `cassandra.yaml`, absent when unset), `peers`,
`findings` (each with `severity`, `code` and `message`), `storage_compatibility_mode` (the value to set, absent for a
release the upgrade does not take) and `inputs` (the files and directories read, the schema summary, the sstable bytes,
the free space, the commit log segments by version). The aggregate report (`kind` `aggregate`) and the Paxos rollback
report (`kind` `paxos_rollback`, `format_version` 2) are described in "4. Aggregate mode" and "5. Paxos rollback mode".

**The screen report** of a node prints a header (node, `DSE release: DSE <v> (release <r>, installation <v>)` or
`unknown`, and `Peers in nodes/peers: <n>` (with ` (some already upgraded)` in the mixed phase), `none (no nodes/peers
file, see NO_PEERS_FILE)` or `not used (see UNREADABLE_INPUT)`), the result with its counts (`Result: READY (0 blocking,
2 warnings, 5 notes)`), the findings by severity (`[<code>] <message>`), and last `storage_compatibility_mode to set:
DSE_6_9` (`DSE_6_8` on DSE 6.8, `none (release not supported)` otherwise). That value turns the DSE 6 compatibility mode
on and selects the SAI on-disk version HCD 2.0 writes (runbook section 2), unless a selector class is set with
`-Dcassandra.sai.version.selector.class`, which takes precedence over the mode (runbook section 2 says to leave it
unset); nothing checks the mode against the DSE release later, so set the value the report gives. The settings to carry
into HCD 2.0's configuration are in the runbook (section 3b step 3), not in the report.

## 3. Node mode: every finding

**Blocking** findings make the node `BLOCKED` (exit 1): resolve them (most on DSE), then run the tool again.
**Warnings** allow the upgrade but ask for an action or a decision: read each one. **Info** findings are notes. A code
can have more than one severity. Sections cited are those of [RUNBOOK-DSE6.md](RUNBOOK-DSE6.md). Messages are shown as
the tool prints them, `<…>` standing for values.

Once a peer runs HCD 2.0 (`UPGRADED_PEERS`, the mixed phase), no remedy that changes the schema or the replication
applies: the upgraded nodes do not take DSE's schema changes, and no schema change or repair is made then. For a
blocking finding of that kind, upgrade no further node and report to the upgrade owner.

### Release and build

- **`DSE_RELEASE`**, blocking: `nodes/local records the release <r>, not a DSE 6 release`, `DSE 6.7.8 (release
  4.0.0.678) is not DSE 6.8 or 6.9`, `DSE <v> is before <first>, the first release of its line the upgrade accepts:
  earlier releases can deadlock at shutdown while pulling the schema from another release` (DSE 6.8 before 6.8.63, 6.9
  before 6.9.19). Info on DSE 6.8 and 6.9: `DSE <v> is accepted` (`DSE 6.9.26 is accepted`, for instance), for any later
  patch release. Warning, with that info: `DSE <v> is older than <recommended>: updating to it or a later release of its
  line is recommended before the upgrade` (DSE 6.8 before 6.8.65, 6.9 before 6.9.26): update DSE before the upgrade,
  with DataStax's procedure, unless the upgrade owner accepts the release. Run the tool on DSE 6.8 or 6.9 nodes only; a
  node of another release, or of an earlier one, is upgraded to DSE 6.9 (or 6.8) first, with DataStax's procedure
  (section 1, "Required DSE release").
- **`INSTALLED_RELEASE_MISMATCH`**, blocking: `the DSE installation <home> is <v> but nodes/local records DSE <v'>`.
  Restart DSE so that it runs the installed release, or reinstall the release it runs (P3).
- **`INSTALLED_RELEASE_UNKNOWN`**, warning: `no ds_version.txt in <home>`, `no DSE installation found (...)`,
  `cannot read ds_version.txt: <error>`. Pass `--dse-home`, or check with `dse -v` that every node runs a release of
  the same line.
- **`MIXED_RELEASES`**, blocking: `this node runs <r>, peers (nodes/peers) of another DSE line: <list>` (DSE 6.8 beside
  DSE 6.9, or a DSE 6 release of neither). Bring every DSE node to the same line, 6.9 preferred (P3). Warning: `this
  node runs <r>, peers (nodes/peers) of other patch releases of the same DSE line: <list>`. The patch releases of one
  line share the storage compatibility mode: the upgrade goes on. Blocking also: `peers (nodes/peers) of a release
  before the first of its line the upgrade accepts (6.8.63, 6.9.19), earlier releases can deadlock at shutdown while
  pulling the schema from another release: <list>`; upgrade those nodes within their line first.
- **`PEER_RELEASE`**, blocking: `peers recorded with a release that is neither DSE 6 nor HCD 2.0: <list>`. Upgrade
  those nodes to the cluster's DSE line; a stale entry (a node that left) is removed with `nodetool removenode` on
  DSE.
- **`PEER_RELEASE_UNKNOWN`**, warning: `peers whose release nodes/peers does not record or that is not a version:
  <addr>[ (release "<value>")]`. Check their release with `nodetool version` on them (its line `DSE version:
  <release>`; on DSE 5.1, which prints only `ReleaseVersion:`, with `dse -v`), or with their own reports.
- **`PEER_RELEASE_OLD`**, warning: `peers (nodes/peers) older than the release of their line recommended before the
  upgrade (6.8.65, 6.9.26): <list>` (`system.peers` and `5.1.51` on DSE 5.1). Each of those nodes warns with
  `DSE_RELEASE` too; the remedy is the same.
- **`UPGRADED_PEERS`**, info: `peers already running HCD 2.0 (the cluster is in the mixed phase): <list>`. Expected
  at P0 in the mixed phase; nothing to do.
- **`MIXED_PHASE_MARKER`**, info: `the upgrade marker <path> exists[ (empty)]`. HCD 2.0 wrote it at its first start in
  the DSE 6 mode (or it was created by hand), and a rollback leaves it. Keep it while any node runs HCD 2.0 and, after
  the last rollback, while the node may be upgraded again (section 4); delete it at the end of the upgrade (section 5)
  or when the upgrade is abandoned for good (section 1 item 6). While it exists, HCD 2.0 refuses to start on the node
  without the DSE mode (appendix A.2). DSE does not read it.
- **`NODE_RAN_HCD`**, info: `the metadata directory <dir> holds files of an earlier run of HCD 2.0` (the import marker
  of DSE's node metadata in `nodes/`): the node was rolled back to DSE. Nothing to do.
- **`TRUNCATION_RECORDS`**, blocking, with `NODE_RAN_HCD` only: `truncation records of system.local that nodes/local
  lacks, by table id: <list>; with the node stopped, dsepreflight --truncation-records copies them`, or `cannot compare
  the truncation records of system.local and nodes/local: <reason>`. HCD 2.0 saved a `TRUNCATE` that DSE's file does not
  have, or holds at an earlier time or commit log position (a crash right after it, or a failed copy): DSE would apply
  writes from before it. With HCD 2.0 and DSE stopped, run the truncation records mode (5a) and the check again. The
  other message: fix what it names (an unreadable sstable of `system.local`, a missing host id, a `--data-dir` without
  `system.local` or without its row of key `'local'`, as 5a says) or report it; a `nodes/local.old` DSE left is compared
  in place of `nodes/local`, as DSE reads it at its start.

### DSE features outside DSE core

HCD 2.0 supports DSE core only (appendix B). An upgraded node refuses to start while this node's workloads, the
keyspaces, the search indexes or `solr.data` remain; the workloads that `nodes/peers` records for other nodes and the
`dse.yaml` settings below are checked by the preflight only. The runbook covers them in section 1 item 1b.

- **`NON_CORE_WORKLOAD`**, blocking: `this node (nodes/local) records DSE workloads other than Cassandra: <w>`, or
  `peer <addr> (nodes/peers) records ...`. Restart that node as a plain Cassandra node (`dse cassandra` without `-s`,
  `-k` or `-g`; `SOLR_ENABLED`, `SPARK_ENABLED`, `GRAPH_ENABLED` set to 0 in `/etc/default/dse`) while every other
  node is up. A stale peer entry is refreshed by a restart of DSE on this node.
- **`NON_CORE_KEYSPACE`**, blocking: `<feature> keyspaces: <list>` (`dse_analytics`, `HiveMetaStore`, `dsefs` or the
  `dsefs_options.keyspace_name` of `dse.yaml`, `cfs`, `cfs_archive`, `dse_advrep`, even empty). Migrate what they hold
  elsewhere if it is needed, then drop them on DSE.
- **`GRAPH_KEYSPACE`**, blocking: `DSE Graph keyspaces: <list>`: a keyspace with a `graph_engine`, one with rows in
  `system_schema.vertices` or `system_schema.edges`, and a Classic graph without `graph_engine`, listed as
  `<g> (with <g>_system.shared_data)`: the keyspaces `<g>` and `<g>_system`, the latter holding a `shared_data` table.
  Migrate the graph data elsewhere and drop these keyspaces (with `<g>_system`) on DSE.
- **`SEARCH_INDEX`**, blocking: `DSE Search indexes: <list>`. `DROP SEARCH INDEX ON <keyspace>.<table>` on DSE for
  each, then delete the `solr.data` directories.
- **`SOLR_DATA`**, blocking: `the DSE Search data directory <dir>[ (solr_data_dir in dse.yaml)] exists`. Drop every
  search index on DSE, then delete the directory.
- **`DSEFS`**, blocking: `dsefs_options.enabled is true in dse.yaml`. Disable DSEFS; migrate what its keyspace holds
  if needed and drop it.
- **`ADVANCED_REPLICATION`**, blocking: `advanced_replication_options.enabled is true in dse.yaml`, or `the DSE Advanced
  Replication directory <dir> holds files` (`advanced_replication_directory`, else DSE's default: on DSE 5.1, and on
  DSE 6 with `cdc_enabled: true`, `advrep` next to the CDC directory, `cdc_raw_directory` or its default; otherwise
  `/var/lib/cassandra/advrep`, for a tarball install too; for a relative `cdc_raw_directory`, which DSE resolves against
  its working directory, both `advrep` next to it under the storage directory and `/var/lib/cassandra/advrep`, listed in
  `DEFAULTS_ASSUMED`). Stop Advanced Replication, set `enabled: false`, migrate and drop `dse_advrep`, delete the
  directory.
- **`TIERED_STORAGE`**, blocking: `dse.yaml sets tiered_storage_options [<keys>]`, `tables using DSE tiered storage:
  <list>`. `ALTER TABLE ... WITH compaction = {'class': 'SizeTieredCompactionStrategy'}` (or
  `LeveledCompactionStrategy`) on DSE, and remove `tiered_storage_options` from `dse.yaml`.

### Configuration

- **`NODESYNC`**, warning: `DSE's cassandra.yaml does not set nodesync.enabled`, or `... sets nodesync.enabled: <v>`.
  Add `enabled: false` under `nodesync:` and run `nodetool nodesyncservice disable` on every DSE node (section 1 item
  3); while NodeSync runs, DSE closes its connections to upgraded nodes.
- **`TDE_COMMITLOG`**, blocking: `transparent_data_encryption_options.enabled is true in DSE's cassandra.yaml`. Set
  `enabled: false` and restart DSE on every node, with the keystore named in section 0 (appendix B) still in place, so
  that DSE replays the older segments before the upgrade.
- **`CONFIG_ENCRYPTION`**, warning: `config_encryption_active is true in dse.yaml`. Carry the decrypted values into
  HCD 2.0's configuration.
- **`AUDIT_LOGGING`**, warning: `audit_logging_options.enabled is true in dse.yaml`, which HCD 2.0 does not read.
  Configure `audit_logging_options` in HCD 2.0's `cassandra.yaml` before the node starts.
- **`UNLOADABLE_CLASS`** (partitioner), blocking: `the partitioner <class> is not in HCD 2.0: <error>`. None: the
  partitioner of a cluster cannot change, so the cluster cannot be upgraded in place.

### Security

The runbook covers these in "Security first" and section 1 item 1. HCD 2.0 checks the DSE access controls once, at the
start of each upgraded node, on the replica of `system_auth.role_permissions` that node holds: the reports of every node
cover the other replicas, so make no grant change between the preflight and the end of the upgrade.

- **`RESTRICT`**, blocking: `DSE RESTRICT entries in system_auth.role_permissions: <list>`. HCD 2.0 ignores them, so
  ignored they would grant access. `UNRESTRICT` each of them on DSE before the upgrade.
- **`ROW_LEVEL_ACCESS`**, blocking: `authorization_options.allow_row_level_security is true in dse.yaml`, `DSE
  row-level access control grants in system_auth.role_permissions: <list>`, `tables restricted to rows by DSE
  row-level access control (DSE_RLACA): <ks>.<table>, ...`. On DSE: `UNRESTRICT ROWS ON <keyspace>.<table>` for every
  restricted table, `REVOKE` the row-level grants, then `allow_row_level_security: false`.
- **`SCHEME_PERMISSIONS`**, blocking: `authentication_options.scheme_permissions is true in dse.yaml`. HCD 2.0 ignores
  the `EXECUTE` grants on `authentication_schemes/...`, so a role DSE keeps out could log in. On DSE, give the roles
  that must log in `EXECUTE` on their scheme, make the others unable to log in (`ALTER ROLE ... WITH LOGIN = false`),
  then `scheme_permissions: false`.
- **`SYSTEM_KEYSPACES_FILTERING`**, info: `system_keyspaces_filtering is true in DSE's cassandra.yaml`. HCD 2.0 has the
  setting, with DSE's rules: carry `system_keyspaces_filtering: true` into HCD 2.0's `cassandra.yaml` of every node
  ([RUNBOOK-DSE6.md](RUNBOOK-DSE6.md) section 3b step 3). Like DSE, HCD 2.0 starts with it only when an authorizer
  that requires authorization is configured; DSE's settings that enforce authentication and authorization become
  HCD 2.0's (`AUTH_CONFIG_CHANGE`).
- **`AUTH_SCHEME`**, blocking: `DSE authentication or role management HCD 2.0 does not have: <list>` (with
  authentication enabled, any scheme other than `internal`, such as LDAP, Kerberos or DSE 6.9's OIDC; a role management
  `mode` or a value of `mode_by_authentication` other than `internal`; any other `com.datastax.bdp.` class). Move every
  role to internal authentication on DSE (`default_scheme: internal` without `other_schemes`, `mode: internal`, no
  `mode_by_authentication` value other than `internal`).
- **`AUTH_CONFIG_CHANGE`**, warning: `DSE security classes HCD 2.0 does not have: <list>` (`DseAuthenticator`,
  `DseRoleManager`, `DseAuthorizer` in their internal modes; reported only without `AUTH_SCHEME`). Set their HCD 2.0
  counterparts in HCD 2.0's `cassandra.yaml` (runbook section 3b step 3); the roles and grants are kept.
- **`UNSUPPORTED_AUTH_CLASS`**, warning: `the authenticator <class> is not in HCD 2.0` (or `the authorizer ...`, `the
  role manager ...`). Put its jar, built against HCD 2.0, in HCD 2.0's `lib` directory, or use `PasswordAuthenticator`,
  `CassandraAuthorizer` or `CassandraRoleManager`.
- **`TRANSITIONAL_MODE`**, warning: `authentication_options.transitional_mode is <m> in dse.yaml`. Make every client
  log in with valid credentials, then `transitional_mode: disabled`.
- **`PROXY_GRANT`**, warning: `DSE proxy authentication grants: <list>`. DSE, 5.1 included, grants `PROXY.EXECUTE`
  and `PROXY.LOGIN` to the creator of every role, so nearly every cluster has them: harmless unless applications use
  proxy login or execution. Make every application that does log in as the role it needs before the upgrade; the
  grants can stay.
- **`DELEGATION`**, warning: `DSE AUTHORIZE FOR delegations (grantables): <list>`, which HCD 2.0 drops. Once every node
  runs `UPGRADING`, grant the roles that must keep granting `AUTHORIZE` and the permissions they are to grant (HCD 2.0
  lets a role grant only permissions it holds); unlike `AUTHORIZE FOR`, such a role can then use those permissions and
  grant or revoke any permission it holds on the resource. Where the delegation must stay limited, have a superuser make
  the grants.
- **`LONE_WRITE_GRANT`**, warning: `DSE UPDATE or TRUNCATE granted alone: <list>`. HCD 2.0 has only `MODIFY` (both),
  so it drops them rather than widen them. `GRANT MODIFY` where the role should also have the other permission, or
  accept the loss.
- **`DSE_ONLY_PERMISSION`**, warning: `DSE permissions HCD 2.0 does not have: <list>`, which it ignores. Check that no
  application relies on them; grant the closest HCD 2.0 permission where one exists. `UPDATE` on an MBean resource
  (`mbean`, `mbean/...`) is DSE's permission to set MBean attributes, which `GRANT ALL ON ALL MBEANS` writes; HCD 2.0
  checks `MODIFY` there: once every node runs `UPGRADING`, grant `MODIFY` on those MBeans to the roles that set
  attributes through JMX.
- **`DSE_ONLY_RESOURCE`**, warning: `grants on DSE resources HCD 2.0 does not have: <list>` (such as `search/...`,
  `rpc/...`). Check that no application relies on them.
- **`LEGACY_AUTH_TABLES`**, blocking: `legacy authentication tables: <list>` (`system_auth.users`, `credentials`,
  `permissions`); HCD 2.0 refuses to start with them. Check that their content was migrated to `roles`,
  `role_members` and `role_permissions`, then drop them on DSE.
- **`NO_ROLE_PERMISSIONS`**, warning: `no data directory holds system_auth.role_permissions`: point the tool at every
  data directory of the node. Info: `system_auth.role_permissions has no sstable on this node` (no replica here, or
  nothing flushed): nothing; the other nodes' reports cover the grants.
- **`AUTH_REPLICA`**, info: `system_auth.role_permissions read from this node's replica: <n> rows`. A node holds only
  the partitions it replicates: check the report of every node.
- **`TABLE_EXTENSIONS`**, info: `tables with schema extensions other than DSE_RLACA: <list>`, kept and not interpreted
  by HCD 2.0. Nothing to do.

Role names, resources and permissions are printed with any control or separator character as a `\uXXXX` escape.

### Schema and tables

The tool rebuilds each keyspace, type and table with HCD 2.0's own schema parsers, so that what an upgraded node would
fail to load shows here first.

- **`UNREADABLE_SCHEMA`**, blocking: `no data directory holds <tables> (data directories [...])`, `cannot read
  <tables>`, `system_schema.keyspaces holds no row in [...]`, `cannot read system_auth.role_permissions (<error>)`;
  an sstable of these tables in the `big` format is not opened (`... is in the big format, which this tool does not
  read`; `SSTABLE_FORMAT` names it too). Point the tool at the node's data directories (`--data-dir`) and run it as
  root or the DSE user; on a running node run it again (an sstable may have been compacted away while it was read);
  for a `big` sstable, `nodetool upgradesstables` on DSE first; a damaged sstable is repaired, or the schema restored
  from a snapshot, on DSE.
- **`UNLOADABLE_KEYSPACE`**, blocking: `keyspaces whose replication HCD 2.0 cannot load: <list>`. `ALTER KEYSPACE` on
  DSE to `NetworkTopologyStrategy`, `SimpleStrategy` or `EverywhereStrategy`.
- **`SYSTEM_AUTH_REPLICATION`**, blocking: `the replication of system_auth is <map>: <problem>[; <problem>]`, the
  problems being `<dc> has no replica`, `its replication_factor is missing` (or `is '<v>'`), `SimpleStrategy does not
  place replicas in each of the data centers <dcs>`, `EverywhereStrategy over the data centers <dcs>`, `its class <c>
  is not supported`, `it has no replication class`, `it lists no data center with a replica`, `<dc> has <n> replicas
  and <m> node(s), fewer than its LOCAL_QUORUM`; or `the schema read from this node's sstables has no system_auth
  keyspace`. The data centers are those of `nodes/local` and `nodes/peers`. Why it blocks: HCD 2.0 reads roles and
  permissions at `auth_read_consistency_level`, `LOCAL_QUORUM` by default, so a data center without enough replicas
  of `system_auth` cannot log clients in. What to do, before the first node of the cluster is upgraded: with the
  NodeSync flag off on the tables of `system_auth`, run through one DSE node, as a superuser, `ALTER KEYSPACE
  system_auth WITH replication = {'class': 'NetworkTopologyStrategy', '<dc1>': 3, ...};` listing every data center
  `nodetool status` shows, with three replicas or as many as its nodes if fewer (a higher number kept up to its nodes);
  `DESCRIBE KEYSPACE system_auth` then shows the new map and `nodetool describecluster` one schema version; right after,
  run `nodetool repair -full system_auth` on every node, one at a time, each exiting 0 with no `Skipping anti-entropy
  repair` line (until then a role can be refused: runbook section 1 item 7 gives the errors and the remedy); then
  `nodetool flush system_schema` and a new run (section 1 item 7). In a data center of one or two nodes no replication
  lets an upgraded node start while another node of it is down. With no `system_auth` keyspace: `nodetool flush
  system_schema` and a new run, else point the tool at the right data directories. With `NO_PEERS_FILE`, change the
  replication only if `nodetool status` lists no other node, otherwise report to the upgrade owner. In the mixed phase:
  no change; upgrade no further node and report to the upgrade owner. The replication of the other replicated system
  keyspaces is checked by hand (section 1 item 7).
- **`UNLOADABLE_TYPE`**, blocking: `user types HCD 2.0 cannot load: <list>`. Change or drop them on DSE, with the
  tables that use them; a DSE-only field type has no counterpart in HCD 2.0.
- **`UNLOADABLE_TABLE`**, blocking: `tables HCD 2.0 cannot load: <list>`: change or drop these tables on DSE. `dropped
  columns of a type HCD 2.0 cannot load: <list>`: on DSE, recreate the table without the dropped column's history
  (copy its data to a new table), or contact support.
- **`UNLOADABLE_CLASS`**, blocking: `tables with a compaction or compression class HCD 2.0 cannot load: <list>`:
  `ALTER` these tables on DSE to classes both products have (`SizeTieredCompactionStrategy`,
  `LeveledCompactionStrategy`, `LZ4Compressor`). `indexes of a class HCD 2.0 cannot load: <list>` (a custom index
  other than DSE Search; an upgraded node fails to open its keyspace with it): `DROP INDEX` on DSE, and recreate it as
  SAI once the upgrade is complete, if needed.
- **`COMPACT_STORAGE`**, blocking: `tables with COMPACT STORAGE: <list>`. `ALTER TABLE ... DROP COMPACT STORAGE` on
  DSE for each before the upgrade. The data stays, but CQL then shows the columns `COMPACT STORAGE` hid (such as
  `column1` and `value`) and may show regular columns as static: adapt the applications to the table's new columns
  first, or instead move the data on DSE to a new table without `COMPACT STORAGE`.
- **`VECTOR_COLUMN`**, blocking: `the table <ks>.<t> has the vector column[s] <columns>[; the indexes on it/them: …][;
  its dropped vector column[s]: …][; its indexes whose target does not parse: …]`. Remove these columns or tables, or
  move that data by other means, before the upgrade: drop the indexes on a column before the column (a vector in the
  primary key goes only with its table), then `nodetool upgradesstables -a <keyspace> <table>` on every DSE node.
  Warning: `the table <ks>.<t> has the dropped vector column[s] <columns>`: the same rewrite, unless every sstable of
  the table was rewritten since the drop. In the mixed phase: report to the upgrade owner. DSE 6.8 and DSE 5.1 have no
  vector type.
- **`TDE_TABLE`**, blocking, in four forms:
  - `encrypted (TDE) tables: <list>`: decrypt them on DSE (`ALTER TABLE ... WITH compression = {'class':
    'LZ4Compressor'}`, then `nodetool upgradesstables -a` on every node) before the upgrade.
  - The rewrite of the other tables, checked on this node's files: `sstables still encrypted, or with a
    CompressionInfo.db that cannot be read: <list>`, with the entries of the fourth form below; the tables of the first
    form are not listed again. The schema no longer encrypts the table, but the rewrite was skipped or failed on this
    node. HCD 2.0 has no encrypting compressor and fails to open such an sstable: with `disk_failure_policy` `stop` or
    `die` the node does not start; with `best_effort` or `ignore` the sstable is left out and its data is missing from
    reads. Remedy: run `nodetool upgradesstables -a <keyspace> <table>` on this node, with the key directory still in
    place, then the tool again. An entry that cannot be read is not known to be encrypted: find out why its file cannot
    be read (permissions, a damaged or missing file) and fix it.
  - `system_info_encryption.enabled is true in dse.yaml`, or `tables system_info_encryption encrypted, still with an
    encrypting compression: <list>` (`system.batches`, `system.paxos`, `system_backups.backup_configurations`,
    `system_backups.backup_stores`): do not `ALTER` these system tables; set `enabled: false` under
    `system_info_encryption` in `dse.yaml` and restart DSE on every node, with the whole directory
    `system_key_directory` names (its `system/system_table_keytab` included) still in place, so that DSE replays the
    commit log segments written before and resets their compression itself; then run `nodetool upgradesstables -a system
    batches paxos` and `nodetool upgradesstables -a system_backups` on every node; keep that directory until the rewrite
    is done and DSE has delivered the hints files written before (`HINTS_COMPRESSION`). If every node already runs with
    the setting off, `nodetool flush system_schema` and a new run.
  - The rewrite of the four tables, checked with the setting off (or `dse.yaml` unreadable): `sstables of the tables
    system_info_encryption encrypts, still encrypted or with a CompressionInfo.db that cannot be read, while the setting
    is off in dse.yaml: <list>` (or `... while dse.yaml cannot be read: <list>`). Each entry is `<table>:
    <CompressionInfo.db path> (<compressor>[, listed without the transaction logs])`, `(cannot be read: <error class>:
    <message>[, listed without the transaction logs])` or, for a CompressionInfo.db that is missing while the TOC.txt of
    its sstable lists it, `(cannot be read: missing, listed in its TOC.txt[, listed without the transaction logs])`. An
    sstable without a TOC.txt whose CompressionInfo.db cannot be read in a directory listed without its log is left out,
    as the log's `TXN_LOG_UNREADABLE` or `TXN_LOG_INVALID` entry names it. An entry listed without the transaction logs
    may be an sstable a committed rewrite replaced, which DSE deletes in the background: run the tool again once the log
    of that directory reads. HCD 2.0 fails to open a live sstable whose `CompressionInfo.db` names an encrypting
    compressor, as in the second form. Remedy: run the rewrite of that table on this node, with the key directory still
    in place, then the tool again.
- **`MATERIALIZED_VIEW`**, blocking: `materialized views: <ks>.<view> (base table <ks>.<t>), ...`. Drop them on DSE
  before the upgrade (`DROP MATERIALIZED VIEW <keyspace>.<view>`; the base tables keep their data); the applications
  read the base table or a table they maintain instead.
- **`JAVA_UDF`**, warning: `user-defined functions written in Java, which HCD 2.0 runs only with
  user_defined_functions_enabled: true: <list>`. Carry DSE's `enable_user_defined_functions` to HCD 2.0's
  `cassandra.yaml` as `user_defined_functions_enabled` (runbook section 3b step 3); without it, calls to these functions
  and to the aggregates built on them fail on HCD 2.0.
- **`JAVASCRIPT_UDF`**, blocking: `user-defined functions written in JavaScript: <list>`. Rewrite them in Java, or
  drop them (and the aggregates using them), on DSE.
- **`UDF_LANGUAGE`**, blocking: `user-defined functions in a language HCD 2.0 does not run: <list>`. The same.
- **`TRIGGER`**, warning: `triggers: <list>`. Build each trigger class against HCD 2.0 and put its jar in HCD 2.0's
  `triggers` directory before the node starts.

### Topology, snitch and EC2

- **`SNITCH`**, warning: `the snitch <DseSimpleSnitch (no endpoint_snitch) | class | class delegating to X> is not in
  HCD 2.0[; target <snitch> with dc=<dc>, rack=<rack>]`. Set the target `endpoint_snitch` in HCD 2.0's
  `cassandra.yaml`: the same snitch when HCD 2.0 has it, else `GossipingPropertyFileSnitch` with the data center and
  rack of `nodes/local` in its `cassandra-rackdc.properties`; for a third-party class, its jar built against HCD 2.0.
- **`EC2_NAMING`**, warning: `the snitch <snitch> uses the legacy EC2 names (dc=<dc>, rack=<rack>, dc_suffix
  '<v>'|none|unknown)`. HCD 2.0 defaults to the standard names and refuses to start on a ring with legacy ones: set
  `ec2_naming_scheme=legacy` in HCD 2.0's `cassandra-rackdc.properties` on every node, and copy DSE's `dc_suffix`
  line as it is (section 1 item 0).
- **`IDENTITY_MISMATCH`**, warning: `cassandra-rackdc.properties says dc=<dc>, rack=<rack> but nodes/local records
  <dc'>/<rack'>`, `DSE's cassandra.yaml says cluster_name <n> but ...`, `... says num_tokens <n> but nodes/local
  records <m> tokens`. Carry what the node runs with (`nodes/local`, `nodetool status`) into HCD 2.0: another data
  center or rack moves its data, and a node does not start with another number of tokens.

### Ports and TLS

- **`INTERNODE_TLS`**, blocking or warning: `internode_encryption: <v> on <DSE 6.x.y | release R | an unknown release>,
  enable_legacy_ssl_storage_port <value | absent | set to no value>`, blocking with `; DSE 6.9.7 and later need it
  true`. The release is the one `nodes/local` records. The key exists from DSE 6.9.7, `false` by default; DSE reads it
  as true when it is `true`, `yes` or `on`, in any case. Only with internode encryption on (`internode_encryption` other
  than `none`; unset counts as `none`): without it, or when DSE's `cassandra.yaml` was not read, there is no finding.

| DSE release | DSE's `enable_legacy_ssl_storage_port` | Severity | What the operator does |
|---|---|---|---|
| 6.9.7 and later | not true | blocking | Set it `true` on every DSE node (below) |
| 6.9.7 and later | true | warning | Keep it; check with `ss -tln` that DSE was restarted since |
| 6.8, 6.9.0 to 6.9.6 | (no such key) | warning | Remove the key's line if DSE's file has it: DSE refuses it at start |
| unknown | any | warning | Apply the rule of the release the node runs (`dse -v`) |

On DSE 6.9.7 and later, set `enable_legacy_ssl_storage_port: true` under `server_encryption_options` on every DSE node
and restart each node whose file did not set it, one at a time, as "Stopping a node" says, with P1 between nodes; check
with `ss -tln` that DSE listens on `ssl_storage_port`. Before the first upgrade, do it at the restarts of step 2 of the
order of work, or in a rolling restart of its own; once the upgrade has started (`UPGRADED_PEERS`), report to the
upgrade owner first (section 3b step 3). DSE 6.9.0 to 6.9.6 have no such key and need none.
Why: without it, a node rolled back to DSE listens with TLS on `storage_port` only, while the other DSE nodes dial its
`ssl_storage_port` and can see it `DN`. The tool reads DSE's file, not what the running DSE uses, and only on the node
it inspects: keep the runbook's check by hand (section 1, "Internode TLS on DSE 6.9: DSE's legacy TLS port"; P3). The
settings of `server_encryption_options` to carry into HCD 2.0 (one `store_type` for DSE's `keystore_type` and
`truststore_type`, no key set to no value, absolute store paths, `ssl_storage_port`) are in the runbook (section 3b step
3); HCD 2.0 refuses to start on a key it does not have. Whether the nodes agree on `storage_port` and on their TLS
settings is checked by the aggregate (section 4).

### Data on disk

- **`SSTABLE_FORMAT`**, blocking: `<kind>: <table>: <n> (<smallest file name>, ...), ...`, the kinds being `big
  sstables, which DSE 6 does not write`, `big sstables newer than me`, `trie sstables newer than bb`, `sstables with a
  non-numeric id`, `sstable files of an unknown format or name`. For `big` sstables: `nodetool upgradesstables` on DSE
  first (P5). For the others: find out what wrote them (DSE cannot read them either); move them out of the data
  directories once their data is safe.
- **`OLDER_TRIE`**, info: `trie sstables older than bb: ...` (DSE 6.0 to 6.7), which HCD 2.0 reads as they are.
  Nothing to do.
- **`SSTABLE_WITHOUT_TOC`**, blocking: `sstables without a TOC.txt: <table>: <n> (<first name>, ...)`. Right after a
  repair or another streaming operation, DSE's zero-copy streaming is the likely cause for a `ba` or `bb` sstable: DSE's
  `system.log` or its archives name the sstable's `Data.db` file in `ZeroCopySSTableWriter ... Writing entire component
  Data.db to <file>` (streamed whole: only `TOC.txt` is missing) or in `ZeroCopySSTableWriter ... Writing partial
  component DATA to <file>` (streamed in part: `Digest.crc32` is missing too, `Filter.db` when DSE could not build it,
  and HCD 2.0 rebuilds that filter from the part streamed; if its first start exits on such an sstable: runbook section
  6). In both cases, on this DSE node run `nodetool upgradesstables -a <keyspace> <table>` for each table named, then
  the inspection again, until the finding is gone. Full repairs create such sstables: run the inspection after them.
  With neither line for the file (an incomplete copy or restore, a damaged disk), report to the upgrade owner. Only the
  sstables the transaction logs of a directory list are checked: for a directory whose log cannot be read or fails
  verification, the entry of `TXN_LOG_UNREADABLE` or `TXN_LOG_INVALID` names its sstables without a `TOC.txt` instead.
- **`TXN_LOG_UNREADABLE`**, warning: `transaction logs that cannot be read, the sstables of their directory checked
  for their format only, those without a TOC.txt named in each entry: <list>` (each entry: `<directory> (<error>)` or
  `<directory> (<error>; without a TOC.txt: <files>)`). HCD 2.0 refuses to start while such a log remains: run the
  tool again once DSE's operation is over, and once the log is gone, so that the sstables of that directory are
  checked for a `TOC.txt` too (`SSTABLE_WITHOUT_TOC`; some of those named may be the ones DSE is still writing); a log
  left after DSE's drain and stop must go (restart DSE) before the upgrade.
- **`TXN_LOG_INVALID`**, blocking: `transaction logs whose records fail verification, the sstables of their directory
  checked for their format only, those without a TOC.txt named in each entry: <list>` (each entry: `<directory>
  (<log>: <errors of its records>)` or `<directory> (<log>: <errors of its records>; without a TOC.txt: <files>)`).
  Neither DSE nor HCD 2.0 starts while such a log remains (the start stops in the cleanup of leftover transactions),
  and a restart of DSE does not remove it. Report to the upgrade owner with the log and the files it names, while DSE
  runs and before the node is stopped for the upgrade; do not delete the log or the files by hand. Likely causes:
  sstable files restored from a backup over those an operation removed, a log copied or edited by hand. Each copy of a
  log is verified alone: copies on several data directories that each verify are no finding, and can still fail the
  start together when their records disagree (one data directory restored); after restoring a single data directory,
  check the copies of its logs together on DSE.
- **`LOW_DISK_SPACE`**, warning: `the file system of <dirs> has <n> bytes free for <m> bytes of sstables`, `cannot
  read the free space of <dir>: <error>`. The upgrade snapshot keeps every sstable after compaction rewrites it: free
  space, or plan to clear the snapshot (`nodetool clearsnapshot -t pre-hcd-<timestamp>`) as soon as a rollback is no
  longer needed; check with `df`.
- **`HINTS_COMPRESSION`**, blocking: `DSE's cassandra.yaml sets hints_compression (<class>)`, `DSE hints files
  compressed or encrypted: <list>` (each file with the names of its header parameters, never their values). HCD 2.0
  leaves such a file in place and never delivers it. Remove `hints_compression` from DSE's `cassandra.yaml` and set
  `enabled: false` under `system_info_encryption` in `dse.yaml`, each one that is set, and restart DSE as step 2 of the
  order of work says (on a node where `hints_compression` was removed, with its `touch /root/hints-uncompressed-since`
  and the wait of "Required DSE release"); the files written before keep their compression or encryption: with every
  node up (and for encrypted files the key directory of `TDE_TABLE` still in place), wait until DSE has delivered them
  and they are gone, before the first node of the cluster is upgraded, then run the tool again.
- **`HINTS_DAMAGED`**, warning: `hints files of HCD 2.0 that cannot be read to their end, which DSE does not deliver
  whole: <file> (<reason>)`, and **`HINTS_TRUNCATED`**, warning: `hints files of HCD 2.0 of which DSE drops some hints:
  <file> (<reason>)`, on a node that ran HCD 2.0: each version-1 file of HCD 2.0 is read to its end, after its
  descriptor (a descriptor cut short, of another version or whose checksums or parameters are damaged is
  `HINTS_DAMAGED`: DSE fails on it when it loads its hints). A hint whose checksum does not match is `HINTS_DAMAGED`
  too: DSE 6 decodes each hint of these files before checking its checksum, and a damaged one can fail the delivery
  of the whole file. A file a crash cut (`a partial entry at byte <n> of its
  entries`) is `HINTS_TRUNCATED`: DSE delivers the hints before the cut, logs WARN `Unexpected EOF replaying hints
  (<file>), likely due to unflushed hint file on shutdown; continuing` and deletes the file; the writes of the hints
  after the cut come back with the repair. `HINTS_DAMAGED`: in the file check of a rollback, in place or from the
  snapshot, report it; with the upgrade owner's go-ahead, move the file, its `.crc32` and its `-Statistics.hints` out of
  the hints directory (its writes that reached another replica come back with the repair, those acknowledged at
  consistency `ANY` only by the hint are lost); without it, stop and report: either rollback keeps the file, and DSE
  fails on it, at its start or when it delivers it.
- **`HINTS_UNVERIFIED`**, blocking: `hints files of HCD 2.0 this check cannot read to their end: <file> (<reason>)`,
  on a node that ran HCD 2.0: a version-1 file of HCD 2.0 that the check cannot read here (a file it may not open, a
  read that fails, a compressor the tool's JVM cannot build, a codec that fails to load, a compressed block larger than
  a quarter of the tool's heap, an encryption parameter or an encrypting compressor); it is not known to be damaged.
  For an encryption, stop and report. Otherwise run the tool as the user HCD 2.0 runs as (or root), on a host
  where the compressor of the files loads and with a heap that holds their blocks, and run the check again; if it
  stays, stop and report: do not move the files out as for `HINTS_DAMAGED` without the upgrade owner's go-ahead.
- **`HINTS_UNREADABLE`**, warning: `DSE hints files whose header cannot be read: <list>`. Run the tool again (DSE may
  have been writing them); if a file stays unreadable, find out why before the first node is upgraded: HCD 2.0 leaves
  a damaged DSE hints file in place undelivered (on a DSE 5.1 node, one whose descriptor fails its checksum blocks:
  section 7.1).
- **`PENDING_HINTS`**, warning: `DSE hints files not delivered yet: <targets>`, or `cannot list the hints directory
  <dir>: <error>`. The files counted are DSE's own (`<host id>-<timestamp>-v1.hints`) and, on a node that ran HCD 2.0
  in the DSE 6 mode, those of version 1 HCD 2.0 wrote there (`<host id>-<timestamp>-1.hints`), which DSE delivers after
  a rollback to the nodes that run DSE; the header of these is not checked for `HINTS_COMPRESSION`: HCD 2.0 refuses to
  start in the DSE 6 mode with a `hints_compression` DSE cannot build (appendix A.1), so their compression is one DSE
  reads. Before the node is upgraded, wait until the files for DSE nodes are delivered and gone (section 3b step 0); the
  files for upgraded nodes are delivered by HCD 2.0 in place. In the file check of a rollback (section 4), nothing to
  do: those for DSE nodes are delivered by DSE, those for nodes on HCD 2.0 once these run DSE again. A
  hints directory that cannot be listed: make it readable by the user running the tool and run the tool again before the
  upgrade; until then the hints files are not checked for `HINTS_COMPRESSION`. Warning: `DSE hints files for host ids
  neither in nodes/local nor in nodes/peers: <list>[; nodes/peers is missing (NO_PEERS_FILE)]`: find out which nodes
  they were for and report to the upgrade owner;
  section 3b step 0 stops on them unless the upgrade owner approves keeping them (with `NO_PEERS_FILE`, the peers file
  was probably lost). HCD 2.0 keeps such files undelivered (`nodetool listpendinghints` lists their host ids with
  `Unknown` as address, rack, DC and status). `nodetool truncatehints` cannot name a host that is not in the ring, and
  without an address it deletes every hint of the node, for every target: remove them only on the upgrade owner's
  decision, with the node stopped at F2 of the switch to `UPGRADING` ([RUNBOOK-DSE6.md section
  5](RUNBOOK-DSE6.md#s5-f2)), by moving every file whose name starts with such a host id (`<host id>-*`: the hints files
  with their `.crc32` and `-Statistics.hints` companions) out of the hints directory; a write acknowledged at
  consistency `ANY` only by such a hint is lost with it. Info: `DSE hints files for host ids not checked, nodes/local or
  nodes/peers not read: <list>`: fix what keeps those files from being read, then run the tool again.
- **`NON_DSE_HINTS`**, warning: `hints files DSE did not write: <list>`: hints files of a version DSE never delivers
  (version 2, `<host id>-<timestamp>-2.hints`), left by a run of HCD 2.0 outside the DSE 6 mode. The files of version 1
  that HCD 2.0 writes in the DSE 6 mode are not listed. Section 4 of the runbook says what to do.
- **`HINTS`**, info: `no hints directory at <dir>`. Nothing to do.
- **`COMMITLOG_VERSION`**, warning: `commit log segments of versions other than 680 and 6, which DSE replays (version:
  count): {...}`, or `cannot list the commit log directory <dir>: <error>`. DSE writes version 680; HCD 2.0 writes
  version 6 in the DSE 6 mode, which DSE replays after a rollback (and then deletes). Another version (7 or later) comes
  from a run of HCD 2.0 outside the DSE 6 mode, and DSE fails at its start on it: find out what wrote them; before the
  upgrade, drain DSE (section 3b step 2); in the file check of a rollback, section 4 says what to do.
- **`COMMITLOG`**, info: `no commit log directory at <dir>`. Nothing to do.

### Inputs and the run itself

- **`UNREADABLE_INPUT`**, blocking: `cannot read <input>: <why>` for `cassandra.yaml`, `dse.yaml`, `nodes/local`,
  `nodes/peers` (for example `cannot decode <file>: java.nio.file.AccessDeniedException: <file>`), `the data directory
  <dir> does not exist or is not a directory`, `cannot list the data directory <dir>: ...`, `cannot list the table
  directory <dir>: ...`. The checks that depend on it are not made. Run the tool as root or as the DSE user, or point it
  at the file or directory (`--cassandra-yaml`, `--dse-yaml`, `--conf-dir`, `--dse-home`, `--data-dir`,
  `--metadata-dir`). A damaged `nodes/peers` is repaired on DSE first. `cannot read nodes/local: a nodes/local.old is
  left in <dir>: a rewrite in progress or interrupted; run the tool again, and if it persists with DSE stopped, start
  DSE once` (the same with `nodes/peers` and `peers.old`): DSE, and HCD 2.0's import of the nodes files, put the `.old`
  file back in place of the file. After that start of DSE, wait until `nodetool status` shows its peers before the next
  run. `cassandra-rackdc.properties`: warning `..., which the snitch <X> reads` (fix it as for a blocking input); info
  `..., which the snitch <X> does not read` or `..., the snitch DSE runs with is not known` (nothing to do).
- **`NO_PEERS_FILE`**, info: `no nodes/peers in <dir>: this node is counted as a single node` (DSE 6.9.26, for one,
  writes none on a node that never had a peer; a missing file with a `peers.txn` left is read the same way, one with a
  `peers.old` left is `UNREADABLE_INPUT`). If `nodetool status` lists other nodes, the file is lost: apply no remedy
  that changes the replication, restart DSE on this node and wait until `nodetool status` shows its peers (DSE writes
  the file anew), run the tool again, and if it is still missing report to the upgrade owner.
- **`NOT_A_DSE_NODE`**, blocking: `no nodes/local in <dir>`. Point the tool at DSE's metadata directory
  (`--metadata-dir`), then run the tool again.
- **`INSPECTION_ERROR`**, blocking: `the inspection of <part> failed: <error>`; the other parts still ran. Report the
  error with the tool's output; the node cannot be declared ready until the inspection completes.
- **`DEFAULTS_ASSUMED`**, info: `DSE's cassandra.yaml does not set these directories, DSE's defaults are assumed:
  <list>`: under `<DSE home>/data` when the `cassandra.yaml` read is under the DSE home (a tarball install, whose start
  script sets that directory), under `/var/lib/cassandra` otherwise; and the Advanced Replication directories checked
  for a relative `cdc_raw_directory` (`ADVANCED_REPLICATION`). Check that they are the node's directories; otherwise
  pass them (for Advanced Replication, check by hand that the directory DSE uses holds no file).
- **`SSTABLES_ONLY`**, info: `system_schema and system_auth are read from their sstables, without what DSE has not
  flushed`. Run `nodetool flush system_schema` and `nodetool flush system_auth` right before the tool.

## 4. Aggregate mode

The aggregate reads the files named `*.json` or `*.JSON` of one directory (not its subdirectories; links are
followed), in the order of their names, and checks the facts that span nodes. It never reads a node's files and needs
no running node. Its result is `READY` (exit 0) when it has no blocking finding, else `BLOCKED` (exit 1).

`READY` needs all of these: every file is a node report of this tool and of format 2; every node report is `READY`;
every node runs a release of the same DSE line (different patch releases warn), with one schema version and one cluster
name; no node is reported twice; every DSE peer a report lists has a report of its own (a peer already on HCD 2.0 needs
none); every DSE node has the same `storage_port`. It checks neither the age of the reports nor the release of the tool
that wrote them.

**Collecting the reports of a large cluster.** There is no time limit: on a cluster of hundreds of nodes the collection
can take days. What matters instead:
- One release of the tool, that of the HCD 2.0 tarball to be installed, for every report and for the aggregate. Each
  JSON report records it as `software_version` (the screen report names it in its first line); `grep -ho
  '"software_version" *: *"[^"]*"' <directory>/*.json | sort | uniq -c` must print one line.
- The reports are taken once the change freeze has begun: from the first report to the end of the upgrade, no schema,
  role or permission, topology or configuration change, and, from DSE 5.1, no `TRUNCATE`.
- A node's report is taken again if the node was restarted with a changed configuration, or if the schema, the
  permissions or the topology changed after its report (the freeze was broken: take the reports again).
- One file per node in one directory, named by the node's address or host id (for example
  `preflight-<broadcast address>.json`); a node's new report replaces its file (two reports of one node are
  `DUPLICATE_REPORT`). Each report records when it was written, `generated_at` (UTC), in its JSON.
- The aggregate can run on the partial directory at any time to track the collection: `MISSING_REPORT` lists, by
  address and host id, every DSE node the `nodes/peers` of the reports so far name without a report of its own.
- The gate is the aggregate run on the complete set just before the first node is upgraded: `READY`.

- **`NODE_BLOCKED`**, blocking: `nodes not ready: <node> [<codes>], ...`. Resolve the blocking findings of each node
  report, then run the tool on those nodes again.
- **`MISSING_REPORT`**, blocking: `DSE nodes without a report: <addr> (host id <id>) listed by [<nodes>], ...`. Run
  the tool on each of them and add its report; an entry of a node that has left the cluster is stale: restart DSE on
  the nodes listing it to refresh their `nodes/peers`.
- **`DUPLICATE_REPORT`**, blocking: `more than one report for the same node: <list>`. Keep the latest report of each
  node.
- **`MIXED_RELEASES`**, blocking: `the nodes record release_version of different DSE lines: <v> on <nodes>; ...` (DSE
  5.1, 6.8 and 6.9 are the lines; a release of none is a line of its own; `<v>` is `DSE <dse_version>` for a report
  without release_version). Bring every node to the same line, 6.9 preferred (P3). Warning: `the nodes record different
  patch releases of the same DSE line: <v> on <nodes>; ...`: the upgrade goes on.
- **`SCHEMA_DISAGREEMENT`**, blocking: `the nodes record different schema versions: <v> on <nodes>; ...`. Wait for
  schema agreement (`nodetool describecluster` shows one version), then run the tool on every node again.
- **`CLUSTER_NAMES`**, blocking: `the reports come from more than one cluster: ...`. Aggregate the reports of one
  cluster at a time.
- **`MIXED_STORAGE_PORTS`**, blocking: `the DSE nodes differ in their storage_port: 7000 on <nodes>; 7010 on <nodes>`. A
  report without one counts as 7000. The node report records each port as a YAML loader reads DSE's `cassandra.yaml` (an
  unquoted `0x1B58` is 7000), and the aggregate compares those values as text, trimmed: a value quoted in another form
  (`"0x1B58"`) differs from 7000. Make the `cassandra.yaml` of every DSE node set the `storage_port` DSE runs with, the
  same everywhere; check by hand DSE's JVM options for `-Dcassandra.storage_port` (and, with internode encryption,
  `-Dcassandra.ssl_storage_port`), which must be absent or give the port of the file (the command line of the running
  DSE process lists them; appendix A.11); run the tool again on those nodes; carry that port into HCD 2.0 unchanged
  (section 3b step 3): DSE's pre-4.0 messages give addresses without a port, which HCD 2.0 completes with its own
  `storage_port`.
- **`UNREADABLE_REPORT`**, blocking: `reports that cannot be read: <file> (not a node report of format 2)`, `<file> (a
  null section or entry, or a finding without code or severity)`, `<file> (<Exception>: <message>)`. An aggregate, Paxos
  rollback or rollback-check report in the directory is one too, and so is a file with more than whitespace after its
  report (`MismatchedInputException: Trailing token …`, a second report appended to the file, for example). Run the tool
  again on those nodes with `--json` and remove from the directory any file that is not a node report of this tool.
- **`NO_REPORT`**, blocking: `no report in <directory>`. Collect the `--json` report of every DSE node into one
  directory.
- **`INTERNODE_TLS`**, warning: `the DSE nodes differ in their internode TLS settings: internode_encryption <v>,
  ssl_storage_port <p> on <nodes>; ...`. Give every DSE node the same `internode_encryption` and `ssl_storage_port`
  before the upgrade, and check by hand that no `-Dcassandra.ssl_storage_port` in DSE's JVM options gives another
  port (appendix A.11): HCD 2.0 dials the `ssl_storage_port` of its own configuration on the DSE nodes, and DSE dials
  its own on the upgraded nodes.
- **`UPGRADED_PEERS`**, info: `nodes already running HCD 2.0 (no report needed): <list>`. Nothing to do.

A report whose `cassandra.yaml` could not be read (already in `NODE_BLOCKED`) is left out of the `MIXED_STORAGE_PORTS`
and `INTERNODE_TLS` comparisons.

**Output.** The aggregate prints `Reports read: <n>`, one line per report (`<node> (<file>): <result>, <n> blocking,
<n> warnings`), the result, the findings, and the warnings of the node reports grouped by code. The JSON (`kind`
`aggregate`, `format_version` 2) has `reports_read`, `nodes` (one entry per report, with its `data_center` and
`rack`), `findings` and `warnings_by_code`. Every data center and rack must be the one `nodetool status` shows
(section 1 item 0).

## 5. Paxos rollback mode (`--paxos-rollback`)

The rollback in place (section 4) keeps `system.paxos` as HCD 2.0 left it, which DSE reads: it needs no run of this
mode. The rollback from the snapshot replaces `system.paxos` with the pre-upgrade snapshot (section 4, steps 5 and 6),
so its open Paxos rounds must be completed, and its commits since the upgrade kept on the other replicas that hold
them, by the serial reads this mode lists: the reads of the first two cqlsh files run through another node before DSE
starts; those of the after-start file, and the manual reads that need this node, run through this node once DSE runs on
it and before another replica of the keyspace is rolled back (below). Run the tool after the drain of HCD 2.0, before
the restore of `system`, DSE not started; it does not check the drain. A run after a complete restore of `system` exits
2 with `no system sstable of the data directories [<dirs>] lies outside the snapshot <tag>`: undo the restore, then run
the tool again. A partial (interrupted) restore is not detected: undo it before the run (the runbook's undo block
detects one). The same refusal can come when `--data-dir` names only some data directories.

**Its options.** `--snapshot <tag>` names the snapshot the rollback restores, by its tag, not a path (`--snapshot
takes the tag of a snapshot, not a path`); it is needed when the node has several `pre-hcd-*` snapshots (`several
pre-hcd-<timestamp> snapshots in the data directories: ...; pass --snapshot <tag>`), which is always the case after an
earlier rollback and re-upgrade; with none (`no pre-hcd-<timestamp> snapshot of the system or system_schema tables in
the data directories [...]: pass --snapshot <tag>, or --data-dir`), pass the tag of the snapshot taken before the
upgrade, or `--data-dir`. `--dc <name>` gives this node's data center (default from `nodes/local`, else
`cassandra-rackdc.properties`). `--serial-consistency <keyspace>=SERIAL|LOCAL_SERIAL` (repeatable; `*` for every
keyspace not named) gives the serial consistency the tables of a keyspace are written at. `--cql <file>` is described
below.

**What it lists.** It reads, each sstable on its own, the `system.paxos` sstables of the data directories and of the
snapshot, opened offline (on a node going back to DSE 6 only in the trie format; DSE 5.1: section 7.3). A row is open
when `proposal_ballot` is set and `most_recent_commit_at` is absent or older; empty proposals count; a proposal no later
than its commit is listed too when the commit expires first within 24 hours of the run. It also lists every partition
whose commit in the live sstables of the data directories the snapshot does not hold, or holds at an earlier ballot
(`commit_not_in_snapshot` in the JSON for a row not already listed as open): a live commit whose ballot is later than
the latest ballot the snapshot holds for the partition, within the TTL of `system.paxos`. To be safe it also lists a
commit it cannot compare: a ballot that is not a time UUID, or a partition whose commits are in a snapshot sstable it
cannot read. The restore drops the commits the snapshot lacks or holds at an earlier ballot, and Paxos v1 needs them to
keep another replica's older proposal from replaying. A serial read sends the latest commit of the replicas that answer
it to those of them that miss it: it keeps a commit only where another replica of that quorum holds it, and a commit
only this node holds is lost. Since `system.paxos` keeps its rows for gc_grace, expect about one read per partition
this node is a replica of that took an LWT since the upgrade. The reads protect such a commit only if it was made at
`QUORUM` or `LOCAL_QUORUM`: a commit at `ONE` or `ANY` may exist on this node only, and the tool says so in its output
and in the header of each cqlsh file (`The reads protect the commits this node holds alone only if they were made at
QUORUM or LOCAL_QUORUM: a commit at ONE or ANY may exist on this node only.`). A commit of another ballot at the
snapshot's timestamp counts as missing and is listed. It finds each table by `cf_id` in the schema of the data
directories and of the snapshot, and writes one `SELECT ... LIMIT 1` serial read per partition. Every keyspace, table,
column and user type field name of a read is in double quotes, since DSE reserves words HCD 2.0 does not (`default`,
for example), and so is each partition's key condition in the output and in the JSON (`where`, `select`).

**Its heap.** The tool runs with the heap of `MAX_HEAP_SIZE` (default 512M). On a node with millions of LWT partitions
since the upgrade, if it exits 2 with `the tool ran out of memory (<n> MiB of heap): run it again with a larger
MAX_HEAP_SIZE, such as MAX_HEAP_SIZE=4G`, run it again so: `MAX_HEAP_SIZE=4G
<hcd>/tools/bin/dsepreflight --paxos-rollback ...`.

**What each partition gets**, by the keyspace's replication and the serial consistency, a replication factor above
the nodes of the nodes files counting as those nodes (in each data center for `NetworkTopologyStrategy`). Without the
nodes files the replication factors of the schema are taken as the replicas; each such read's reason says `(the node
counts are unknown: a factor above the nodes is not detected)`, and the output and the header of each cqlsh file that
holds reads say it once (`The nodes files do not tell how many nodes each data center has: the reads take each
replication factor as the replicas they can reach, so a factor above the nodes is not detected.`): check by hand that
every keyspace listed has no more replicas than nodes.

| Action | Meaning | What to do |
|---|---|---|
| `READ` | The read is listed (also when the replicas cannot be counted) | Run it |
| `AFTER_START` | No quorum without this node; each with it holds another replica of every round | After DSE starts (below) |
| `SKIPPED` | No read needed: a local keyspace, or factor 1 for a partition listed for commits only | Nothing |
| `CANNOT_PROTECT` | An open proposal at factor 1: this node is the whole quorum | Decide before DSE starts (below) |
| `CHOOSE` | `SERIAL` and `LOCAL_SERIAL` may be different quorums | Pass `--serial-consistency` (below) |
| `MANUAL` | Not located, the replication contradicts this node, no quorum, or no safe read after start | By hand (below) |

- `AFTER_START`: the read goes to the third cqlsh file (below), to run through this node once DSE runs on it and
  before another replica of the keyspace is rolled back. Until then a round on the partition reaches another replica
  that holds its later commit and sends it to this node; if those replicas are rolled back first, the commit is lost,
  and an older proposal can replay over the committed value.
- `SKIPPED` at factor 1: no other replica holds a proposal the commit kept from replaying.
- `CANNOT_PROTECT`: the Paxos state of the upgrade of those partitions is lost at the rollback, and an open proposal
  of the snapshot can replay over newer data; accept it or keep the node on HCD 2.0.
- `CHOOSE`: a serial read at the consistency the table is not written at can complete an old proposal over a newer
  committed value: pass `--serial-consistency <keyspace>=SERIAL` or `=LOCAL_SERIAL`, the one of the application.
- `MANUAL`, table in no schema read: if the table was dropped, nothing is to read; otherwise find it by its id
  (`system_schema.tables.id`) and read the partition of `row_key 0x...` by hand; key not decodable: read it by hand;
  no replica where this node holds Paxos state: check the replication and this node's data center.
- `MANUAL`, no quorum: a serial read commits a proposal it replays, and reads the data, at `QUORUM` (`LOCAL_QUORUM` at
  `LOCAL_SERIAL`) of the schema's factor, not of the replicas that exist, so a factor above the nodes can need more
  replicas than a read reaches: `<factor> <f> on <n> replicas: QUORUM needs <q>, and <m> are up without this node`
  (`..., and 2 exist` with 2 replicas; `...; with an odd number of replicas, a read once DSE runs cannot protect a
  round` with an odd number of them, 3 or more). Where the quorum is no more than the replicas that exist (at
  `LOCAL_SERIAL`, those of this data center) and they are of an even number, run the partition's read (`select` in the
  JSON) at its serial consistency through this node once DSE runs on it, with every other replica up and before another
  replica of the keyspace is rolled back, as for the after-start file. With an odd number, a round prepares on a
  majority of the replicas that exist, and one with this node can miss the others of a round it took part in; where the
  quorum is above them, no serial read can succeed: the round cannot be protected. Accept it, or do not roll back.
- `EverywhereStrategy` at `LOCAL_SERIAL`: a round prepares on a majority of this data center's replicas; HCD 2.0,
  like DSE 5.1, also counts every replica of the keyspace for `LOCAL_QUORUM`, while DSE 6 counts those of the data
  center. A read before DSE starts can run through an upgraded node, so it is `READ` only where a quorum of every
  replica is up in this data center without this node (`an upgraded node's LOCAL_QUORUM counts all <n> replicas and
  needs <q> in data center <dc>, and <m> are up without this node`; `1 is up` with 2 replicas there). Otherwise it is
  `AFTER_START`, through this node once DSE runs on it, where this data center has an even number of replicas and the
  release it goes back to finds its `LOCAL_QUORUM` among them (`...; DSE 6 needs <q'> of the <r>, so the read runs
  through this node once DSE runs, ...`). With an odd number, a quorum with this node can miss the others of a round
  it took part in: on the way back to DSE 6 the read is `MANUAL`, to run before DSE starts through a DSE 6 node of
  this data center (`...: run the read before DSE starts through a DSE 6 node of data center <dc> (DSE 6 needs <q'> of
  the <r>); without one, the round cannot be protected`); on the way back to DSE 5.1, and where the quorum is above
  the replicas of this data center (`..., and <r> exist: no serial read can succeed`), the round cannot be protected:
  accept it, or do not roll back.

**Results.**

| Result | Exit | Meaning |
|---|---|---|
| `NOTHING_TO_READ` | 0 | No partition has an open round or a commit the snapshot lacks |
| `READS_LISTED` | 0 | Every partition listed is covered by the reads listed, or needs none: run them (step 6) |
| `NO_READ_NEEDED` | 0 | Partitions listed, none of which needs a read |
| `NEEDS_ATTENTION` | 1 | Some partitions need a decision, or the report lists problems (below) |

**Problems** (printed `PROBLEM: <text>`) and what to do:

- `cannot read cassandra.yaml <file>: DSE's defaults are assumed (...)`: pass `--conf-dir` or
  `--cassandra-yaml`, or `--data-dir` and `--metadata-dir`.
- `no system/paxos-<id> in the data directories [...]: nothing was read` / `...: their Paxos state was not read`:
  check `--data-dir`. `the snapshot <tag> has no system/paxos-<id>/snapshots/<tag>: its Paxos state was not read`:
  check that the snapshot is complete before the restore.
- `cannot list the sstables of <dir> (...)`, `cannot read <sstable> (...)` (a `big` one included): check it by hand
  with `sstabledump` on a copy of its files, as runbook section 4 step 5 says.
- `cannot read nodes/local|nodes/peers: <error> (<dir>): the data centers are unknown`: run the tool as the user DSE
  runs as (or root) if it is for the permissions; otherwise name the serial consistency of every keyspace whose
  replicas may span data centers with `--serial-consistency`. A missing `nodes/peers` leaves the data centers unknown
  too.
- `this node's data center is unknown: neither --dc, nor the nodes files, nor cassandra-rackdc.properties name it`:
  pass `--dc`, or `--rackdc <file>`. `--dc <dc> but <nodes/local> records data center <dc'>`, `data center <dc>
  (<source>) is neither in <nodes> nor in the replication of any keyspace (...)`: check `--dc`.
- `--serial-consistency names keyspace <ks>, which is in no schema read`: check the name.
- `cannot read system_schema ...: the tables are taken from the schema of the <other> alone`: nothing, if the
  partitions are all located.
- Notes on a partition: `proposal_version N is not a known DSE 6 or HCD 2.0 version: whether the proposal is empty is
  unknown`, `the value of <column> (<type>) is written as a blob`: the read is listed; run it.

A run that cannot read `system_schema` in the data directories nor in the snapshot exits 2. On exit 1, read the
report, run the tool again with the options it names, and repeat until only entries that need a decision are left
(section 4 step 5).

**How long the reads hold.** The screen output, the cqlsh files and the JSON (`valid_until`) give a time 24 hours
after the run (`Run the tool again if DSE does not start before <time>.`): if DSE does not start before it, run the
tool again, and run the reads of the new files.

**The cqlsh files.** With `--cql <file>`, the tool writes the `SERIAL` reads to `<file>`, the `LOCAL_SERIAL` reads to
`<file>-local-serial.cql` and the reads to run through this node once DSE runs on it (the `AFTER_START` reads) to
`<file>-after-start.cql` (`<file>` without its `.cql`: `--cql /tmp/paxos-reads.cql` writes
`/tmp/paxos-reads-local-serial.cql` and `/tmp/paxos-reads-after-start.cql`), replacing the files of an earlier run; a
file with no read says `-- No read is needed at SERIAL.` (or `LOCAL_SERIAL`); the output gives the number of reads in
each file and names the after-start file only when it holds reads. Without `--cql` it prints them, unless they are more
than 1000: then it says `<n> reads are listed, too many to print: --cql <file> writes them to files.` Past 1000
partitions the output counts them by table and by what to do, then prints one by one those decided partition by
partition (`MANUAL`, `CANNOT BE PROTECTED`), which no cqlsh file holds; the `CHOOSE` partitions, decided for a whole
keyspace with `--serial-consistency`, are only counted; the JSON report of `--json` lists each one. The header of the
first two files says how to run them (`-- Run it through another node, with every other replica of these partitions up:
cqlsh <node> -f <this file>.` / `-- Run it through another node of data center <dc>, with every other replica of these
partitions in that data center up: ...`, then `-- Run it again until no statement fails. Do not start DSE before every
read has succeeded.`): through a DSE node while one exists, as a role with `SELECT` on these tables, never the
`LOCAL_SERIAL` file through a node of another data center. The after-start file holds the reads of both consistencies,
or `-- No read is needed after DSE starts.`; its header (`-- Run it through this node once DSE runs on it, with every
other replica of these partitions up, and before another replica of these keyspaces is rolled back: ...`, then `-- Run
it again until no statement fails.`) puts no condition on DSE's start: run it through this node once DSE runs on it,
until no statement fails. A statement fails with `Unavailable`, a timeout or `CasWriteUnknownResult`. With
`NEEDS_ATTENTION`, each file starts with `-- INCOMPLETE: <n> partitions need a decision; the report lists <n> problems.
See the report before running this file.` (what applies) or `-- NOTE: this file leaves nothing out; the other serial
consistency needs attention.` The JSON report (`kind` `paxos_rollback`, `format_version` 2) has the data center and its
source, the snapshot, `valid_until`, the directories and sstables read, the `partitions` with their reads, the
`problems` and the cqlsh files written; each partition and sstable gives the rows listed as `rows_listed`.

## 5a. Truncation records mode (`--truncation-records`)

On a node rolled back to DSE 6, with HCD 2.0 stopped and DSE not started, before any restore of `system` (section 4):
the tool refuses to run while something accepts connections on the node's `storage_port` (on `listen_address`) or
`native_transport_port` (on `native_transport_address` or `rpc_address`) of the `cassandra.yaml` it reads. When an
interrupted write of DSE left `nodes/local.old`, it first does what DSE does at its start: `local.old` takes the place
of `local`, and `local.txn` is deleted. Then it reads the truncation records of `system.local` from the sstables of the
data directories and those of DSE's `<metadata_directory>/nodes/local`, and writes into `nodes/local` those the file
lacks or holds at an earlier time or commit log position (an entry keeps the later time and the later position of the
two), keeping every other key of the file; the file is written to `local.txn`, synced and renamed over `local`, with the
owner and the mode of `local`, then its directory is synced. It is the only mode that writes to a node file. It takes
`--dse-home`, `--conf-dir`, `--cassandra-yaml`, `--dse-yaml`, `--data-dir`, `--metadata-dir` and `--commitlog-dir`, and
prints:

```
An interrupted write of DSE left <file>.old: put back in place of <file>, <file>.txn deleted, as DSE does at its start
Truncation records: <n> in system.local, <m> in <metadata_directory>/nodes/local
Copied <k> record(s) into <metadata_directory>/nodes/local:
  table id <id>, truncated at <time>, position CommitLogPosition(segmentId=<id>, position=<n>)
```

(the first line only after such a recovery) or, the second time, `Nothing to copy: <file> holds every record of
system.local` (the directory of the file is synced again first). Exit 0 then; `ls -l <file>` shows the owner and the
mode it had. The records are read from the sstables only: when the commit log directory holds segments of HCD 2.0
(`CommitLog-6-<id>.log`, after a stop without a drain), it also prints `Note: <dir> holds <n> commit log segment(s) of
HCD 2.0, which this copy does not read: a TRUNCATE HCD 2.0 had not acknowledged when it stopped may be only there; run
such a TRUNCATE again on DSE after the rollback`. Exit 2 with `the truncation records were not copied: <reason>`, the
file unchanged unless the sync of its directory failed (the records may then be in the file, not yet safe from a power
loss: run the mode again until it exits 0): `<address> accepts connections, so HCD 2.0 or DSE runs on this node: stop it
first`, `no <metadata_directory>/nodes/local` (the node's rollback is the rollback from the snapshot, whose step 5 puts
the file back first), `system.local holds host id <id> and <file> <id>: the files of two nodes` (check `--data-dir` and
`--metadata-dir`), `system.local holds no host id: …` or `<file> holds no host id: …` (report it), `no directory of
system.local in <dirs>` or `the system.local sstables of <dirs> hold no live row of key 'local'` (check `--data-dir`: a
data directory left out of the list, for example; after the restore of section 4 it is too late: report it), an
sstable or a file that cannot be read or written, or a directory that cannot be synced. A DSE 5.1 node is refused (exit
2).

## 6. What the tool does not check

The tool sees DSE's files, not the running process, and only one node at a time. Check these by hand:

| Not checked | Where the runbook covers it |
|---|---|
| The live state: every node `UN` (`nodetool status`), the schema versions P2 expects (`describecluster`) | P1, P2 |
| NodeSync stopped (`nodetool nodesyncservice status`), no compaction or repair running (`compactionstats`) | P4, P6 |
| No streams (`nodetool netstats`), the DSE hints delivered (the hints directory) | P6, 3b step 0 |
| DSE's JVM options overriding `storage_port`/`ssl_storage_port`, and the port DSE listens on | Appendix A.11 |
| Internode TLS on DSE 6.9.7+: that the running DSE uses `enable_legacy_ssl_storage_port` | Section 1; P3 |
| `hint_window_persistent_enabled` (from DSE 6.8.65 and 6.9.23) unset or `true` in DSE's `cassandra.yaml` | Section 1 |
| The seed lists, with several data centers | Section 1, order of work step 4b; section 3b, "Seeds" |
| The HCD 2.0 tarball, and a Java version HCD 2.0 supports where DSE's is not one, staged on each node | Section 3, "Staging, before 3a" |
| The per-table NodeSync flag, and the short `gc_grace_seconds` | Section 1 item 6 |
| The replication of the replicated system keyspaces other than `system_auth` | Section 1 item 7 |
| Driver settings: native protocol V4 (and every `cqlsh` that runs `COPY`), no continuous paging | P8; appendix C |
| Batches left in `system.batches` | Section 3b, "Batches, before step 0" |
| In the mixed phase, the other DSE nodes; the upgraded nodes (`nodetool compatstatus`) | P1 to P4, P7, P9 |
| No DDL, grant or repair through a DSE node in the mixed phase | Section 1 item 5 |
| HCD 2.0's configuration once written | Section 3b step 3 |
| Changes not flushed to sstables (`SSTABLES_ONLY`) | Section 1 item 0 |
| That the data center and rack of each node are the ones `nodetool status` shows | Section 1 item 0 |
| No grant change after the preflight | "Security first" |
| In the Paxos rollback mode: that HCD 2.0 was drained and stopped, and DSE not started | Section 4 step 5 |
| In the file check of a rollback and the truncation records mode: that HCD 2.0 is stopped and DSE not started | Section 4 |

## 7. DSE 5.1 nodes

The procedure of the upgrade from DSE 5.1 is [RUNBOOK-DSE51.md](RUNBOOK-DSE51.md); in this section "runbook" means
that file. The tool runs as on a DSE 6 node (from the unpacked HCD 2.0 tarball, with a Java version HCD 2.0 supports, as
root or as DSE's user; a Java its launcher refuses, the Java 8 of a DSE 5.1 node among them, ends the run with exit 1
before any report, as section 1 says).

**Which inspection.** The tool takes a node for a DSE 5.1 node when its metadata directory has no DSE 6 `nodes/local`
(or `nodes/local.old`) and the `DSVersion=` line of `ds_version.txt` names a release before 6, or, without a readable
`ds_version.txt`, when `system.local` is in big `m*` sstables and in no trie one. Every other node takes the DSE 6
inspection.

**What it reads.** `system.local`, `system.peers`, `system_schema` and `system_auth.role_permissions` from their big
sstables, each opened from a scratch copy; DSE's `cassandra.yaml`, `dse.yaml`, `cassandra-rackdc.properties` and
`jvm.options` (`--jvm-options <file>`, by default next to `cassandra.yaml`; only its lines that start with `-`); the
data, commit log and hints directories; and the metadata directory HCD 2.0 will use (DSE 5.1 has none, and its
`cassandra.yaml` cannot set one: `/var/lib/cassandra/metadata`, or `--metadata-dir`, which every run needs when HCD
2.0's `metadata_directory` is another directory). **Flush first:** `nodetool flush system`, `nodetool flush
system_schema` and `nodetool flush system_auth`, one keyspace per command (`SSTABLES_ONLY` names the tables).

**The report.** The header reads `DSE 5.1 preflight inspection for the upgrade to HCD 2.0`, the release line `DSE
release: DSE 5.1.<n> (release 3.11.3.<build>, ...)`, the peers line `Peers in system.peers: <n>`, and the last line
`storage_compatibility_mode to set: DSE_5_1`, or `none (release not supported)` for another release, which `DSE_RELEASE`
blocks. The JSON is a node report as in section 2, with `source` `DSE 5.1`; its `storage_compatibility_mode` is
`DSE_5_1` for any DSE 5.1 release from 5.1.24. The settings to carry are in the runbook (section 3b).

**In the mixed phase** (`UPGRADED_PEERS`), no schema change is made, as in section 3: upgrade no further node and
report to the upgrade owner.

### 7.1 Node mode on a DSE 5.1 node

The codes below are those of the DSE 5.1 inspection, with the remedy for DSE 5.1. The other checks of section 3 run as
it says: the authentication classes (`AUTH_SCHEME`, `AUTH_CONFIG_CHANGE`, `SCHEME_PERMISSIONS`, `TRANSITIONAL_MODE`,
`UNSUPPORTED_AUTH_CLASS`), `UNLOADABLE_CLASS` of the partitioner, `CONFIG_ENCRYPTION`, `AUDIT_LOGGING`, `DSEFS`,
`ADVANCED_REPLICATION`, `TIERED_STORAGE`, `LOW_DISK_SPACE`, `TXN_LOG_UNREADABLE`, `TXN_LOG_INVALID`,
`SSTABLE_WITHOUT_TOC`, `HINTS_UNREADABLE`, `HINTS`, `COMMITLOG`, `INSTALLED_RELEASE_UNKNOWN`, `PEER_RELEASE_UNKNOWN`,
`PEER_RELEASE_OLD`, `UPGRADED_PEERS`, the schema codes `UNLOADABLE_KEYSPACE`, `UNLOADABLE_TYPE`, `UNLOADABLE_TABLE`,
`TDE_TABLE`, `LEGACY_AUTH_TABLES`, `JAVA_UDF`, `JAVASCRIPT_UDF`, `UDF_LANGUAGE`, `TRIGGER`, `SEARCH_INDEX`, and the
access-control and schema checks (`PROXY_GRANT`, `DSE_ONLY_PERMISSION`, `DSE_ONLY_RESOURCE`, `NO_ROLE_PERMISSIONS`,
`AUTH_REPLICA`, `TABLE_EXTENSIONS`; `RESTRICT`, `DELEGATION` and `LONE_WRITE_GRANT` cannot fire: DSE 5.1 has no
`RESTRICT`, no `AUTHORIZE FOR` and no `UPDATE` or `TRUNCATE` permission). `NODESYNC`, `SYSTEM_KEYSPACES_FILTERING`,
`VECTOR_COLUMN` and the node's `INTERNODE_TLS` do not apply to DSE 5.1 and are not run.

- **`DSE_RELEASE`**, blocking: `system.local records <release>, not DSE 5.1`, `DSE <v> is before 5.1.24, the first
  release of its line the upgrade accepts: the nodetool scrub of earlier releases can reset the deletion time of
  tombstones`; info `DSE <v> is accepted` (`DSE 5.1.51 is accepted`, for instance; `DSE 5.1 (release <r>) is accepted`
  without `dse_version`), for any later DSE 5.1 patch release. Warning, with that info: `DSE <v> is older than
  <recommended>: updating to it or a later release of its line is recommended before the upgrade` (before 5.1.51):
  update DSE before the upgrade, with DataStax's procedure, unless the upgrade owner accepts the release. A node of
  another line is out of scope, one of an earlier release is upgraded within DSE 5.1 first (section 1, "Required DSE
  release").
- **`INSTALLED_RELEASE_MISMATCH`**, blocking: `the DSE installation <home> is <v> but system.local records DSE <v'>`.
  Restart DSE so that the node runs the installed release (or reinstall the release it runs).
- **`NOT_A_DSE_NODE`**, blocking: `no row of system.local in [<dirs>]`. Point the tool at the node's data directories
  (`data_file_directories` or `--data-dir`); `nodetool flush system` on DSE; a node without a `system.local` row was
  never started.
- **`UNREADABLE_INPUT`**, blocking: `cannot read system.local|system.peers: <cause>`: run the tool again (DSE may have
  been compacting the table); if it persists, run it as the user DSE runs as (or root); a damaged system table is
  repaired on DSE first. `cannot read jvm.options: <file> (<reason>)`: pass `--jvm-options <file>` naming the
  `jvm.options` DSE 5.1 starts with. The other inputs: as in section 3.
- **`NO_PEERS`**, info: `system.peers records no peer: this node is counted as a single node`. None on a single-node
  cluster; otherwise `nodetool flush system` and check that the tool reads this node's data directories.
- **`MIXED_RELEASES`**, **`PEER_RELEASE`**, blocking: a peer neither DSE 5.1 nor HCD 2.0 (`MIXED_RELEASES` `this node
  runs <r>, peers (system.peers) of another DSE line: <list>` when its `dse_version` says so). Such a node is out of
  scope; a stale entry (node gone) is removed on DSE with `nodetool removenode`. `MIXED_RELEASES` blocking also: `peers
  (system.peers) of a release before the first of its line the upgrade accepts (5.1.24), the nodetool scrub of earlier
  releases can reset the deletion time of tombstones: <list>`; upgrade those nodes within DSE 5.1 first.
  `MIXED_RELEASES` warning: `this node runs <r>, peers (system.peers) of other patch releases of the same DSE line:
  <list>`, peers of another DSE 5.1 patch release; the upgrade goes on.
- **`NON_CORE_WORKLOAD`**, blocking: `this node (system.local) records DSE workloads other than Cassandra: <w>` or `peer
  <addr> (system.peers) ...`. Restart each node as a plain Cassandra node (`dse cassandra` without `-s`, `-k`, `-c`,
  `-g`; package installs: `GRAPH_ENABLED`, `SOLR_ENABLED`, `SPARK_ENABLED` and `CFS_ENABLED` set to 0 in
  `/etc/default/dse`) before the first node is upgraded; with `DseSimpleSnitch` the data center is named after the
  workload, so first move such a node to `GossipingPropertyFileSnitch` keeping its data center name.
- **`THRIFT`**, blocking: `Thrift starts with DSE (-Dcassandra.start_rpc=<v> in <jvm.options> | start_rpc <v|unset>
  in DSE's cassandra.yaml)`. Set `start_rpc: false` in DSE's `cassandra.yaml` (and remove `-Dcassandra.start_rpc=true`
  from `jvm.options`), move every Thrift client to CQL, and restart DSE on every node, one at a time, before the first
  node is upgraded (section 1 item 3).
- **`JVM_OPTIONS`**, blocking: `<jvm.options> sets -Dcassandra.force_3_0_protocol_version=true and/or
  -Denable-old-dse-state=true`. Remove them and restart DSE on every node that has them, one at a time, before the
  first node is upgraded.
- **`SOLR_DATA`**, blocking: also `the DSE Search data directory <dir> (-Ddse.solr.data.dir in <jvm.options>)
  exists`. Drop every search index on DSE, then delete the directory.
- **`NATIVE_PORTS`**, blocking: `DSE's cassandra.yaml sets native_transport_port <p> and native_transport_port_ssl <q>`.
  HCD 2.0 serves one native port: remove `native_transport_port_ssl` (the tool blocks while it differs from the file's
  `native_transport_port`, even when it equals a `-Dcassandra.native_transport_port=` value), moving every client of the
  second port, with TLS or not, to the one port, and restart DSE, before the upgrade (section 1 item 4: a client cutover
  agreed with the application teams). The tool reads `cassandra.yaml` only: when DSE's command line sets
  `-Dcassandra.native_transport_port=`, the main port is that value, and a `native_transport_port_ssl` equal to the
  file's `native_transport_port` still opens a second port (section 1 item 4).
- **`ROW_LEVEL_ACCESS`** (`dse.yaml`), warning: `authorization_options.allow_row_level_security is true in dse.yaml`.
  Not a blocker alone: the schema and grant findings below decide.
- **`SNITCH`**, **`EC2_NAMING`**, **`IDENTITY_MISMATCH`**, warning: as in section 3, against `system.local`; for
  `DseSimpleSnitch`, use `GossipingPropertyFileSnitch` with `dc=` and `rack=` of `system.local`.
- **`TDE_TABLE`** (`system_info_encryption`), **`TDE_COMMITLOG`**, blocking: turn them off as in section 3
  (appendix B).
- **`TDE_TABLE`** (schema and sstables of the other tables), blocking: `encrypted (TDE) tables: <list>` and `sstables
  still encrypted, or with a CompressionInfo.db that cannot be read: <list>`, as in section 3, with the same remedies
  on DSE 5.1.
- **`TDE_TABLE`** (sstables), blocking: `sstables of the tables system_info_encryption encrypts, still encrypted or with
  a CompressionInfo.db that cannot be read, while the setting is off in dse.yaml: <list>` (or `... while dse.yaml
  cannot be read: <list>`; the entries as in section 3; DSE 5.1 has no `system_backups`). HCD 2.0 has no encrypting
  compressor and fails to open such an sstable, as in section 3: the node does not start, or starts without the
  batches and Paxos state it holds. With the `system_key_directory` still in place, run `nodetool upgradesstables -a
  system batches paxos` on this node, then the tool again, before the first node of the cluster is upgraded.
- **`DROPPED_COLUMN_TYPE`**, blocking: `sstables whose serialization header names a dropped column of a type the DSE 5.1
  mode does not write, a non-frozen UDT or a custom type, which HCD 2.0 cannot compact in that mode: <ks>.<t>: <Data.db
  path> (<columns>), ...` (or `(its serialization header cannot be read: <error>)`, `(no serialization header)`). The
  header names a column the table no longer has (as a static or a regular column) with such a type; HCD 2.0 reads a
  dropped non-frozen UDT as a non-frozen tuple, which the DSE 5.1 mode does not write either: every compaction, scrub,
  cleanup and `upgradesstables -a` of the sstable would fail. DSE 5.1 rewrites an sstable with the table's columns only:
  run `nodetool upgradesstables -a <keyspace> <table>` on this node, then the tool again. If it fails on DSE 5.1, stop
  and report.
- **`SSTABLE_FORMAT`**, blocking: `big sstables older than me` (also names before Cassandra 2.2): `nodetool
  upgradesstables` on DSE 5.1 first (section 1 item 2); a release that does not write `me` is upgraded within DSE 5.1
  first, with DataStax's procedure. `big sstables newer than me`, `trie sstables, which DSE 5.1 does not write`,
  `sstables with a non-numeric id`, unknown names: files DSE 5.1 does not write (another software, or HCD 2.0 outside
  the DSE 5.1 mode): find out what wrote them; move them out once their data is safe.
- **`HINTS_COMPRESSION`**, blocking: `hints_compression` set, or DSE 5.1 hints files whose header records any parameter.
  Remove `hints_compression` from DSE's `cassandra.yaml` (and turn `system_info_encryption` off in `dse.yaml`: it is
  what makes DSE 5.1 write encrypted hints files), restart DSE, and wait until the existing hints files are delivered
  and gone.
- **`PENDING_HINTS`**, warning: `DSE hints files not delivered yet: <targets>` (DSE 5.1 hints files,
  `<host id>-<timestamp>-1.hints`), or `cannot list the hints directory <dir>: <error>`. Before this node is upgraded,
  wait until DSE has delivered them and they are gone from its hints directory, but for those of upgraded nodes
  (section 3b step 0). A hints directory that cannot be listed: make it readable by the user running the tool and run
  the tool again before the upgrade; until then the hints files are not checked for `HINTS_COMPRESSION`.
- **`HINTS_UNREADABLE`**, blocking: `DSE hints files whose descriptor fails its checksum, on which HCD 2.0 fails at its
  start: <file> (<reason>)`. HCD 2.0, as DSE 5.1, stops its start with an `FSReadError` on such a file. Move it, with
  its companions, out of the hints directory before the upgrade (its hints are lost: repair the tables of its target),
  then run the tool again. The other unreadable headers are the warning of section 3.
- **`NON_DSE_HINTS`**, blocking: `hints files DSE did not write: <list>`. DSE 5.1 never delivers them and blocks the
  later files of their target: remove them, as the rollback of a node to DSE 5.1 does.
- **`COMMITLOG_VERSION`**, blocking (a warning when the directory cannot be listed): `commit log segments of versions
  other than DSE's 6 ...`. Find out what wrote them and move them out of the commit log directory once their data is
  safe (a rollback to DSE 5.1 removes HCD 2.0's segments).
- **`MIXED_PHASE_MARKER`**, info: the upgrade of this node already started (marker `dse-upgrade-in-progress`):
  continue with the runbook; keep it while any node runs HCD 2.0 and while this node may be upgraded again.
- **`NODE_RAN_HCD`**, info, **`DEFAULTS_ASSUMED`**, **`SSTABLES_ONLY`**, info: as in section 3.

Schema inspection on DSE 5.1 (every change runs on DSE 5.1, before the first node is upgraded):

- **`COLUMN_TYPE`**, blocking: `columns of a type DSE 5.1 does not read: <list>` (a type outside those of Cassandra
  3.11 and DSE's geometric and date range types, such as a custom type; an upgraded node refuses to start on it).
  Drop these columns (`ALTER TABLE ... DROP`, once the secondary indexes on them are dropped), or their tables for a
  column of the primary key, moving their data to columns of another type first if needed.
- **`DROPPED_COLUMN_TYPE`**, warning: `dropped columns of a type DSE 5.1 does not read; in DSE_5_1, HCD 2.0 does not
  rewrite (compaction, scrub, cleanup) an sstable holding their data newer than the drop: <ks>.<t>.<column> (<type>),
  ...`, such as a dropped non-frozen UDT column, recorded as a non-frozen tuple. In `DSE_5_1`, HCD 2.0 writes the
  sstables of these tables without such a column, as DSE 5.1 does. The cells written before the drop are not read and
  go away with the rewrite. A cell with a timestamp newer than the drop (a `DROP ... USING TIMESTAMP` in the past, a
  client-supplied timestamp ahead of the drop) is read, and while the node runs `DSE_5_1` every rewrite of its sstable
  fails and leaves the sstable in place: a compaction, a scrub (which stops rather than skip the partition),
  `upgradesstables`, a cleanup, a garbage collection. The background compactions of the table retry and fail, and its
  sstables pile up. The error names the column: `Dropped column <column> has data newer than its drop, which the
  serialization header <columns> of an sstable written for DSE 5.1 leaves out: DSE 5.1 does not read its type
  <type>`. Once the node runs `UPGRADING`, these sstables are rewritten normally. Nothing to do when no write of the
  column came after its drop; otherwise keep the `DSE_5_1` window short for these tables, and look for that error in
  the logs of the upgraded nodes.
- **`VIEW_TABLE_ROW`**, blocking: `rows of system_schema.tables of a materialized view: <ks>.<table> (view
  <ks>.<view>), ...`: the row a failed `UNRESTRICT ROWS` on a view leaves. Repair each row while DSE still runs on
  this node, before it is stopped: as a superuser on the node that holds the row, `DELETE FROM system_schema.tables
  WHERE keyspace_name = '<keyspace>' AND table_name = '<table>'` (and the view's rows of `system_schema.columns` only
  if a `DROP MATERIALIZED VIEW` already ran on it), drain and restart it, check the schema agreement with `nodetool
  describecluster`, then drop the view unless one already ran; then run the tool again. A node already down: runbook
  section 6. Never `UNRESTRICT ROWS` on a view: on DSE 5.1 it fails and leaves this row.
- **`MATERIALIZED_VIEW`**, blocking: `DROP MATERIALIZED VIEW` for each (it also removes the view's `rows/` grants);
  beside a `VIEW_TABLE_ROW` row, repair that row first.
- **`COMPACT_STORAGE`**, blocking: `ALTER TABLE ... DROP COMPACT STORAGE` for each, once every sstable of the table is
  at `me` (`nodetool upgradesstables` first); the data stays, but CQL then shows the columns COMPACT STORAGE hid
  (`column1`, `value`) and may show regular columns as static: adapt the applications first, or move the data to a
  new table without COMPACT STORAGE.
- **`UNLOADABLE_CLASS`**, blocking: SASI indexes: `DROP INDEX` for each, and create SAI indexes in their place once
  the upgrade is complete, if needed; `DateTieredCompactionStrategy`: `ALTER TABLE ... WITH compaction = {'class':
  'TimeWindowCompactionStrategy', ...}` (or another strategy HCD 2.0 has); `MemoryOnlyStrategy`: `ALTER TABLE ... WITH
  compaction = {'class': 'SizeTieredCompactionStrategy'}`; other classes as in section 3.
- **`ROW_LEVEL_ACCESS`**, blocking: tables restricted to rows: give the readers by rows the access they need first,
  then `UNRESTRICT ROWS ON <keyspace>.<table>` for each, then `REVOKE` their `rows/` grants, which `UNRESTRICT ROWS`
  leaves; `rows/` grants: `REVOKE SELECT ON '<value>' ROWS IN <keyspace>.<table> FROM <role>` (and the same for
  `MODIFY`). Never `UNRESTRICT ROWS` on a view. A node in `DSE_5_1` refuses to start while one exists.
- **`NON_CORE_KEYSPACE`**, blocking: also `spark_system`, `solr_admin`: drop the keyspace on DSE 5.1 once the feature
  (DSE Analytics, DSE Search) is no longer used.
- **`GRAPH_KEYSPACE`**, blocking: a DSE 5.1 graph, listed as `<g> (with <g>_system and <g>_pvt)` and `<g>_pvt
  (LocalStrategy)`. The keyspaces `<g>`, `<g>_system` and `<g>_pvt` count as a graph only when `<g>_pvt` uses
  `LocalStrategy`, as DSE 5.1 creates it (no CQL statement can); any `LocalStrategy` keyspace whose name ends in `_pvt`
  is listed. Drop the graph on DSE 5.1 (`system.graph('<g>').drop()`).
- **`SYSTEM_AUTH_REPLICATION`**, blocking: as in section 3, counted against the data centers of `system.local` and
  `system.peers` (DSE 5.1's default is `SimpleStrategy` with one replica); DSE 5.1 has no NodeSync step; run
  `nodetool repair -full system_auth` on every node after the change.
- **`UNREADABLE_SCHEMA`**, blocking: also a damaged big sstable of `system_schema` or `role_permissions`: run the tool
  again (DSE may have been compacting); if it persists, `nodetool scrub` that table on DSE 5.1, or restore it from a
  snapshot, before the upgrade.

### 7.2 Aggregate of DSE 5.1 reports

The aggregate works as section 4 says, with `system.local` and `system.peers` in place of the nodes files: it takes
DSE 5.1 reports, and a DSE 5.1 report beside a DSE 6 one is a blocking `MIXED_RELEASES` (aggregate one cluster at a
time). Each node's own report blocks on what concerns that node.

### 7.3 Paxos rollback of a node going back to DSE 5.1

The rollback in place ([RUNBOOK-DSE51.md](RUNBOOK-DSE51.md) section 4) keeps `system.paxos` as HCD 2.0 left it, which
DSE 5.1 reads: it needs no run of this mode. On the rollback from the snapshot, `--paxos-rollback` works as section 5
says, its options, results and exit codes the same; on a node going back to DSE 5.1 (told as the node inspection tells
one) the report is titled `DSE 5.1 rollback: open Paxos rounds of this node and the commits the restore drops`, its JSON
has `rollback_to: DSE 5.1`, this node's data center comes from `--dc`, else `system.local` of the snapshot, else
`cassandra-rackdc.properties`, and the nodes of each data center from `system.local` and `system.peers` of the snapshot
(DSE 5.1 has no nodes files). A proposal at messaging version 10 or 11 is DSE 5.1's, one at `VERSION_40` HCD 2.0's. It
reads the `big` sstables of DSE 5.1 and of HCD 2.0 in the DSE 5.1 mode, each from a scratch copy in a temporary
directory (opening one in place can delete its `Summary.db` or rewrite its `TOC.txt`), and reports an sstable in another
format as one it cannot read (`<sstable> is in the <format> format, which DSE 5.1 does not write`). Problems of its own:

- `no row in system.local of the snapshot <tag>: the data centers are unknown`, `cannot read system.local|system.peers
  of the snapshot <tag>: <cause>: the data centers are unknown`, `no directory of system.peers of the snapshot <tag>:
  the data centers are unknown`: pass `--dc` if this node's data center is unknown, and `--serial-consistency
  <keyspace>=SERIAL|LOCAL_SERIAL` for every keyspace whose replicas may span data centers; do not start DSE 5.1 before
  every read of the first two cqlsh files has succeeded.
- `--dc <dc> but system.local of the snapshot <tag> records data center <dc'>`: check `--dc`.
- Note `proposal_version N is not a known DSE 5.1 or HCD 2.0 version: whether the proposal is empty is unknown`: the
  read is listed anyway; run it.

### 7.4 Rollback check (`--rollback-check`)

Run on the node after the drain of HCD 2.0 in the DSE 5.1 mode (`nodetool drain` exits 0, `DRAINED` in `system.log`),
DSE 5.1 not started (runbook section 4; the tool does not check it): without `--in-place`, for the rollback from the
snapshot, before the restore of `system` and `system_schema`; with `--in-place`, for the rollback in place, which
restores nothing. It reads file names, the descriptors and entries of the hints files, the entries of the commit log
segments (counted, never decoded), with `--in-place` the serialization headers of the sstables of DSE 5.1's tables of
`system` and `system_schema`, and `system.local`, `system.peers`, `system.batches` and, with `--in-place`,
`system_schema.columns`, `system_schema.indexes` and `system.paxos` from scratch copies, and writes nothing to the node.
Its directories come from DSE's `cassandra.yaml`: pass `--commitlog-dir`, `--hints-dir`, `--metadata-dir` and
`--saved-caches-dir` where HCD 2.0's `cassandra.yaml` sets others, and, without `--in-place`, `--snapshot <tag>` when
the node has several `pre-hcd-*` snapshots (with `--in-place` it is a usage error: `--snapshot does not apply to
--rollback-check --in-place`). It takes no other option but `--dse-home`, `--conf-dir`, `--cassandra-yaml`,
`--data-dir`, `--json` and `--help`, and refuses a node inspected as DSE 6 (exit 2). `--in-place` without
`--rollback-check` is a usage error too: `--in-place applies only to --rollback-check`, or with another mode `--in-place
does not apply to --<mode>`. Exit 0: the node can go back to DSE 5.1 (warnings allowed); 1: a blocking finding; 2: a
usage or inspection error. Never start DSE 5.1 while a blocking finding remains. The report is a node report of `kind`
`rollback_check` (format 2), with `inputs.to_remove`, `inputs.kept`, `inputs.dse_home` and, with `--in-place`,
`inputs.rollback` `in place`; the screen output is titled `DSE 5.1 rollback check of this node`, with `, in place` after
it with `--in-place`. The findings below are those of both, but where one says it is of one of them.

- **`UNREADABLE_INPUT`**, blocking: `cannot read cassandra.yaml ..., so the directories are DSE's defaults or those
  given`: run the tool as the user DSE runs as (or root), or point it at the file (`--cassandra-yaml`, `--conf-dir`,
  `--dse-home`), or give every directory. A data or table directory that cannot be read: run it as the user HCD 2.0
  runs as (or root), or point it at the data directories (`--data-dir`).
- **`DEFAULTS_ASSUMED`**, info: check that the defaults are this node's directories; otherwise pass them.
- **`SSTABLE_FORMAT`**, blocking: HCD 2.0 in the DSE 5.1 mode writes big `me` sstables with numeric identifiers,
  but accepts big sstables newer than `me` at its start (`big sstables newer than me`). `nodetool upgradesstables` on
  the node to roll back, in `DSE_5_1`, before its drain rewrites them at `me`: start HCD 2.0 again on this node, run it,
  drain, and run the check again. For other files (trie, non-numeric ids):
  find out what wrote them; move them out of the data directories once their data is safe (their writes come back to
  this node with a repair on DSE 5.1), then run the check again.
- **`SSTABLE_WITHOUT_TOC`**, blocking: `sstables without a TOC.txt: <table>: <n> (<first name>, ...)`. On this node,
  still in the `DSE_5_1` mode and before its drain, run `nodetool upgradesstables -a <keyspace> <table>` for each table
  named, then drain it and run the check again; if they come back, look for an incomplete copy or restore, or a damaged
  disk.
- **`TRANSACTION_LOG`**, blocking: `transaction logs of an operation HCD 2.0 did not finish, which DSE 5.1 would
  replay: <list>`. Start HCD 2.0 again on this node, in the `DSE_5_1` mode, which completes or undoes the operation at
  its start, then drain it (`nodetool drain` exits 0 and logs `DRAINED`), stop it, and run the check again.
- **`TXN_LOG_UNREADABLE`**, warning, **`TXN_LOG_INVALID`**, blocking: as in section 3; they come with `TRANSACTION_LOG`,
  whose remedy (start HCD 2.0 again, drain, check again) applies; for `TXN_LOG_INVALID` report to the upgrade owner
  first.
- **`SAI_FILES`**, warning: `SAI component files, which DSE 5.1 ignores: <list>`. Remove them before DSE 5.1
  starts if you choose to: DSE 5.1 removes them with their sstable; the rollback goes on either way.
- **`SNAPSHOT_MISSING`**, blocking, not with `--in-place`: `no pre-hcd-* snapshot under system or system_schema`, `the
  snapshot <tag> lacks <tables>`. Without `--snapshot`, the snapshot is the only `pre-hcd-*` one under any table of
  `system` or `system_schema`; with several, `SNAPSHOT_AMBIGUOUS` until `--snapshot` names one. Find the snapshot taken
  on DSE 5.1 before the upgrade (pass `--data-dir` if the data directories are not those of DSE's `cassandra.yaml`,
  `--snapshot <tag>` for a tag of another form): without it this node cannot go back to DSE 5.1. A table counts as held
  when any data directory holds its snapshot: with several data directories, check that each directory holding sstables
  of `system.local`, `system.peers` or a `system_schema` table holds its snapshot too.
- **`SNAPSHOT_AMBIGUOUS`**, blocking, not with `--in-place`: `several pre-hcd-* snapshots: <list>`. Pass `--snapshot
  <tag>`, the snapshot taken on DSE 5.1 right before this upgrade (an incomplete leftover counts too).
- **`SNAPSHOT`**, info, not with `--in-place`: `the restore of system and system_schema takes the snapshot <tag>`.
- **`SSTABLE_HEADER`**, blocking, with `--in-place` only: `sstables of system and system_schema whose serialization
  header DSE 5.1's definition of their table does not match: <keyspace>.<table> <file> (<what>)`, where `<what>` is
  `column <c>, which DSE 5.1 does not have`, `column <c> of type <t>, where DSE 5.1 has <t'>`, `partition key
  <types>, where DSE 5.1 has <types>`, `clustering <types>, where DSE 5.1 has <types>` (`none` for no column,
  `<type> DESC` for a column in descending order), `no definition of the table in system_schema` or `its serialization
  header cannot be read: <error>`; or `<keyspace>.<table> <directory> (its files cannot be listed: <error>)` for a table
  directory without a transaction log whose files cannot be listed. The definitions are the rows of the node's
  `system_schema.columns` for DSE 5.1's tables of `system` and `system_schema`; an sstable needs that definition's
  partition key and clustering and no column it lacks. A table created or altered in the mode with `allow_ddl` writes
  `system_schema.tables` with a column DSE 5.1 does not have; the other schema changes made with `allow_ddl` (drops,
  types, functions, aggregates, keyspaces) are not detected (take the rollback from the snapshot after any of them). The
  tables DSE 5.1 does not have are not checked (`ROLLBACK_REMOVES` lists the files of HCD 2.0's own), nor the
  sstables of snapshots and backups. On this finding the node does not go back in place: take the rollback from the
  snapshot ([RUNBOOK-DSE51.md](RUNBOOK-DSE51.md) section 4), whose restore replaces those tables.
- **`SCHEMA_DEFINITIONS`**, blocking, with `--in-place` only: `system_schema defines tables of system and system_schema
  DSE 5.1 does not have, so its definitions of these keyspaces were written by this software: <list>`. The sstables
  are then not checked against them. Take the rollback from the snapshot.
- **`SCHEMA_UNREADABLE`**, blocking, with `--in-place` only: `cannot read system_schema.columns of the data directories:
  <error>`, `cannot read system_schema.indexes of the data directories: <error>`. Run the tool as the user HCD 2.0 runs
  as (or root); if it stays, take the rollback from the snapshot.
- **`SAI_INDEXES`**, blocking, with `--in-place` only: `SAI indexes in system_schema.indexes, whose class DSE 5.1
  does not have: <keyspace>.<table>.<index>, …` (an index whose `class_name` is SAI's class or its alias `sai`, created
  on a node started with `allow_ddl`). Take the rollback from the snapshot, whose restore replaces `system_schema`.
- **`NODE_DATA_MISSING`**, blocking, with `--in-place` only: `no row of system.local in <directories>, so they do not
  hold this node's data`, `no definition of the tables of system and system_schema in system_schema.columns of
  <directories>, so they do not hold this node's data`. The data directories are not the node's: run the tool again
  with `--data-dir` for each data directory of HCD 2.0's `cassandra.yaml`; if the finding stays, stop and report it to
  the upgrade owner.
- **`LOCAL_UNREADABLE`**, blocking, with `--in-place` only: `cannot read system.local of the data directories: <error>`.
  As for `SCHEMA_UNREADABLE`.
- **`RELEASE_VERSION`**, blocking, with `--in-place` only: `system.local records the release version <version>, which
  DSE 5.1 cannot parse at its start` (a version with a build suffix, such as `-<commit>` after its fourth number).
  DSE 5.1 parses that value as the version it upgrades from, and does not start on it. Take the rollback from the
  snapshot, whose restore replaces `system.local`.
- **`PAXOS_WITHOUT_TTL`**, blocking, with `--in-place` only: `system.paxos holds cells written without a TTL, which DSE
  5.1 never purges` (written while `paxos_state_purging` was not `legacy`; the read of `system.paxos` stops at the
  first such row, and reads the whole table when there is none). DSE 5.1 purges `system.paxos` only by the TTL, so
  such a row would stay for good, an accepted proposal of a failed round with it. Take the rollback from the snapshot,
  whose restore replaces `system.paxos`.
- **`PAXOS_UNREADABLE`**, blocking, with `--in-place` only: `cannot read system.paxos of the data directories:
  <error>`. As for `SCHEMA_UNREADABLE`.
- **`OWN_TABLES_UNREADABLE`**, blocking, with `--in-place` only: `cannot list the directories of this software's own
  tables, whose files the rollback removes: <list>`. Run the tool as the user HCD 2.0 runs as (or root); if the finding
  stays, stop and report it to the upgrade owner.
- **`COMMITLOG_DIRECTORY_MISSING`**, **`HINTS_DIRECTORY_MISSING`**, blocking: `no commit log directory at <dir>`, `no
  hints directory at <dir>`. HCD 2.0 always has both, so it is not HCD 2.0's directory, and its segments or hints files
  were not checked: pass `--commitlog-dir` or `--hints-dir` with the directory of HCD 2.0's `cassandra.yaml`.
- **`SAVED_CACHES_DIRECTORY_MISSING`**, warning, only when `--saved-caches-dir` is given: `no saved caches directory at
  <dir>`. Pass `--saved-caches-dir` with the directory of HCD 2.0's `cassandra.yaml`; if it is that directory, the
  rollback goes on.
- **`PENDING_BATCHES`**, blocking: `batches in system.batches, which the drain does not replay and the restore replaces:
  <n>` (with `--in-place`: `batches in system.batches, which the drain does not replay: <n>`); **`BATCHES_UNREADABLE`**,
  blocking: `cannot read system.batches of the data directories: <cause>`. The mutations of those batches not yet
  applied would be lost. `PENDING_BATCHES`: start HCD 2.0 again on this node (`systemctl start hcd`, still in the
  `DSE_5_1` mode) and repeat the rollback from [RUNBOOK-DSE51.md section 4 step 0](RUNBOOK-DSE51.md#s4-step0), which
  replays them (`nodetool replaybatchlog`) before the client port is closed again; the tool then runs again after the
  next drain. A batch the node keeps for a replica it could not reach (its log shows `DSE 5.1 compatibility mode: batch
  <id> is kept in the batchlog and replayed again …`) stays until that replica is up again or has left the ring: report
  it to the upgrade owner. A batch the node keeps for its version or cannot decode (`nodetool replaybatchlog` fails
  naming it; the log shows `Batch <id> of system.batches was written by another version of the software, …` or `Batch
  <id> of system.batches (messaging version <v>) cannot be decoded; …`; the later batches wait behind one that cannot be
  decoded) stays too: at [RUNBOOK-DSE51.md section 4 step 0](RUNBOOK-DSE51.md#s4-step0), save it and report it to the
  upgrade owner, and delete it ([RUNBOOK-DSE6.md section 6](RUNBOOK-DSE6.md#s6-batch)) only once its writes are found on
  their replicas or the upgrade owner accepts their loss; a repair (F3, or on DSE 5.1 once no node runs HCD 2.0)
  restores only the writes that reached at least one replica. `BATCHES_UNREADABLE`: report to the upgrade owner.
- **`COMMITLOG_UNREADABLE`**, blocking: `cannot list the commit log directory <dir>`: run the tool as the user HCD
  2.0 runs as (or root), or pass `--commitlog-dir`. `commit log segments that cannot be read to their end: <list>`:
  as `COMMITLOG_UNFLUSHED`; a segment that stays unreadable is investigated before the rollback.
- **`COMMITLOG_UNFLUSHED`**, blocking: `commit log segments holding mutations the restore does not replace (count), so
  the node was not drained after they were written: <seg> (<n>)` (with `--in-place`: `… mutations the rollback would
  lose (count), …`). Not counted: DSE 5.1's own segments (`CommitLog-6-*.log`), and the writes to `system.local`,
  `system.peers`, `system.peer_events`, `system.compaction_history`, `system.size_estimates`,
  `system.prepared_statements` and to HCD 2.0's `peers_v2`, `peer_events_v2`, `available_ranges_v2`,
  `transferred_ranges_v2`, `sstable_activity_v2` and `table_estimates`, such as those of a start refused at a schema or
  access-control check (`system.paxos` and `system.batches` count). The restore replaces those tables; in place their
  writes since the last flush are lost: DSE 5.1 writes `system.local` again at its start and updates `system.peers` from
  gossip, and the others hold statistics, estimates and prepared statements. The rollback removes HCD 2.0's segments:
  start HCD 2.0 again on this node in the `DSE_5_1` mode, drain it (`nodetool drain` exits 0 and logs `DRAINED`), stop
  it, and run the check again.
- **`HINTS_UNREADABLE`**, blocking: `cannot list the hints directory <dir>`. Run the tool as the user HCD 2.0 runs as
  (or root), or pass `--hints-dir`.
- **`HINTS_DESCRIPTOR_UNREADABLE`**, blocking: `hints files whose descriptor is empty or cannot be read: <list>`. Move
  them, with their companions, out of the hints directory before DSE 5.1 starts, and later repair the tables they may
  hold at F3, or on DSE 5.1 once no node runs HCD 2.0.
- **`HINTS_VERSION`**, blocking: `hints files of a version DSE 5.1 never delivers: <file> (version <v> by its
  name)|(version N by its descriptor)`. Start HCD 2.0 again on this node and let it deliver them (the targets up, until
  the files are gone from the hints directory), then drain and stop it and run the check again; or, with the node
  stopped, remove them with their companions and run the check again at once, and later repair the tables they held, at
  F3, or on DSE 5.1 once no node runs HCD 2.0.
- **`HINTS_DAMAGED`**, blocking: `hints files of version 1 DSE 5.1 would set aside as corrupt or never deliver:
  <file> (<reason>)`. DSE 5.1 would apply its disk failure policy (`stop` in the `cassandra.yaml` it ships, which
  stops the node's transports): move them, with their companions, out of the hints directory before DSE 5.1 starts,
  and later repair the tables of their targets at F3, or on DSE 5.1 once no node runs HCD 2.0.
- **`HINTS_UNVERIFIED`**, blocking: `hints files of version 1 this check cannot read to their end: <file> (<reason>)`
  (such as `its descriptor has an encryption parameter, which this check does not read`). Run the tool as the user
  HCD 2.0 runs as (or root), on a host where the compressor of the files loads and with a heap that holds their
  blocks, and run the check again; or move them out as for `HINTS_DAMAGED`.
- **`HINTS_TRUNCATED`**, warning: `hints files of version 1 of which DSE 5.1 drops some hints: <file> (<reason>)` (a
  partial entry at the end, a hint whose checksum does not match). DSE 5.1 drops those with a warning and delivers the
  others: the rollback goes on; repair the tables of their targets at F3, or on DSE 5.1 once no node runs HCD 2.0.
- **`HINTS`**, info: `hints files of version 1, kept: <host> (<address>, release <r>): n file(s)`. DSE 5.1
  delivers them.
- **`HINTS_FOR_HCD`**, warning: `hints files for targets system.peers does not show running DSE 5.1, which DSE 5.1
  does not deliver to: <list>`. DSE 5.1 delivers only to a peer that gossips its own schema version, which HCD 2.0
  does not: before the drain, let HCD 2.0 deliver them (the target up, until the hints directory holds no file for it:
  `RUNBOOK-DSE51.md` section 4 step 2); otherwise the rollback goes on and they wait for the target's own rollback, or
  remove them and repair the tables they hold at F3, or on DSE 5.1 once no node runs HCD 2.0. DSE 5.1 drops at delivery,
  with no log, a hint older than the smallest `gc_grace_seconds` of its tables: repair those tables if they wait longer.
- **`HINTS_FOR_UNKNOWN_TARGET`**, warning: `hints files for host ids in neither system.local nor system.peers, which
  DSE 5.1 never delivers nor removes: <list>`. Find out which node each host id was (`nodetool status` on another
  node); remove the files of a node that left for good, and repair the tables they hold.
- **`HINTS_TARGETS_UNKNOWN`**, warning: `cannot read system.local and system.peers of the data directories:
  <cause>`. Check by hand (`nodetool status` on another node) that each host id the files name is a node that runs
  DSE 5.1.
- **`SAVED_CACHES_UNREADABLE`**, warning: `cannot list the saved caches directory <dir>`. Check it by hand: the
  rollback empties it before DSE 5.1 starts.
- **`METADATA_UNREADABLE`**, blocking: `cannot list the metadata directory <dir>`. Run the tool as the user HCD 2.0
  runs as (or root), or pass `--metadata-dir` with the `metadata_directory` of HCD 2.0's `cassandra.yaml`.
- **`MARKER_NOT_FOUND`**, blocking: `no dse-upgrade-in-progress in the metadata directory <dir>`, `the metadata
  directory <dir> does not exist`. Pass `--metadata-dir` with the `metadata_directory` of HCD 2.0's `cassandra.yaml`
  (if HCD 2.0's logs since the drain of DSE 5.1 hold a line `Wrote the DSE 5.1 upgrade marker <path>`, the directory
  of that path). If it is that directory: when HCD 2.0's logs show `Unable to write the DSE 5.1 upgrade marker` or
  `Failed to run startup check post-action on`, create the marker by hand there (`dse-upgrade-in-progress`, with the
  line `DSE 5.1 upgrade in progress`, owned by the user HCD 2.0 runs as) and run the check again; the rest of the
  rollback applies without this check only when those logs show the start of HCD 2.0 refused (the ERROR that ended it)
  and none of those lines before it; otherwise never start DSE 5.1 and report to the upgrade owner.
- **`MIXED_PHASE_MARKER`**, info: `the upgrade marker <path>, kept by the rollback`. Keep it while any node runs HCD
  2.0 and while this node may be upgraded again; DSE 5.1 does not read it.
- **`ROLLBACK_REMOVES`**, info: `files the rollback removes before DSE 5.1 starts: <list>` (HCD 2.0's commit log
  segments, `CommitLog-7-*.log`, the saved caches and, with `--in-place`, the files of HCD 2.0's own tables of `system`
  and `system_schema`, which DSE 5.1 does not have, `peers_v2` and `_paxos_repair_state` among them, not those of
  their snapshots and backups). With `--in-place` it lists every path, as `inputs.to_remove` of the JSON report does;
  without, it lists the first 100 and counts the others, and `inputs.to_remove` lists them all. Remove them before DSE
  5.1 starts.
- **`ROLLBACK_KEEPS`**, info: `kept by the rollback: <list>` (without `--in-place` the snapshot, which the restore
  takes; DSE 5.1's own commit log segments, `CommitLog-6-*.log`, which DSE 5.1 replays, the version-1 hints with their
  companions, the marker, `dse51-resource-index-fill-owed`). Keep them.
- **`INSPECTION_ERROR`**, blocking: `the check of <part> failed: <error>`. Report the error with the output of the
  tool; the node is not ready for its rollback until the check completes.

### 7.5 What the tool does not check on a DSE 5.1 node

| Not checked | Where the runbook covers it |
|---|---|
| The live state: `nodetool status`, `describecluster`, `statusthrift` (not running), streams, hints | Section 3a |
| DSE's Java 8 build: the tool sees only the JDK it runs on | Section 1, "Required DSE release" |
| A compressor DSE 5.1 does not read, other than those `TDE_TABLE` and `UNLOADABLE_CLASS` report (the start refuses it) | Section 1 item 2 |
| JVM options outside `jvm.options` (`cassandra-env.sh`, `JVM_OPTS`, `/etc/default/dse`, ...) | Section 1 item 0 |
| The Thrift clients still connected (`connectedThriftClients`, a JMX gauge) | Section 1 item 3 |
| That DSE 5.1 on Java 8 and HCD 2.0 on its Java negotiate internode and client TLS | "Security first", rule 6 |
| Expiration times past 2038 in the sstables (`nodetool scrub --reinsert-overflowed-ttl` on DSE 5.1) | Section 1 |
| Schema agreement before each node; no DDL, `TRUNCATE` or repair on DSE 5.1 in the mixed phase | Section 1 item 5; P2 |
| Drivers and `cqlsh` on native protocol V4 | Appendix C |
| `-Dcassandra.native_transport_port=` on DSE's command line (a second port when the file also sets `native_transport_port_ssl` to a port other than that value) | Section 1 item 4 |
| In the rollback check and the Paxos rollback: that HCD 2.0 was drained and stopped, DSE 5.1 not started | Section 4 |
