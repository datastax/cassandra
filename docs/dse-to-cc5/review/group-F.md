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

# Group F — authorization data, access controls and non-core DSE features

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P06 — DSE grants in system_auth and DSE index classes (#2741)

**Tier:** 1 — `CassandraAuthorizer` changes how every `system_auth.role_permissions` row is read, in every mode, and
a node outside the mode may fill `resource_role_permissons_index` in the background. **Without DSE:** yes — the parsing
of every row, `REVOKE MODIFY`, the DSE 6.8 SAI class alias and its refusal in `CREATE CUSTOM INDEX`.
**Size:** production +516 / −76 lines (`src/java`, `tools/dsepreflight/src`), tests +1803 / −0; 13 files.
**Base:** P12.

**What it does**
* Every mode: unknown permission names, unknown resource types (`rows/…`, `rpc/…`, `search/…`) and unparseable resource
  names read as no grant, with a WARN once each; on the authorization path, `LIST PERMISSIONS` and the cache warm-up.
* Every mode, data resources: DSE's `UPDATE` + `TRUNCATE` read as `MODIFY`; either alone is dropped (WARN once per role
  and resource); `REVOKE MODIFY` also removes them, with a client warning for a name held alone.
* A row with a null permission set is read as empty (`GRANT`/`REVOKE` no longer fail on it).
* DSE 6 mode, data resources: `GRANT MODIFY` writes the name `MODIFY`; `GRANT ALL` and a creator's permissions keep
  DSE's pair and leave out `UNMASK`/`SELECT_MASKED` with a client warning; a `GRANT` naming those two is refused through
  `DseCompatRefusals.refuse` (counted in `nodetool compatstatus`).
* DSE 6 mode: the reverse index is maintained only while `system_auth` has the table (DSE 6.9's has none).
* Outside the mode, on a `role_permissions` with DSE's `grantables` column: each node fills the reverse index once, on
  a thread of its own; until then a dropped resource finds its roles with `ALLOW FILTERING`.
* `com.datastax.bdp.index.StorageAttachedIndex` is an alias of SAI for a stored index; `CREATE CUSTOM INDEX` naming it
  is refused. Any other `com.datastax.bdp.*` class fails to load like any unknown class (`SecondaryIndexManager` and
  `IndexMetadata.validate` unchanged).

**Look at first**
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java` — `permissions(String, String, Set<String>, boolean)`,
  `mapDseWriteGrants`, `knownResource`: the always-on parser. A clean cluster with a corrupt or foreign name no longer
  fails loudly; is that acceptable? (879b694d346 CASSANDRA-7653 and 89c6addb505 CASSANDRA-16958 assumed every name
  valid.)
* `CassandraAuthorizer.java` — `grant`: `GRANT ALL` is recognised by
  `permissions.equals(resource.applicablePermissions())`, so a `GRANT` naming every permission of the resource is
  treated as `GRANT ALL`; the returned set still comes from the `LOCAL_ONE` read. Check that the "already granted"
  error of e780b5a45b8 CASSANDRA-17333 is unchanged in every case.
* `CassandraAuthorizer.java` — `revoke`: in the mode it always writes the removal of `MODIFY`, `UPDATE`, `TRUNCATE`;
  `removeLookupEntry` also runs when only lone DSE names were held and nothing is left
  (`names.containsAll(storedNames)`).
* `CassandraAuthorizer.java` — the fill: `resourceIndexFillPending` (the `grantables` column and no entry in this
  node's `system."IndexInfo"`, so each node fills the whole index once), `setup` (from `StorageService.doAuthSetup`,
  after the join), `scheduleResourceIndexFill` (executor `ResourceIndexFill`, first try after
  `AuthKeyspace.SUPERUSER_SETUP_DELAY`, skipped while `StorageProxy.isSafeToPerformRead` is false, shut down at its next
  run once `StorageService.isShutdown`), `fillResourceIndex(PageSize)` (returns at once without schema agreement;
  pages of 1,000 at the auth read level, one `INSERT` per row at the auth write level, then
  `SystemKeyspace.setIndexBuilt`). An
  `Exception` is retried every 10 s without limit; an `Error` ends the retries. Is an `IndexInfo` entry for a table that
  is not an index safe?
* `CassandraAuthorizer.java` — `revokeAllOn`, `revokeAllFrom`, `maintainsResourceIndex`: the `ALLOW FILTERING` read at
  the auth read level until this node filled the index, and always in the mode without the table.
* `cql3/statements/schema/CreateIndexStatement.java` — `apply`: the alias refusal comes after the duplicate checks, so
  `IF NOT EXISTS` on an index loaded from DSE stays a no-op (207c80c1fd6 CASSANDRA-13426). `schema/IndexMetadata.java`:
  the alias key uses `toLowerCase()`, as `expandAliases` does (394d4b11686 CASSANDRA-18615).

**Removed in the simplification**
* The refusal text of its own for a missing `com.datastax.bdp.*` index class in `SecondaryIndexManager` — gone: it
  fails with `Unable to find Index class`; a DSE Search index is refused first by P17, and the preflight blocks such
  indexes (`SEARCH_INDEX`, `UNLOADABLE_CLASS`, `PREFLIGHT.md` section 3); `RUNBOOK.md` appendix A.4.
* The `GRANT` refusal text of its own — replaced by the common refusal helper and its counter.
* The long WARN/INFO texts — shortened; `RUNBOOK.md` appendix A.3 and `SECURITY.md` section 2 quote the new ones.

**Tests**
* `CassandraAuthorizerDseRowsTest` (`CQLTester`, 14): `rowsWrittenByDse6865` reads the real DSE 6.8.65
  `role_permissions` sstables (`DseFixtures.schemaDataDirectory()`); the other cases insert DSE-shaped rows by hand. The
  javadoc of `grantAndRevokeModifyInTheMode` still says `GRANT ALL` writes `MODIFY`; the test asserts the pair is kept.
* `CassandraAuthorizerDse6Test` (7): drops the index table to imitate DSE 6.9's `system_auth` and adds `grantables`;
  fill cases (not in the mode, a failed fill stays pending, filtering until filled, every page read, a fill scheduled at
  drain shuts its executor down unfilled) and `GRANT ALL` leaving out `UNMASK`/`SELECT_MASKED`.
* In-JVM `Dse6ResourceIndexFillTest` (3 nodes, RF 3, no node in the mode, `grantables` added by a schema transform):
  a node started alone retries, each node fills on its own thread, a drop finds its grant before and after the fill.
  It extends `TestBaseImpl`, so it runs in the regular in-JVM split.
* `CassandraAuthorizerDseNamesTest` (pure helpers), `Dse6IndexClassesTest` (fabricated class names),
  `IndexMetadataTurkishLocaleTest`; `ResourcesTest` gains one method, no existing assertion changed.
* Not covered: the `Error` path of the fill, a drain during an attempt, a rollback to a real DSE node reading the rows
  written here, a large `role_permissions`, more than one data center.

**Questions**
* `dseLoneWriteGrantName`, `unknownPermissionNames` and `isKnownResourceName` are public and used only by the
  preflight's `SchemaInspector` (P23): could they move to the tool?
* Rule R3: over a lone `UPDATE` or `TRUNCATE`, or a row the `LOCAL_ONE` read saw empty, `GRANT ALL` and a creator's
  permissions write `MODIFY` where DSE writes the pair. Should they write the pair?
* Should one node fill the index for the cluster, and should the retries back off or stop, rather than every node
  retrying every 10 s until it reaches the auth write level?

## P16 — startup check of DSE access controls (#2757)

**Tier:** 2 — a DSE 6 mode-only startup refusal that reads this node's replica of `role_permissions` and the schema
before the join; no wait, no periodic work. **Without DSE:** minor — `CassandraDaemon.setup` calls a check that
returns at once outside the mode.
**Size:** production +182 / −4 lines (`src/java`, `tools/dsepreflight/src`), tests +465 / −2; 8 files.
**Base:** P15.

**What it does**
* New `service/DseAccessControlCheck.verifyAtStartup`, called by `CassandraDaemon.setup` after the commit log replay
  and `preloadPreparedStatements`, before `initServer`; the in-JVM `Instance` calls it at the same point.
* Refuses the start on a non-empty `restricted` set (`RESTRICT`), a `rows/` resource with permissions (row-level
  grant), or a user table with the `DSE_RLACA` extension, in one text through
  `DseCompatRefusals.refuse(what, NOT_ENFORCED, found)` (at most 100 entries, then `and <n> more`).
* `AUTHORIZE FOR` delegations (`grantables`) are logged at WARN and dropped.
* `-Dcassandra.storage_compatibility_mode.ignore_dse_restrictions=true` lets the node start, with a WARN listing what
  is dropped.
* A schema without `system_auth.role_permissions`: WARN, nothing checked.

**Look at first**
* `src/java/org/apache/cassandra/service/DseAccessControlCheck.java` — `scanPermissions`: `executeInternalWithPaging`
  (local replica only, pages of 1,000); the selected columns depend on the table having `restricted`/`grantables`. A
  read error fails the start as it is. The column names and `DSE_RLACA` rest on the patch's description of DSE.
* `DseAccessControlCheck.java` — `verifyAtStartup`: only `Schema.getUserKeyspaces()` are checked for the extension;
  the check fails closed whatever authorizer is configured. Gate: `DseCompat.enabled()`, DSE 6 only.
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: the placement; a refusal exits before the node
  gossips, so a refused node never joined.

**Removed in the simplification**
* The second pass after the join (a `LOCAL_QUORUM` read of the whole table, retried) with
  `dse_restrictions_check_wait_seconds` and `dse_restrictions_local_check_only` — gone: the preflight on every DSE node
  covers the other replicas, with no grant change after it (`RUNBOOK.md` "Security first" rule 4 and section 3b,
  "Starting an upgraded node while other replicas are down"; `PREFLIGHT.md` section 3, Security).
* The periodic recheck every 10 minutes, the `compatstatus` line "DSE access controls ignored" and its MBean attribute
  — gone: the check runs once at startup (`RUNBOOK.md` appendix A.3).
* The tracking and WARN of lone `UPDATE`/`TRUNCATE` grants — the preflight's `LONE_WRITE_GRANT` and P06's WARN at read.
* The INFO on other table extensions and the tenant column in the refusal — gone (`SECURITY.md` section 1).

**Tests**
* `DseAccessControlCheckTest` (`CQLTester`, 9): adds `restricted`/`grantables` with `ALTER TABLE`, writes `DSE_RLACA`
  by hand; one refusal for all controls, a control past the first page, the override, delegations, outside the mode.
* In-JVM `Dse6AccessControlMixedTest` (`DseDialectTestBase`, HCD 1.2 peer): a row-level grant written through the
  peer refuses only when this node's replica holds it. The peer is HCD 1.2, its table has no DSE columns.
* In-JVM `Dse6GuardsTest`: `dseAccessControlsRefuseTheStart`, `tablesRestrictedToRowsRefuseTheStart` are real starts.
* Not covered: a `role_permissions` with `restricted`/`grantables` written by DSE (no DSE fixture used).

**Questions**
* Rule R9 (arguable): a `RESTRICT` held only by other replicas, or made after the preflight, is not seen by any node.
  The class javadoc names the preflight as the cover; is that rule enough without a server-side guard?

## P17 — refusal of non-core DSE features (#2758)

**Tier:** 2 — a DSE 6 mode-only startup refusal once the schema is loaded; its failure mode is a refused start.
**Without DSE:** minor — `CassandraDaemon.setup` calls a check that returns at once outside the mode; an unused reader
of `nodes/peers` workloads is removed from the shared node-files code.
**Size:** production +156 / −48 lines (`src/java`, `tools/dsepreflight/src`), tests +1439 / −27; 14 files.
**Base:** P16.

**What it does**
* New `service/DseNonCoreTraces.verifyAtStartup`, called by `CassandraDaemon.setup` right after
  `Schema.instance.loadFromDisk()`, before the keyspaces of the schema are opened; mirrored in `Instance`.
* Traces: a workload other than `Cassandra` or `Unknown` (or `graph true`) in this node's `nodes/local`; the keyspaces
  `dse_analytics`, `HiveMetaStore`, `dsefs`, `cfs`, `cfs_archive`, `dse_advrep`; a keyspace with `graph_engine`; a
  custom index of a DSE Search class after alias expansion; any materialized view; a `solr.data` directory in a data
  directory.
* One refusal lists them: `DseCompatRefusals.refuse("starting with DSE features", NOT_SUPPORTED, found)`, pointing to
  the preflight report for the remedies. No override.
* Removes `CC4NodesFileReader.readPeerWorkloads` and `Dse6UpgradeNodesPersistence.peerWorkloadsInNodesDirectory`.

**Look at first**
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: the check runs after `CommitLog.start` and
  `SystemKeyspace.persistLocalMetadata`, before the replay: a refused node has already written files, so its remedy is
  a rollback, as the text says.
* `src/java/org/apache/cassandra/service/DseNonCoreTraces.java` — `verifyAtStartup`: `graph_engine` is read from
  `system_schema.keyspaces` with `executeInternal`, the rest from `Schema`. `NON_CORE_KEYSPACES` is case-sensitive and
  misses a renamed DSEFS keyspace (`dse.yaml` relocations are not seen; the preflight reads `dse.yaml`).
* `DseNonCoreTraces.java` — `nonCore`/`isNonCore`: `Unknown` is not a trace. Could DSE record a Search or Analytics node
  of its own as `Unknown`?
* An unloadable index of another class is not a trace: it fails at `Keyspace.open` with the index manager's error,
  unless `cassandra.index.unknown_custom_class.ignore` loads it as a no-op index.

**Removed in the simplification**
* The refusal per feature with a remedy each — one text; the remedies are in `PREFLIGHT.md` section 3 and `RUNBOOK.md`
  appendix A.4.
* The check of the workloads of `nodes/peers`, `ignore_dse_peer_workloads` and the server-side reader — the preflight on
  every DSE node reports its own workload (`NON_CORE_WORKLOAD`, `RUNBOOK.md` section 1 item 1b).
* An unreadable `nodes/local` listed as a trace — gone: the read error fails the start as it is.
* The reflective check of custom index classes — the index manager's error at `Keyspace.open` and the preflight's
  `UNLOADABLE_CLASS` (`RUNBOOK.md` appendix A.4).
* The `compatstatus` line "Non-core DSE traces", its MBean attribute and the INFO of a clean start — gone.
* The DSE Search branch of `SecondaryIndexManager` — gone: the startup check refuses the index first; one arriving later
  by a schema change fails as any unknown class.
* The refusal of its own for materialized views — now one more trace in the same refusal.

**Tests**
* `DseNonCoreTracesTest` (`CQLTester`, 10): real DSE `nodes/` fixtures (`DseFixtures.installNodesDirectory`) with edited
  workloads; keyspaces, `graph_engine`, a hand-built Search `IndexMetadata`, a view, `solr.data`, an unreadable
  `nodes/local`, outside the mode.
* In-JVM `Dse6GuardsTest` (3 new methods): real starts refused on `dse_advrep` and on a Search index row inserted by
  hand in `system_schema.indexes` plus an empty `solr.data`; `noneModeIsUnchanged` restarts a node outside the mode
  with both.
* In-JVM `Dse6ViewRefusalTest`: a view this software created, restarted in `DSE_6_8`; no sstable of the view or its base
  table is opened.
* `DseSchemaLoadTest` (626 lines) and in-JVM `Dse6ModeToUpgradingTest`/`DseModeToUpgradingTestBase` (`DSE_6_9` to
  `UPGRADING` to `NONE`, one node at a time) test code of other patches, not this one.
* `CC4NodesFileReaderDseTest`: the peer-workload cases are removed with the reader.
* Not covered: a Search schema row or `graph_engine` value written by DSE, view rows written by DSE 6.

**Questions**
* Rule R2 (arguable): with `cassandra.index.unknown_custom_class.ignore` set, an index of a class not found runs as a
  no-op index in the mode, a case the preflight blocks (`UNLOADABLE_CLASS`) and the runbook forbids. Refuse it here?
* Should `DseSchemaLoadTest` and the mode-to-`UPGRADING` tests move to the patches whose code they exercise?

## Group notes
* Stack: P06 sits on P12; P16 on P15 and P17 on P16. P13, P14 and P15 lie between P06 and P16.
* P15 changes P06's code: from P15 on, `GRANT` and `REVOKE` are refused in the mode unless `allow_ddl` is set, and the
  `UNMASK`/`SELECT_MASKED` refusal and the forced `MODIFY` of `GRANT MODIFY` leave `CassandraAuthorizer.grant`. Read
  P06's in-mode `grant`/`revoke` with that in mind.
* P06 ignores DSE `RESTRICT` and `rows/` grants in every mode; P16 is the only server-side refusal, in the DSE 6 mode,
  on this node's replica. Once the nodes leave the mode a `RESTRICT` left in `system_auth` is ignored unchecked.
* `CassandraDaemon.setup` runs P17 after the schema load and P16 after the replay, both before the join; `Instance`
  calls them at the same points. P06's fill is scheduled from `doAuthSetup`, outside the mode only.
* P16 and P17 share the overload `DseCompatRefusals.refuse(what, reason, found)` and gate on `DseCompat.enabled()`
  (DSE 6 only); the DSE 5.1 mode is added by later patches. Neither adds an MBean attribute or a `compatstatus` line.
* P06 overlaps the fix `CassandraAuthorizer: GRANT and REVOKE on a role_permissions row without permissions` on main.
* Outside the group: P14 creates the reverse index the fill writes to; the `nodes/` readers come from an earlier patch.
