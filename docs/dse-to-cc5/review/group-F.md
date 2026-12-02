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

**Review state:** changes requested in review; the fixes are in pull request
[#2855](https://github.com/datastax/cassandra/pull/2855). This brief describes the patch with them.

**Tier:** 1 — `CassandraAuthorizer` changes how every `system_auth.role_permissions` row is parsed, in every
`internode_compatibility_mode`; a node outside the mode fills `system_auth.resource_role_permissons_index` on an
executor of its own after its start; the index-class handling touches schema loading and `CREATE INDEX` in every mode.

**Size and shape:** production ~600 added lines in 6 existing files (556 of them in `CassandraAuthorizer.java`); tests
~1,800 added lines (6 new test classes, one of them in-JVM; `ResourcesTest` extended); no new fixtures
(`CassandraAuthorizerDseRowsTest` reads the existing DSE 6.8.65 `system_auth` fixture through
`DseFixtures.schemaDataDirectory()`). Six commits: the original patch and a fix of its texts (DSE's `GRANT MODIFY`
writes the name `MODIFY`, not `UPDATE` + `TRUNCATE`); three commits added in review (DSE index class names handled as
without the mode, except DSE 6.8's SAI alias; `GRANT MODIFY` written as `MODIFY` in the mode, and the list of lone DSE
grants removed with its MBean attributes, `NodeProbe` methods and `compatstatus` line; the fill of the reverse
permissions index); and a follow-up of those (`MODIFY` written in the mode whatever the row read found, no logging on
the read of `GRANT` and `REVOKE`, a paged fill that stops at drain). `MessagingServiceMBean`, `NodeProbe`,
`CompatStatus`, `NoopIndex` and `IndexMetadata.validate` are as before the series. Skim: `Resources.tryFromName` and
the `UntypedResultSet` javadoc.

**Gating:**
* Always on, in every mode:
  * `CassandraAuthorizer.permissions` skips permission names this software does not know (`BACKUP`, `PROXY.LOGIN`,
    `SEARCH.*`, …), logging each once. Before, `Permission.valueOf` threw.
  * On data resources the pair `UPDATE` + `TRUNCATE` is read as `MODIFY`. Either name alone is dropped, with a WARN
    once per role and resource.
  * `knownResource` skips the rows of resource types this software does not have (`rows/…`, `rpc/…`, `search/…`) and
    names it cannot parse. This applies to authorization, to `list` (`LIST PERMISSIONS`) and to the cache bulk loader.
  * A row with a null `permissions` set no longer causes a `NullPointerException` in `GRANT`/`REVOKE`.
  * `REVOKE MODIFY` on a data resource also removes the stored `UPDATE`/`TRUNCATE` names, with a client warning (and
    an INFO line) for a name the role held alone. The read made by `GRANT` and `REVOKE` logs neither the pair nor a
    lone name.
  * The alias `com.datastax.bdp.index.StorageAttachedIndex` resolves to SAI; its key is built with `toLowerCase()`,
    as the lookup in `IndexMetadata.expandAliases` is (added in review).
  * `CREATE CUSTOM INDEX` naming that class, ignoring case, is refused and names `StorageAttachedIndex` instead
    (added in review).
  * A missing `com.datastax.bdp.*` index class gets a dedicated refusal text, unless `INDEX_UNKNOWN_IGNORE` is set
    (then it loads as `NoopIndex`, as before). The start is still refused, as before.
  * `CassandraAuthorizer.setup` and `revokeAllOn` look up whether `role_permissions` has DSE's `grantables` column. A
    cluster that never ran DSE has none: nothing more is read, and nothing is filled.
  * Outside the mode, on a node whose `role_permissions` has the `grantables` column and that has not recorded the
    fill: the fill of the reverse index, and until then a filtered read in `revokeAllOn` (added in review).
* In `DSE_6` mode only:
  * Granting `MODIFY` on a data resource (`GRANT MODIFY`, `GRANT ALL`, a creator's permissions) writes the name
    `MODIFY`, whatever the `LOCAL_ONE` read of the row found (added in review, then the follow-up).
  * `UNMASK`/`SELECT_MASKED` on data resources are refused, or silently left out of `GRANT ALL` with a client warning.
  * `REVOKE MODIFY` on a data resource always removes `MODIFY`, `UPDATE` and `TRUNCATE`.
  * The reverse index is maintained only if the table exists. Without it, `revokeAllOn` finds the roles with
    `ALLOW FILTERING` on `role_permissions`, and `revokeAllFrom` deletes the permissions only.
  * Nothing is filled. With the table present, a drop still filters `role_permissions` while the fill is pending
    (DSE's `grantables` column, no fill recorded).
  * Index classes are handled as without the mode (added in review): an unknown class is refused, no `NoopIndex`.

**Where to look**
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java` — `permissions` / `mapDseWriteGrants`: this is the
  always-on parser of every row. Is "pair = `MODIFY`, lone name = nothing" the right mapping on clusters that never
  ran DSE? Could a row there legitimately hold a name that is now skipped silently instead of failing loudly?
* `CassandraAuthorizer.java` — `knownResource` and its use in `list` and the bulk loader: rows of DSE resource types
  disappear from `LIST PERMISSIONS`, so an operator can no longer see from CQL what DSE left behind. Is that intended?
* `CassandraAuthorizer.java` — `grant`: in the mode the name `MODIFY` is added to the written names whenever `MODIFY`
  is requested on a data resource, while the set returned to the caller (`nonExistingPermissions`) still comes from
  the `LOCAL_ONE` read. Check that the CASSANDRA-17333 "already granted" error is unchanged in every case, and that
  the `UNKNOWN_TO_DSE` refusal, which compares against `resource.applicablePermissions()` to recognise `GRANT ALL`,
  still does.
* `CassandraAuthorizer.java` — `revoke`: in the mode it always writes the removal of `MODIFY`, `UPDATE`, `TRUNCATE`.
  `removeLookupEntry` is now conditional on `names.containsAll(storedNames)` when only DSE names were held. Is the
  reverse-index entry kept exactly while any permission name remains?
* `CassandraAuthorizer.java` — the fill (added in review): `resourceIndexFillPending`, `fillsResourceIndex`,
  `fillResourceIndex`, `scheduleResourceIndexFill`. Points to check:
  * Trigger: DSE's `grantables` column in `role_permissions` (kept by `SchemaTransformations.updateSystemKeyspace`
    at the first start with `NONE`, P14) and no `resource_role_permissons_index` entry in this node's
    `system."IndexInfo"`. The marker is local, so every node fills the whole index once, a replaced node included.
  * Startup ordering: `setup` runs from `StorageService.doAuthSetup`, after the node joined, and schedules the fill
    once per JVM; the first attempt runs after `cassandra.superuser_setup_delay_ms` (10 s), like the default role
    setup of `CassandraRoleManager`.
  * Own executor: a single-thread scheduled executor named `ResourceIndexFill`, not `ScheduledExecutors.optionalTasks`,
    shut down once the fill succeeds or once `StorageService.isShutdown` is true; drain does not shut it down itself.
  * Each attempt: skipped while `StorageProxy.isSafeToPerformRead` is false; returns without waiting while the live
    token owners disagree on the schema (`waitForSchemaAgreement(0, …)`); reads `role, resource` a page of 1,000 rows
    at a time at the auth read consistency level; one prepared `INSERT` per row at the auth write consistency level;
    checks `isShutdown` before each write and before recording; records with `SystemKeyspace.setIndexBuilt`.
  * Retries: a `Throwable` goes to `JVMStabilityInspector.inspectThrowable`, is logged at INFO (DEBUG once
    `isShutdown` is true), and the attempt is scheduled again after the same delay, with no limit.
  * Is a table that is not a secondary index a safe user of `system."IndexInfo"` (no code that lists or clears
    entries of that table by keyspace should touch it)?
* `CassandraAuthorizer.java` — `revokeAllOn`, `revokeAllFrom`, `maintainsResourceIndex`: until this node recorded the
  fill, and in the mode without the table, a dropped resource finds its roles with `ALLOW FILTERING` at the auth read
  consistency level; the index entries are still deleted when the table exists.
* `src/java/org/apache/cassandra/cql3/statements/schema/CreateIndexStatement.java` — `apply`: the refusal of DSE 6.8's
  SAI class name comes after the duplicate-index checks, so `CREATE CUSTOM INDEX IF NOT EXISTS` on an index loaded
  from a DSE schema stays a no-op. This holds for an index of the same name, or one whose class string equals the
  stored one byte for byte (`equalsWithoutName` compares the raw options); a case variant under another name is
  refused. The commit message gives the reason: `IndexAttributes.getOptions` keeps the class name as given, which an
  HCD 1.x peer cannot load.
* `src/java/org/apache/cassandra/schema/IndexMetadata.java` — the static alias block: the key of the DSE alias uses
  `toLowerCase()` in the default locale, as `expandAliases` does for the lookup.
* `src/java/org/apache/cassandra/index/SecondaryIndexManager.java` — `createInstance`: the `com.datastax.bdp.` branch
  comes after the `INDEX_UNKNOWN_IGNORE` branch, so the property still loads such an index as a `NoopIndex`.

**Modified or deleted existing code**
* `CassandraAuthorizer.java` — `getExistingPermissions` replaced by `storedPermissionNames` + `existingPermissions`;
  `Permission.valueOf` replaced by a name lookup that skips unknown names. — History: e780b5a45b8, 2022,
  CASSANDRA-17333 (error out on no-op GRANT/REVOKE) introduced `getExistingPermissions`. The invariant is that
  `grant`/`revoke` return exactly what changed.
* `CassandraAuthorizer.java` — `permissions(Set<String>)` (cache bulk load) and `addPermissionsForRole` / `list`
  loops. — History: 89c6addb505, 2021, CASSANDRA-16958 (prewarm role and permission caches), and 879b694d346, 2015,
  CASSANDRA-7653 (role-based access control). Both assumed that every stored name is a valid `Permission` and every
  resource parses. Unknown rows are now skipped, not fatal.
* `CassandraAuthorizer.java` — `revokeAllFrom` / `revokeAllOn`: the reverse-index reads and deletes are now
  conditional, and `revokeAllOn` reads `role_permissions` with `ALLOW FILTERING` until the fill. — History:
  879b694d346, 2015, CASSANDRA-7653 introduced `resource_role_permissons_index` so that a drop finds its roles without
  a full scan.
* `CassandraAuthorizer.java` — `setup` gains the scheduling of the fill. — History: 879b694d346, 2015, CASSANDRA-7653;
  it only prepared the authorization statement.
* `src/java/org/apache/cassandra/auth/Resources.java` — `fromName` split into `tryFromName` (returns null for an
  unknown type) and `fromName` (still throws). — History: 217721ae95c, 2015, CASSANDRA-8650.
* `IndexMetadata.java` — one alias added next to the SAI ones. — History: 394d4b11686, 2023, CASSANDRA-18615 (index
  implementation selection with `USING`) keyed the SAI aliases and their lookup in lower case.
* `CreateIndexStatement.java` — `apply`: one refusal inserted after the duplicate checks. — History: 207c80c1fd6,
  2016, CASSANDRA-13426 (idempotent DDL statements).
* `SecondaryIndexManager.createInstance` — one branch after the `INDEX_UNKNOWN_IGNORE` one. — History: 11158a02cf3,
  2025, CNDB-15582/CNDB-15362 (remove SASI, `NoopIndex` for unknown custom indexes under `INDEX_UNKNOWN_IGNORE`).
* `src/java/org/apache/cassandra/cql3/UntypedResultSet.java` — `create(SelectStatement, ConsistencyLevel,
  ClientState, QueryPager, PageSize)` loses `@VisibleForTesting`; the fill is its first production caller. — History:
  127cf8ffbff, 2019, CASSANDRA-15009 (in-JVM tooling for testing distributed paging) added it for tests.

**Failure and rollback risks**
* Rollback to DSE: rows written in the mode use names DSE has. `GRANT MODIFY` writes `MODIFY`. Observed on DSE 6.8.65
  and 6.9.26 nodes (outside this repository): DSE's own `GRANT MODIFY` stores `MODIFY`, with a deprecation warning;
  `GRANT ALL` on a table or keyspace and a table creator's permissions store `UPDATE` + `TRUNCATE`, never `MODIFY`; a
  stored `MODIFY`, also one DSE did not write, authorizes `INSERT`, `UPDATE`, `DELETE` and `TRUNCATE`; DSE's
  `REVOKE MODIFY` and `REVOKE ALL PERMISSIONS` both remove it, `REVOKE UPDATE` and `REVOKE TRUNCATE` do not. In the mode
  this software writes `MODIFY` for `GRANT ALL` and a creator's permissions too. `UNMASK`/`SELECT_MASKED` are never
  written on data resources: how DSE reads unknown names is "not known" according to the patch itself.
* After the switch to `NONE`, rows DSE wrote with `UPDATE` + `TRUNCATE` stay and are read as `MODIFY` forever, so the
  mapping can never be removed from the parser.
* The fill: until a node has recorded it, each resource drop on that node runs a range read with `ALLOW FILTERING` on
  `role_permissions` at the auth read consistency level; the same holds for every drop in the mode on a `system_auth`
  without the table. DDL is frozen in the mode unless `allow_ddl` is set, but `DROP ROLE` is not.
* The fill writes one index entry per `role_permissions` row on every node, so the first start with `NONE` costs
  rows × nodes writes at the auth write consistency level. A node that cannot reach that level (a node started alone
  with `system_auth` at RF 3, as the in-JVM test shows) retries every 10 s until it can. The writes are idempotent.
* The fill reads `role_permissions` at the auth read consistency level, before the repair that follows the upgrade.
  A grant only a minority of replicas hold can be missed. On the nodes that miss it, it then survives a drop of its
  resource and applies again to a resource created with the same name. No re-run of the fill is offered.
* A drain while filling stops before the next write and leaves the fill unrecorded; the next start fills again.
* A DSE `RESTRICT` (the `restricted` column) is never read here, so the restricted access opens up. P16 is the guard
  for this case.

**Test integrity**
* Existing tests changed: `ResourcesTest` (one test added, nothing changed). `CompatStatusTest` is no longer touched.
* New tests:
  * `CassandraAuthorizerDseRowsTest` (`CQLTester`) is real for the parsing: it reads the DSE 6.8.65 `role_permissions`
    sstables of the fixture. Its other cases insert DSE-shaped rows by hand with CQL, including `GRANT MODIFY` in the
    mode on a row holding the pair, the name `MODIFY`, a lone `UPDATE` or nothing.
  * `CassandraAuthorizerDse6Test` drops `resource_role_permissons_index` to imitate a DSE 6.9.26 `system_auth`, and
    adds a `grantables` column to imitate DSE's `role_permissions`. Its fill cases: not filled in the mode, a failed
    fill (write consistency level `THREE` on one node) stays pending, filtering until filled, every page read (page
    size 2, at least three range reads), a fill that stops at drain (`setIsShutdownUnsafeForTests`).
  * `Dse6ResourceIndexFillTest` (in-JVM, 3 nodes, `system_auth` at RF 3): `role_permissions` gets the `grantables`
    column by a schema change on node 1; no node runs in the mode. Node 1 started alone fails and retries; each node
    fills on its own thread after the restart; a dropped table finds its grant before and after the fill. It extends
    `TestBaseImpl`, not `DseDialectTestBase`, so it stays in the regular in-JVM split (section 7 of the README).
  * `CassandraAuthorizerDseNamesTest` covers the pure name helpers.
  * `Dse6IndexClassesTest` uses fabricated class names and hand-built `IndexMetadata`; `IndexMetadataTurkishLocaleTest`
    sets a Turkish default locale (`Locale.forLanguageTag`) and asserts it before resolving the alias.
* Not covered by any test in the patch: the once-per-JVM guard of the fill, its `Throwable` path, and the drain check
  just before the fill is recorded (stated in the follow-up commit); rollback to a real DSE node reading the rows this
  software writes (no DSE binary in the tests); the fill on a large `role_permissions` or with more than one data
  center.

**Suggested reviewer questions**
* Should the always-on skipping of unknown permission names and resources be limited to clusters with DSE history
  (for example, a node that has run in `DSE_6` once), so that corruption on a clean cluster still fails loudly?
* Is it acceptable that `LIST PERMISSIONS` hides the `rows/`, `rpc/` and `search/` grants DSE left, while P16 still
  refuses to start because of them?
* Rule R3: observed on DSE 6.8.65 and 6.9.26 nodes, DSE stores `UPDATE` + `TRUNCATE` for `GRANT ALL` and a creator's
  permissions, where this software stores `MODIFY` in the mode. A DSE node authorizes the same accesses for both. Its
  `REVOKE MODIFY` and `REVOKE ALL PERMISSIONS` remove `MODIFY` (`REVOKE MODIFY` only the literal name: the pair
  stays). Its `REVOKE UPDATE` or `REVOKE TRUNCATE` leaves `MODIFY` in place where it would have broken the pair. Is
  that difference acceptable?
* Should one node record the fill for the cluster, rather than every node rewriting every entry at its first start
  with `NONE`?
* Should the fill retry with a backoff or a limit, rather than every 10 s for as long as the write consistency level
  cannot be reached?

## P16 — startup check of DSE access controls (#2757)

**Rebuilt:** after the P06 review: the patch no longer touches `CassandraAuthorizer` and finds the lone DSE write
grants itself, with P06's pure helpers. After the P15 review: its hunks in `DseUpgradeGuards` and `Dse6GuardsTest`
sit on P15's bulk-load refusal (19 refusals counted, from P15); no change of its own.

**Tier:** 1 — two passes are added to the `CassandraDaemon.setup` sequence, and the second one blocks for up to
120 s after the node has joined the ring. A periodic blocking cluster-wide read is also scheduled on the shared
`ScheduledExecutors.optionalTasks` executor. All of it is in `DSE_6` mode only.

**Size and shape:** production ~1,036 lines in the new `Dse6AccessControlCheck.java` plus ~150 lines in 7 existing
files (`CassandraDaemon`, `DseUpgradeGuards`, `CassandraRelevantProperties`, and the
`MessagingServiceMBean`/`NodeProbe`/`CompatStatus` plumbing); test harness ~24 lines in `Instance.java`; tests ~1,760
lines (2 new classes, 5 existing ones extended). `CassandraAuthorizer` is no longer touched: the patch finds the lone
DSE write grants itself, with P06's pure helpers `dseLoneWriteGrantName` and `isKnownResourceName`. Skim: the
`compatstatus` printing.

**Gating:**
* `DseCompat.enabled()` / `DSE_6` mode. With `NONE`, `verifyAtStartup`, `verifyAfterJoin` and `recheck` return at
  once, and `startStatusLog` (which schedules the recheck) is a no-op.
* Three new properties: `dse_restrictions_check_wait_seconds` (120), `dse_restrictions_local_check_only` and
  `ignore_dse_restrictions`.
* Always-on changes for a cluster that never had DSE:
  * `compatstatus` prints "DSE access controls ignored : not checked", and its description names the access
    controls.
  * The MBean attribute `DseAccessControlCheck` is an empty map.
  * The in-JVM `Instance` startup calls both passes; they are no-ops without the mode.

**Where to look**
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: the first pass sits after
  `preloadPreparedStatements` and before `initServer`; the second sits after `doAuthSetup` and
  `AuditLogManager.initialize`, before the client transports. A refusal from the second pass calls `exitOrFail` on a
  node that has already gossiped `NORMAL` and serves internode reads and writes. Is exiting at that point safe (hints,
  in-flight coordinator requests, the peers' view of the node)? Would a pass before the join, reading at `QUORUM`
  through `initServer`, be possible instead?
* `src/java/org/apache/cassandra/service/Dse6AccessControlCheck.java` — `verifyAfterJoin(Function, LongSupplier,
  LongConsumer, long, long)`: retries only `RequestExecutionException`, fails closed on `ReadAbortException` and any
  other `RuntimeException`, and sleeps uninterruptibly. Is the classification right? For example, could an
  `UnavailableException` of a cluster with a DC down be retried for 120 s on every node start?
* `Dse6AccessControlCheck.java` — `scan`: the cluster-wide read is `QueryProcessor.process(query, consistency)`,
  unpaged, over the whole `role_permissions` table. The comment says the table is small. Is that true for the large
  DSE deployments (many roles × resources, plus `rows/` grants)? Is a guardrail abort (failing closed) the intended
  outcome when it is not?
* `Dse6AccessControlCheck.java` — `readRow`: the triggers are a non-empty `restricted` set, a `rows/` resource with
  permissions, and a non-empty `grantables` set (a warning only). The column names `restricted` and `grantables` and
  the `DSE_RLACA` extension key are asserted from the patch's description of DSE. Are they the exact DSE 6.8/6.9 names?
  With `CassandraAuthorizer` configured, a row of a known resource with permissions is also checked for a lone
  `UPDATE` or `TRUNCATE` (`CassandraAuthorizer.dseLoneWriteGrantName`); those are only logged.
* `src/java/org/apache/cassandra/service/DseUpgradeGuards.java` — `schedulePeriodicTasks` / `recheckAccessControls`:
  the recheck runs every 10 minutes on `optionalTasks`, which also runs the size-estimate recorder, the compaction
  submitter backstop and the speculative-retry updater. The javadoc accepts the delay. Is it acceptable?
* `Dse6AccessControlCheck.java` — `recheck`: it logs at ERROR and keeps serving when a DSE node adds a restriction
  during the upgrade. `RESTRICT ROWS` run on DSE is never seen, because the schema is frozen. Is "do not run it" in
  a log line enough of a guard? A complete read logs the lone write grants again only when they differ from those
  reported last (`loneWriteGrantsLogged`).
* `Dse6AccessControlCheck.java` — the static state (`lastCheck`, `firstPassPermissionEntries`, `ignoredEntriesLogged`,
  `loneWriteGrantsLogged`): written by the startup thread and the `optionalTasks` thread without coordination. The
  javadoc accepts that lone grants can be logged twice. Check that no decision depends on that state.

**Modified or deleted existing code**
* `DseUpgradeGuards.startStatusLog` — now also schedules the recheck, on `optionalTasks`. Added by this series (P15).
* `CassandraDaemon.setup` — two inserted blocks; no existing line changed.
* `test/distributed/org/apache/cassandra/distributed/impl/Instance.java` — the startup calls mirror the daemon, but
  the second pass runs before `postStartup`'s auth setup, whereas the daemon runs it after `doAuthSetup`. The
  ordering in the tests therefore differs from production.

**Failure and rollback risks**
* Restart: with `system_auth` at RF = node count, a node restarted while another replica is down waits for
  `dse_restrictions_check_wait_seconds` and then refuses to start. `Dse6GossipTest` and `Dse6ResourceIndexFillTest`
  set `dse_restrictions_local_check_only` to restart their nodes one at a time. A full cold restart where the nodes
  come up one by one has the same exposure, so operators need the property.
* A node refused by the second pass has already joined the ring, run `doAuthSetup` and written local state. The next
  start repeats both passes (the check is idempotent), but the peers see a node flap.
* The check fails closed whatever authorizer is configured, `AllowAllAuthorizer` included.
* `ignore_dse_restrictions` opens up the access that DSE restricted, by design. It is logged at WARN on every start.
* Rollback: nothing is written to `system_auth`. A rollback to DSE is unaffected.

**Test integrity**
* Existing tests changed:
  * `Dse6GossipTest`: a restart test now sets `dse_restrictions_local_check_only`. This relaxes the conditions of an
    existing scenario to keep it passing.
  * `Dse6ResourceIndexFillTest` (P15's restart in the mode): the same property, for the same reason.
  * `Dse6GuardsTest`: the expected scheduling log line is replaced by the new text; a compatstatus assertion is added.
  * `CompatStatusTest`: the expected output order is extended; a test of the line in `DSE_6` mode is added.
  * `Dse6UpgradeGuardsTest`: extended.
* New tests:
  * `Dse6AccessControlMixedTest` is real: in-JVM, an HCD 1.2 peer, the cluster-wide read crosses the legacy codec.
    The peer is HCD 1.2, not DSE, so its table has no `restricted`/`grantables` columns.
  * `Dse6GossipTest.theAccessControlCheckWaitsForTheReplicasOfSystemAuth` is real: in-JVM, retry while a replica is
    down.
  * The `Dse6GuardsTest` refusal cases are real in-JVM starts.
  * `Dse6AccessControlCheckTest` (33 tests) adds the DSE columns with `ALTER TABLE system_auth.role_permissions ADD
    (restricted …, grantables …)`, writes `DSE_RLACA` as a hand-written hex value, and injects the scan, the clock and
    the pause through `verifyAfterJoin(Function, LongSupplier, LongConsumer, …)` stubs.
* Not covered by any test in the patch: a `role_permissions` table with `restricted`/`grantables` written by DSE (no
  DSE fixture is used); the `exitOrFail` path after the join in the real daemon (dtests throw from `Instance`); the
  delay that the recheck causes to other `optionalTasks` work.

**Suggested reviewer questions**
* Should the cluster-wide pass run before the join, so that a refusal never leaves a node that joined and then exited?
* Is `LOCAL_QUORUM`, taken from `auth_read_consistency_level`, enough to see a `RESTRICT` written in another DC under
  `NetworkTopologyStrategy` for `system_auth`?
* Should the default wait, or the use of `local_check_only`, be in the runbook for rolling restarts of small clusters
  (1–2 replicas of `system_auth`)?
* Should the periodic recheck get its own executor rather than `optionalTasks`?
* Rule R1 (arguable): the lone `UPDATE`/`TRUNCATE` grants and the `AUTHORIZE FOR` delegations are collected by every
  scan (`Findings.loneWriteGrants`, `Findings.delegations`) and logged by the second startup pass; the periodic check
  logs the lone grants again when they change (`loneWriteGrantsLogged`). No decision reads either; P06's authorizer
  already logs each lone grant once, and the preflight tool lists them before the upgrade. Can this part go?
* Rule R2 (arguable): the refusals of `RESTRICT`, `rows/` grants and `DSE_RLACA` repeat the preflight findings
  `RESTRICT` and `ROW_LEVEL_ACCESS` (P23). The class javadoc does not say what the preflight run cannot see (changes
  made on DSE after it, a node upgraded without it). Should it, so that the second refusal keeps a stated reason?

## P17 — refusal of non-core DSE features (#2758)

**Rebuilt:** after the P06 review: no no-op index in the mode any more, and a new commit refuses at startup an index
class this software cannot load. After the P15 review: no change of its own.

**Tier:** 2 — a new `DSE_6`-only startup refusal (workloads in DSE's `nodes/*` files, Search indexes, `solr.data`,
Graph, Analytics, DSEFS/CFS and Advanced Replication keyspaces, and custom indexes of a class this software cannot
load). Its failure mode is a refused start; the index hunk adds one mode-only refusal to P06's code.

**Size and shape:** production ~613 lines in the new `Dse6NonCoreTraces.java` plus ~80 lines in 9 existing files
(plumbing, comments and message text); test harness ~11 lines in `Instance.java`; tests ~1,780 lines (2 new classes
plus 3 extended). Two commits; the second adds the refusal of unloadable index classes. Skim: `CC4NodesFileReader` and
`DseNodeWorkloads` (comment-only) and the `compatstatus` printing. `DseSchemaLoadTest` (665 lines) tests the loading of
the DSE schema (`LocalStrategy` keyspaces and system keyspace definitions). No production change in this patch touches
that loading.

**Gating:**
* `DatabaseDescriptor.isDse6CompatibilityMode()`; the override `ignore_dse_peer_workloads` covers `nodes/peers` only.
  `cassandra.index.unknown_custom_class.ignore` exempts an index class that is not found (not one that is found but
  unusable).
* Always-on changes for a cluster that never had DSE:
  * `compatstatus` prints "Non-core DSE traces : not checked", and the MBean attribute `DseNonCoreTraces` is null.
  * The `SecondaryIndexManager.dseOnlyIndexRefusal` text gains a sentence.

**Where to look**
* `src/java/org/apache/cassandra/service/CassandraDaemon.java` — `setup`: the check, the refusal of unloadable index
  classes included, runs right after `Schema.instance.loadFromDisk()` and before `Keyspace.open`: after
  `CommitLog.instance.start()` and `SystemKeyspace.persistLocalMetadata()`, before the commit log replay. P06 now leaves
  `IndexMetadata.validate` as before the series (it throws for any class not found), and no call of `validate` was found
  in `Schema` or `SchemaKeyspace`; the in-JVM test asserts the grouped text. That no other path of the schema load
  validates index classes is not established.
* `src/java/org/apache/cassandra/service/Dse6NonCoreTraces.java` — `addUnloadableIndexTraces` / `indexClassLoad`
  (second commit): a custom index whose class, after alias expansion, is not found (unless the ignore property is
  set), or is found but is not a concrete `Index`, public in its class file, with a public `(ColumnFamilyStore,
  IndexMetadata)` constructor, is refused. The classes are loaded without initialization, so one whose static
  initializer fails is not seen. This reimplements what `SecondaryIndexManager.createInstance` and
  `FBUtilities.classForName` do; can the two drift (class loader, trusted implementations)?
* `Dse6NonCoreTraces.java` — `addWorkloadTraces` / `nonCore`: `Unknown` is not treated as a trace, so that an entry
  for a peer already upgraded does not block the next node. Could a Search or Analytics peer ever be recorded as
  `Unknown` by DSE?
* `Dse6NonCoreTraces.java` — `NON_CORE_KEYSPACES` and the list of keyspaces that are not traces (`solr_admin`,
  `dse_system`, …): the classification rests on the DSE 6.9.26 schema fixture. Is it the same on DSE 6.8 and on
  clusters with a renamed DSEFS keyspace, which the javadoc says is not detected?
* `Dse6NonCoreTraces.java` — `verifyAtStartup`: `keyspacesWithGraphEngine` reads `system_schema.keyspaces` with
  `executeInternal` directly, not through `Schema`. Is that correct before `Keyspace.open` of `system_schema`?
* `src/java/org/apache/cassandra/index/SecondaryIndexManager.java` — `createInstance`: in the mode a DSE Search class
  is refused before the `INDEX_UNKNOWN_IGNORE` branch, so the property no longer rescues it. Per its javadoc, only an
  index that gets past the startup check (a schema change received from a peer) reaches it.

**Modified or deleted existing code**
* `SecondaryIndexManager.createInstance` and the `dseOnlyIndexRefusal` text. Added by this series (P06). The
  `INDEX_UNKNOWN_IGNORE` branch, 11158a02cf3, 2025, CNDB-15582, now comes second in the mode. `IndexMetadata` and
  `NoopIndex` are no longer touched.
* `CC4NodesFileReader` and `DseNodeWorkloads` comments. Added by this series (an earlier `HCD-608` patch).
* `CassandraDaemon.setup` — an inserted block; no existing line changed.

**Failure and rollback risks**
* The refusal comes after the schema load, when the node has already written its first files (imported node
  metadata, the local metadata of `system.local`, new commit log segments). The javadoc names a rollback as the way
  back to DSE, so the remedy for a refused node is the rollback of that node, not just a DSE restart. The same holds
  for an index of a class this software cannot load (second commit).
* `nodes/peers` entries can be stale and this software never rewrites the file. The override is the only way out
  and stays needed until the flag is dropped (per the refusal text).
* `dse.yaml` relocations (the DSEFS keyspace name, `solr_data_dir`, the Advanced Replication directory) are not seen.
  The patch states this as a known gap.
* With `cassandra.index.unknown_custom_class.ignore` set, an index of a class not found passes the check and loads as
  a `NoopIndex` in the mode, which ignores writes; that index is not refused at any point of the upgrade.

**Test integrity**
* Existing tests changed:
  * `Dse6IndexClassesTest`: the expected messages are updated to the new texts; a DSE class that is not a Search one
    and a test that refuses every DSE Search class in the mode whatever the properties are added.
  * `CompatStatusTest`: the expected output order is extended with the new line.
  * `Dse6GuardsTest`: new tests only; the class comment is reworded. No assertion was weakened.
* New tests:
  * `Dse6NonCoreTracesTest` (`CQLTester`, 20 tests) installs the real DSE `nodes/` fixtures
    (`DseFixtures.installNodesDirectory`) and edits their workload fields. Its index-class cases use SASI, fabricated
    classes (not an index, an interface, an abstract index, a package-private class, a protected nested class
    (loadable), no constructor), the DSE SAI alias and the ignore property; a class found whose dependency is missing is
    not tested (per the commit message).
  * The `Dse6GuardsTest` cases are real in-JVM starts. The Search index row is inserted by hand into
    `system_schema.indexes`, and `solr.data` is an empty directory. The unloadable index class has no in-JVM case.
  * `noneModeIsUnchanged` checks that `NONE` ignores the traces.
  * `DseSchemaLoadTest` parses the DSE 6.9.26 `describe-schema.txt` fixture into `system_schema` rows.
* Not covered by any test in the patch: a real DSE Search schema row (with options beyond `class_name`/`target`), a
  `graph_engine` value written by DSE, and DSE 6.8 node files with non-core workloads, if the fixtures lack them (not
  established).

**Suggested reviewer questions**
* Is excluding `Unknown` safe, or should an `Unknown` entry in `nodes/local` (this node's own record) count as a trace?
* Should `DseSchemaLoadTest` move to the patch whose production code it exercises?
* Should `indexClassLoad` call the loading code of `SecondaryIndexManager` rather than restate its rules?
* Rule R2 (arguable): the check exempts an index class that is not found when
  `cassandra.index.unknown_custom_class.ignore` is set, so such an index runs as a `NoopIndex` in the mode, a case the
  preflight tool blocks (`UNLOADABLE_CLASS`). P06 keeps the property's behaviour in every mode; should the mode refuse
  it all the same?
* Rule R2 (arguable): the DSE Search branch of `SecondaryIndexManager.createInstance` refuses again what the startup
  check refuses, for a schema change received from a peer. With the schema exchange with DSE peers closed (P14) and
  DDL frozen (P15), is that path reachable?
* Rule R1 (arguable): on a running node the MBean attribute `DseNonCoreTraces` and the `compatstatus` line
  "Non-core DSE traces" can only say "none" or list the `nodes/peers` entries the override ignored, since any other
  trace refuses the start, which the start's INFO line already records. The operator documents (P39) quote the line as
  a check; is a reporting surface worth keeping for that?

## Group notes
* Order: P16 uses P06's pure helpers `CassandraAuthorizer.dseLoneWriteGrantName` and `isKnownResourceName`; P06 no
  longer keeps a list of lone DSE grants for it. P17 adds a mode-only DSE Search refusal to P06's
  `SecondaryIndexManager.createInstance` branch; P06 left `IndexMetadata.validate` and `NoopIndex` as before the
  series, so P17 does not touch them.
* P06 makes the authorizer ignore DSE `RESTRICT` and `rows/` grants silently, in every mode. P16 is the only guard
  that turns this into a refusal, and only in `DSE_6` mode. After the switch to `NONE`, a `RESTRICT` left in
  `system_auth` is ignored without any check.
* `CassandraDaemon.setup` now runs three new DSE checks at three points: P17 after the schema load, the first P16
  pass before `initServer`, and the second P16 pass after the join. `Instance.java` mirrors them, with the second P16
  pass ordered differently from production. P06's index fill is scheduled from `doAuthSetup` and runs only outside
  the mode, so it never overlaps these checks on one start.
* P16 and P17 extend `MessagingServiceMBean`/`NodeProbe`/`CompatStatus` with one attribute each, read through the
  existing `CompatStatus.ifReported` fallback for an older server. P06 no longer extends them.
* Dependencies outside the group: `DseUpgradeGuards.startStatusLog` and the schema freeze (P15);
  `Dse6UpgradeNodesPersistence` and the `nodes/` readers (an earlier `HCD-608` patch); the HCD 1.2 mixed-cluster
  harness used by `Dse6AccessControlMixedTest`; the deferred `system_auth` tables of P14, which create the reverse
  index the P06 fill writes to.
