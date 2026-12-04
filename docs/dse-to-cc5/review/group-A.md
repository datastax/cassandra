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

# Group A — startup, schema exchange and operational guards

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P14 — schema exchange and system keyspace definitions (#2752)

**Review state:** approved in review on 2026-12-01. The branch differs from the approved commit in three ways: a
second commit renames `AuthConfig.refuseWhatNeedsTablesDseLacks` to `validateAgainstDseSystemAuth`, as asked in that
review (method, javadoc link, caller and test; no other change); the javadoc of
`CassandraAuthorizer.maintainsResourceIndex` no longer describes a manual rebuild of the reverse index, but points to
the fill P06 now does; and one test, `CassandraAuthorizerDse6Test.indexOfDseSystemAuthIsFilledWithoutTheMode`, is
adapted to that fill.

**Rebuilt:** after the P09 review: the refusals of `AuthConfig` start with "storage_compatibility_mode <mode> refused",
the log and refusal texts say "the DSE 6 compatibility mode" and "the first start with storage_compatibility_mode HCD_1
(or a later mode)", the CIDR and mutual TLS refusals say `DSE_6_8` and `DSE_6_9` stay before 5.0 like `HCD_1`, the INFO
line of the kept definitions starts with "storage_compatibility_mode <mode>:", and the in-JVM test restarts the node
with `storage_compatibility_mode: HCD_1`; no change in behaviour. After the end of the upgrade moved to `UPGRADING`: one
more commit: `DseSystemKeyspaces.deferred` and its javadoc, and the INFO of `StorageService.setUpSystemKeyspace`, say
the additions are made "at the first start with storage_compatibility_mode UPGRADING (or a later mode), among them: …"
(the CIDR and identity tables are created only outside the 4.x storage modes, so at that start too); five unit tests
follow and in-JVM `Dse6SystemKeyspacesTest` ends in `UPGRADING`. No logic change. After materialized views were dropped
from the upgrade (P07, P20 and P26 removed): rebased on P13, which now sits on P06; no change of its own.

**Tier:** 1 — changes the schema exchange verbs (pull answers and push handling) and how the replicated system
keyspaces' schema is set up at startup, the persistent schema state that a rollback to DSE must find unchanged.

**Size and shape:** 8 production files (~370 added, ~12 removed), 9 test files (~1070 added), no fixtures. The new
`DseSystemKeyspaces` is mostly javadoc plus one diff helper. `CassandraAuthorizer` changes only in javadoc and can be
skimmed; `CassandraAuthorizerDse6Test` changes in its class javadoc and one test (see "Test integrity"). The weight is
in `DefaultSchemaUpdateHandler`, `MigrationCoordinator` and `StorageService.setUpSystemKeyspace`.

**Gating:** every change is behind `DseCompat.enabled()` / `DatabaseDescriptor.isDse6CompatibilityMode()`
(`storage_compatibility_mode` `DSE_6_8` or `DSE_6_9`). For a cluster that never had DSE, nothing changes. Pulls are
still answered with the schema and pushes applied. `setUpDistributedSystemKeyspaces` still calls `updateSystemKeyspace`
for all three keyspaces, through the new `setUpSystemKeyspace` wrapper. The auth check, denylist and trace rows are
unchanged. The only always-on edits are that indirection and an extra `DseCompat.enabled()` term in the hot-path checks
of `PartitionDenylist.isKeyPermitted` and `getDeniedKeysInRangeCount`.

**Where to look**
* `src/java/org/apache/cassandra/schema/DefaultSchemaUpdateHandler.java` — `schemaMutationsForPull` and the
  `SchemaPullVerbHandler` lambda. In the mode, a peer that `exchangesSchemaWith` rejects gets `Collections.emptyList()`
  if it is DSE (`DseDialectVersions.isPre40` or `DsePeers.isDse`). Any other such peer gets
  `msg.failureResponse(RequestFailureReason.UNKNOWN)`. Questions: is the failure branch reachable for a node of this
  software whose version is not yet recorded, and does the requester's retry from another node really converge? The
  javadoc says an empty answer is taken as the schema and not pulled again.
* `src/java/org/apache/cassandra/schema/MigrationCoordinator.java` — `exchangesSchemaWith` delegates to
  `shouldPushSchemaTo` (`versions.getRaw(endpoint) == MessagingService.current_version`). Two upgraded nodes in the
  mode exchange schema only once a handshake has recorded `current_version` for each other. `StorageService` (gossip
  patch) keeps a negotiated version above the gossiped `NET_VERSION` 12. Confirm that no window leaves two upgraded
  nodes permanently refusing each other's pulls and pushes.
* `src/java/org/apache/cassandra/schema/DefaultSchemaUpdateHandler.java` — the `SchemaPushVerbHandler` lambda drops
  pushes, before taking the handler lock, from any peer `exchangesSchemaWith` rejects, including a node of this
  software whose version is unknown at that moment. The javadoc says the later pull catches up. Check that the gossiped
  schema version always triggers that pull.
* `src/java/org/apache/cassandra/service/StorageService.java` — `setUpSystemKeyspace`. In the mode, a keyspace that
  exists keeps its loaded definition (returns before `Schema.instance.transform`). A missing keyspace is still created
  with this software's definition. Question: can a node in the mode ever lack these keyspaces, and if so, can its
  definition reach DSE through an upgraded peer that pulled it? P15 refuses bootstrap in the mode, which closes this.
* `src/java/org/apache/cassandra/auth/AuthConfig.java` — `checkDse6CompatibilityMode` / `validateAgainstDseSystemAuth`
  refuses `CassandraNetworkAuthorizer`, `CassandraCIDRAuthorizer` and both mutual TLS authenticators at startup. Is
  the list complete for every `system_auth` table in `DseSystemKeyspaces.deferredAdditions`, for example a custom role
  manager or other `IAuthorizer` implementations that read new tables?
* `src/java/org/apache/cassandra/schema/PartitionDenylist.java` — `refuseInDse6` throws `IllegalStateException` from
  `load`, `addKeyToDenylist` and `removeKeyFromDenylist`. `initialLoad` returns before `loadAttempts++`. Check what the
  JMX callers (`StorageProxy`) surface to nodetool.
* `src/java/org/apache/cassandra/tracing/TraceKeyspace.java` — `writesPortColumns` adds `!DseCompat.enabled()` to the
  existing mixed-version rule.

**Modified or deleted existing code**
* `src/java/org/apache/cassandra/schema/DefaultSchemaUpdateHandler.java` — constructor: the pull handler may now send a
  failure or an empty answer, and the push handler may return early. History: 2b2c6decfaf, 2021, CASSANDRA-17044 (schema
  management made pluggable). The original invariant is that every pull is answered with the full schema and every push
  is applied. In the mode it no longer holds for peers that are not at `current_version`.
* `src/java/org/apache/cassandra/service/StorageService.java` — `setUpDistributedSystemKeyspaces` and the auth step of
  `setUpAuth` (`setUpSchema`) now go through `setUpSystemKeyspace`. History: 24915cd48e9, 2015, CASSANDRA-8853 (system
  keyspaces created by fixed-timestamp mutations so that every node converges on the same schema). In the mode,
  convergence relies on every upgraded node having loaded the same DSE definition.
* `src/java/org/apache/cassandra/tracing/TraceKeyspace.java` — `makeStartSessionMutation`, `makeEventMutation`.
  History: 9b1f3796a65, 2019, CASSANDRA-15385 (port columns left out while 3.x nodes may be present, so trace mutations
  do not break mixed-mode connections). Renamed in 475c0035e6e, 2024, CASSANDRA-18999.
* `src/java/org/apache/cassandra/schema/PartitionDenylist.java` — `initialLoad`, `isKeyPermitted`,
  `getDeniedKeysInRangeCount`. History: ab920c30310, 2021, CASSANDRA-12106 (the denylist). In the mode, denylisted keys
  are permitted.
* `src/java/org/apache/cassandra/auth/AuthConfig.java` — `applyAuth` gains one call. History: 933137fb14d, 2023,
  CASSANDRA-18592 (CIDR authorizer wiring next to the insertion point).
* `src/java/org/apache/cassandra/auth/CassandraAuthorizer.java` — javadoc of `maintainsResourceIndex` only: in the mode
  `system_auth` keeps DSE's definition, and an index created at the first start outside the mode holds no earlier grant
  until it is filled. The method and the fill were added by an earlier patch of this series (P06).

**Failure and rollback risks**
* Rollback: the patch's purpose is to keep DSE's `system_auth` / `system_distributed` / `system_traces` definitions
  intact while in the mode. The patch states that, with DSE 6.8.65, DSE merged pulled tables into its schema and kept
  them after rollback. Once a node has started outside the mode, the deferred tables are created and the javadoc offers
  no rollback path.
* Table options: the `DseSystemKeyspaces` javadoc says this software's table options take effect at the first start
  outside the mode only where their fixed timestamp is newer than DSE's. Not established whether any option stays at
  DSE's value for good.
* Resource index: the `resource_role_permissons_index` created at the first start outside the mode holds none of the
  earlier grants until each node has filled it (P06). Until then, a drop on that node finds its roles by a filtered read
  of `role_permissions`. The fill is triggered by DSE's `grantables` column, which the update of `system_auth` at that
  start keeps (asserted by P15's version of `CassandraAuthorizerDse6Test`).
* Log volume: in a mixed cluster DSE keeps pulling a schema whose version differs from its own. Every such pull is
  answered with nothing and counted. Logging is limited to once per ten minutes, but the DSE-side cost of an endless
  pull loop is not established from this repository.
* Before P15 lands (see Group notes), a node in the mode can still bootstrap with fresh system keyspaces, and DDL is not
  frozen.

**Test integrity**
* Existing tests changed: `CassandraAuthorizerDse6Test` (added by this series): the class javadoc, and the fill test,
  which now switches the mode off before setting up the replicated system keyspaces, since the mode keeps DSE's
  definition and the index table is added at the first start outside the mode; the same assertions, in a new order. No
  assertion changed in `MigrationCoordinatorTest` or `PartitionDenylistTest`; new tests only.
* New tests: `Dse6SystemKeyspacesTest` (in-JVM). Real nodes, but the "DSE" side is an HCD 1.2 node that sends a pull and
  a push at the DSE dialect by hand, because the harness runs without gossip. It also covers the first restart outside
  the mode (`HCD_1`) and the deferred table appearing. `Dse6SchemaExchangeTest` is a CQLTester-level test of the
  handler's branch selection. `MigrationCoordinatorTest.schemaExchangedOnlyWithPeersAtThisVersion` and
  `noSchemaPushToDsePeersInEitherMode` use the existing mocked wrapper. `DseSystemKeyspacesTest`,
  `StorageServiceDse6SystemKeyspacesTest`, `AuthConfigDse6Test`, `PartitionDenylistTest.testDenylistOffInDse6Mode` and
  `TraceKeyspaceDse6Test` are unit-level.
* Not covered by any test in the patch:
  * Schema propagation between two upgraded nodes in the mode (the in-JVM test upgrades one of two nodes).
  * A real DSE node's reaction to empty pull answers.
  * The failure answer reaching a real requester and its retry.

**Suggested reviewer questions**
* Between two upgraded nodes in the mode, is `versions.getRaw == current_version` guaranteed after the handshake, even
  when the gossiped `NET_VERSION` 12 arrives first? If not, schema pushes are silently dropped between them.
* Does the requester's `MigrationCoordinator` treat `failureResponse(UNKNOWN)` as "retry later or elsewhere" in this
  fork, as the javadoc claims, and with bounded retries?
* Is every reader of a deferred table or column handled? The list in the `DseSystemKeyspaces` javadoc covers auth, the
  denylist, the trace ports and repair history. Other features writing to `system_distributed` are not listed; the
  build status of materialized views cannot be written in the mode, since P15 and P17 refuse views there.
* Should `setUpSystemKeyspace` refuse instead of create when a replicated keyspace is missing in the mode, rather than
  rely on P15's bootstrap refusal?

## P15 — operational guards and the schema freeze (#2755)

**Review state:** changes requested in review (2026-12-02); the fixes are one more commit, and this brief describes the
patch with them: an incoming bulk load is refused during the upgrade, the lost-node silence and its property are gone,
a node without the mode refuses the removals, and `MessagingService` is no longer touched.

**Rebuilt:** after the P06 review: two test commits added for P06's fill. After the P09 review: the refusals and the
status line name the storage mode ("is refused while the DSE 6 upgrade is in progress (storage_compatibility_mode:
<mode>...)"), the properties are `cassandra.storage_compatibility_mode.allow_ddl` and `.ignore_dse_peers`, the remedies
say "switch to storage_compatibility_mode HCD_1", and the in-JVM tests start their nodes with
`storage_compatibility_mode: DSE_6_8` and no SAI version property; no change in behaviour. After the end of the upgrade
moved to `UPGRADING`: one more commit: the remedy of the guards, the frozen schema, the repair refusal and the 10-minute
status WARN of `DseUpgradeGuards` say "switch to storage_compatibility_mode UPGRADING"; `Dse6UpgradeGuardsTest`,
`StreamDeserializingTaskBulkLoadTest`, in-JVM `Dse6GuardsTest`, `Dse6LostDseNodeTest` (the node without the mode in
`UPGRADING`) and `Dse6ResourceIndexFillTest` (its restart outside the mode in `UPGRADING`) follow. No logic change.
After materialized views were dropped from the upgrade (P07, P20 and P26 removed): one more commit:
`CreateViewStatement.apply` refuses `CREATE MATERIALIZED VIEW` in the mode, with or without `allow_ddl`
(`DseUpgradeGuards.refuseMaterializedView`, counted as a schema change), and `Dse6SchemaFreezeTest` follows; the
javadoc edit of `DseViewHiddenColumnCatalog` and the edits of three view tests went with P07.

**Tier:** 1 — adds checks to existing lifecycle and topology entry points that run on every cluster: startup join,
shadow rounds, removenode, assassinate, repair, sstable rewrites, import and the start of an incoming bulk load
(`StreamDeserializingTask`). It also adds a schema-freeze test to every DDL in `AlterSchemaStatement.execute` (the
refusing wrapper applies only in the DSE 6 mode without `cassandra.storage_compatibility_mode.allow_ddl`), a refusal of
`CREATE MATERIALIZED VIEW` in the mode, and a refusal inside the repair `PrepareMessage` serializer.

**Size and shape:** 21 production files (~940 added, ~57 removed), of which the new `DseUpgradeGuards` is ~620. 19 test
files (~2850 added), including `Dse6UpgradeGuardsTest` (~1130), the new `StreamDeserializingTaskBulkLoadTest` (~165),
three in-JVM classes and an in-JVM test added to P06's `Dse6ResourceIndexFillTest` (~235). No fixtures. Seven commits:
the guards, a follow-up on lost nodes, two test commits added with P06's review fixes (DSE's `grantables` column kept
at the first start outside the mode; the in-JVM sequence of an upgrade before the fill), the fixes of the P15 review,
the switch to `UPGRADING` in the texts, and the refusal of materialized views. Its one javadoc edit of
`CassandraAuthorizer.grant` (a creator's permissions are written in the mode only with `allow_ddl`) now applies to
P06's rewritten javadoc. Javadoc-only production edits can be skimmed: `CassandraAuthorizer`, `DatabaseDescriptor`,
`InternodeCompatibilityMode`, `DseCompatRefusals`, `DsePeers` (except `presumedSnapshot`), `DseSystemKeyspaces`,
`MigrationCoordinator`, the `DefaultSchemaUpdateHandler` log texts and `CassandraRelevantProperties` (the javadoc of
`allow_ddl`).

**Gating:** the upgrade counts as in progress while `DseUpgradeGuards.upgradeInProgress()` is true: in the DSE 6 mode,
or while `pre40Peers()` is not empty. `pre40Peers()` lists any entry of `MessagingService.versions` whose value maps
below `VERSION_40` through `DseCompat.messagingVersionFromGossip` (11 or less, or 256 and up). The schema freeze, the
status line and the `PrepareMessage` refusal apply only in the DSE 6 mode, and so does the removal of a lost node:
without the mode `removenode`, its force and `assassinate` are refused while the upgrade is in progress, whatever the
node removed. `CreateViewStatement.apply` calls `DseUpgradeGuards.refuseMaterializedView` only when
`DseCompat.enabled()` (the DSE 6 mode here, the DSE 5.1 mode too from P31), whatever `allow_ddl` says. Always-on changes
for a cluster that never had DSE:
* `refuseJoinWithDsePeersInGossip` runs in every mode, in `prepareForReplacement` and in `checkForEndpointCollision`
  (when bootstrap is not complete). It refuses on any shadow-round `NET_VERSION` that maps below 4.0.
* Each guarded operation calls `upgradeInProgress()`. Without the mode that reads a snapshot of the version map,
  except in a tool or a client (`DatabaseDescriptor.isClientOrToolInitialized()`), where `pre40Peers()` is empty in
  every mode; in a daemon-initialised process the read creates the messaging service if it does not exist yet. The
  guarded operations are decommission, move, rebuild, repair, removenode (also forced), assassinate, `resumeBootstrap`,
  `joinRing` without a completed bootstrap, upgradesstables, recompress_sstables, both `loadNewSSTables`,
  `SSTableImporter.importNewSSTables`, an incoming bulk load, resetlocalschema and `StorageProxy.setPaxosVariant`.
* `StreamDeserializingTask.run`: when a channel without a session receives a `StreamInitMessage` of `BULK_LOAD` (the
  operation of `sstableloader`), `refusedBulkLoad` calls `upgradeInProgress()`; refused, the node logs a WARN, sends
  `SESSION_FAILED`, creates no session and closes the channel. Inert while the test is false.
* `prepareToJoin` checks `upgradeInProgress()` before `MessagingService.listen()`.
* `DsePeersRecord.persistAtDrain()` in `drain`, a no-op without the mode.
* `AlterSchemaStatement.execute` evaluates `schemaChangesFrozen()` on every DDL.

**Where to look**
* `src/java/org/apache/cassandra/service/DseUpgradeGuards.java` — `upgradeInProgress` / `pre40Peers`. This is the gate
  of every always-on guard: without the mode it is true when a peer is recorded in `versions` at 11 or less, or 256 or
  more. On a supported cluster that never ran DSE no such value is recorded: nodes of this software gossip 110 (12 in
  the mode), HCD 1.x nodes gossip 100 to 102, the seeding from a stored DSE 6 release runs only in the mode, a peer
  known only from a handshake is recorded at 12 to 255, and a peer this node has neither gossiped with nor connected to
  has no entry. The `VERSION_30` "DSE <-> CC migration" branch of `DataLimits` is a payload layout and records nothing.
  The exception is a node of either line started with the deprecated `ds.current_messaging_version` property at 10 or
  11, learnt through gossip. Question: confirm the ungated form is wanted (the class javadoc: a node without the mode
  learns DSE's `NET_VERSION` through gossip; a new node is checked by its shadow round).
* `src/java/org/apache/cassandra/service/StorageService.java` — `prepareToJoin`, `prepareForReplacement`,
  `checkForEndpointCollision`, `joinRing`. These are the startup refusals. A former DSE node must have bootstrap state
  `COMPLETED` (imported by P04, #2739). Check that no legitimate restart of an upgraded node reaches
  `refuseAtStartupWhileUpgrading`, for example after a failed import or with `join_ring: false`.
* `src/java/org/apache/cassandra/cql3/statements/schema/AlterSchemaStatement.java` — `FrozenSchemaStatement.apply`
  applies the statement and then refuses if `Keyspaces.diff` is not empty. Questions:
  * The wrapper is not a `CQLStatement`, so `SchemaAnnouncementEvent` loses `statement` for a no-op DDL. Does that
    matter?
  * Paths that change the schema without `AlterSchemaStatement` are not frozen (for example `CQLSSTableWriter`,
    `SchemaTransformations` users). Is that intended?
* `src/java/org/apache/cassandra/cql3/statements/schema/CreateViewStatement.java` — `apply`, and
  `DseUpgradeGuards.refuseMaterializedView`: in the mode the statement is refused once the keyspace, the base table and
  the name are checked and before the base table's own checks, so an `IF NOT EXISTS` of an existing view returns the
  schema unchanged, and a statement that fails earlier (views disabled, missing base table) keeps its own error. Under
  the freeze the wrapper applies the statement, so the view refusal comes instead of the freeze text. The refusal is
  counted under `schema change` in `apply`, a transformation the update handler may apply more than once.
* `src/java/org/apache/cassandra/service/DseUpgradeGuards.java` — `lostNodeKind`, `isLostNode`, `liveDsePeers`,
  `refuseRemoveNodeWhileUpgrading`, `refuseAssassinateWhileUpgrading`, `refuseForcedRemovalWhileUpgrading`,
  `refuseRemovalWithoutTheMode`. "Lost" means not alive to this node and of a known kind: a pre-4.0 `NET_VERSION` in
  gossip or a pre-4.0 recorded version (a DSE 6 node), or a `NET_VERSION` of 4.0 or later (a node of this software);
  there is no time condition. What stands between an operator's mistake and the removal of a node that is only
  restarting is the stock checks (`removenode` refuses a node alive to the coordinator; `assassinate` fails when the
  generation or the heartbeat changes during the ring delay) and the WARN, which says the guard cannot tell a node lost
  for good from one down for a while. Without the mode the three removals are refused while the upgrade is in
  progress, before the lost-node test: such a node never completes an echo with a DSE 6 node.
* `src/java/org/apache/cassandra/service/StorageService.java` — `removeNode` calls the guard before the existing
  `endpoint == null` check. `forceRemoveCompletion` checks `getTokenMetadata().getLeavingEndpoints()`. Confirm that the
  leaving set is exactly the nodes being removed by force.
* `src/java/org/apache/cassandra/service/DsePeersRecord.java` — `persistAtDrain`, `CHANGED`. It waits up to 10 s for
  `lastPersist`, then calls `persist()` synchronously on the drain thread, restoring the interrupt afterwards. It is
  called in `drain` right after the messaging shutdown, before the flushes. Check the ordering against
  `ScheduledExecutors.nonPeriodicTasks` shutdown, and that `persist()` (which swallows `IOException`/`FSError`) cannot
  block drain.
* `src/java/org/apache/cassandra/streaming/StreamDeserializingTask.java` — `refusedBulkLoad`: the `SESSION_FAILED`
  reply is sent and awaited (`awaitUninterruptibly`) on the deserializing thread, a send failure is logged at DEBUG,
  and `run` returns, so its `finally` closes the channel. The refusal is counted under "bulk load" once per stream
  session, so a load with several connections per host is counted and logged several times. The initiator sees the
  session failed ("Stream failed"), not the reason, which is in the receiver's WARN.
* `src/java/org/apache/cassandra/repair/messages/PrepareMessage.java` — `refuseDsePeer` runs in `serialize`,
  `deserialize` and `serializedSize`, gated by `DseCompat.enabled()` and `version < VERSION_40`. It throws
  `UnsupportedOperationException` from a serializer. What does the messaging layer do with that on the inbound side:
  close the connection, or drop the message?
* `src/java/org/apache/cassandra/service/StorageProxy.java` — `setPaxosVariant`. In the DSE 6 mode it refuses anything
  but `isDse6PaxosVariant`. Without the mode it refuses v2 variants while DSE peers are seen. The
  `Paxos.setPaxosVariant` check is kept.

**Modified or deleted existing code**
* `src/java/org/apache/cassandra/service/StorageService.java` — `checkForEndpointCollision`. History: 28ccf3fe398,
  2017, CASSANDRA-13851 (shadow round with the known peers, so startup does not fail when peers are not live). The new
  call runs on the states of that round and is skipped with `allow_unsafe_join` like the rest.
* `src/java/org/apache/cassandra/service/StorageService.java` — `prepareForReplacement`, after `doShadowRound()`.
  History: 351d43ef120, 2013, CASSANDRA-5916 (node replacement reworked around the shadow round).
* `src/java/org/apache/cassandra/service/StorageService.java` — `resumeBootstrap`. History: e5b5a91fb61, 2015,
  CASSANDRA-8942. The guard runs before the `isBootstrapMode` check, so it refuses even when there is nothing to resume.
* `src/java/org/apache/cassandra/service/StorageService.java` — `upgradeSSTables` / `recompressSSTables` now throw
  `IOException` when refused. The javadoc of `refuseSSTableRewriteWhileUpgrading` says nodetool swallows a
  `RuntimeException` (CASSANDRA-18635). Not established from the code that nodetool shows the `IOException`.
* `src/java/org/apache/cassandra/service/StorageService.java` — `drain`, after the messaging shutdown. History:
  7ca997ba351, 2020, CASSANDRA-16276 (drain tolerates a slow messaging shutdown). The new synchronous write sits between
  that block and the flushes.
* `src/java/org/apache/cassandra/cql3/statements/schema/AlterSchemaStatement.java` — `execute`. History: 2b2c6decfaf,
  2021, CASSANDRA-17044. Invariant: the transformation passed to `Schema.instance.transform` is the statement itself.
* `src/java/org/apache/cassandra/cql3/statements/schema/CreateViewStatement.java` — `apply`, one gated call after the
  existing-view check. History: 207c80c1fd6, 2016, CASSANDRA-13426 (DDL statements as idempotent transformations of
  the schema, `IF NOT EXISTS` returning it unchanged). Invariant: `apply` only computes the new schema; the refusal
  adds a counter, as the freeze does.
* `src/java/org/apache/cassandra/repair/messages/PrepareMessage.java` — `serializer`. History: f9ff8843774, 2019,
  CASSANDRA-15163, and efe830e1f7e, 2021, CASSANDRA-16542 (the `MIXED_MODE_ERROR` check that stops a 4.0 node breaking
  a 3.x connection). The new check runs before it.
* `src/java/org/apache/cassandra/service/StorageProxy.java` — `setPaxosVariant`. History: a965699c9e0, 2021, "[CEP-10]
  Phase 3: Use paxos variant to specify behaviour" (ticket id not in the commit body).
* `src/java/org/apache/cassandra/db/ColumnFamilyStore.java` — `loadNewSSTables`. History: 3b6c93828c2, 2018,
  CASSANDRA-14417.
* `src/java/org/apache/cassandra/db/SSTableImporter.java` — `importNewSSTables`. History: 0f79427758c, 2018,
  CASSANDRA-14442. This is the single entry for every import path (JMX `importNewSSTables` and refresh).
* `src/java/org/apache/cassandra/streaming/StreamDeserializingTask.java` — `run`, the derivation of the session from
  the first message of a channel. History: 6812fddb3e6, 2021, CASSANDRA-16927 (CEP-10 phase 1, the streaming
  refactor). The refusal runs before `deriveSession`, so a refused bulk load leaves no session behind.
* `src/java/org/apache/cassandra/gms/Gossiper.java` — `assassinateEndpoint`. History: bf0f80cbb67, 2011,
  CASSANDRA-3337. The guard runs outside the gossip stage, before `runInGossipStageBlocking`.
* `src/java/org/apache/cassandra/service/StorageService.java` — `decommission`, `move`, `rebuild`, `repair`,
  `forceRemoveCompletion`, `removeNode`, `loadNewSSTables`, `resetLocalSchema`, `joinRing`: one guard line each, at
  entry.
* `src/java/org/apache/cassandra/net/DseDialectVersions.java` — `gossipedVersion40OrLater` goes from package-private
  `@VisibleForTesting` to public. `DsePeersRecord`, `DsePeers`, `DseDialectVersions`, `DefaultSchemaUpdateHandler`,
  `DseSystemKeyspaces` and `MigrationCoordinator` hunks touch code added by this series (P05 #2740, P12,
  P14).

**Failure and rollback risks**
* Always-on false positive: on a cluster outside the mode, any peer recorded with a pre-4.0 or 256+ version turns on
  every guard and refuses bootstrap in the shadow round. It stays that way until the peer leaves gossip, and every node
  without the mode now refuses `removenode`, its force and `assassinate` of it, so no other node can remove it.
  `allow_unsafe_join` skips only the shadow-round check.
* Lost-node removal rests on the operator: in the DSE 6 mode, any node of a known kind that is down to the coordinator
  can be assassinated or removed by force, and removed with `removenode` once every DSE 6 node in the cluster is lost
  too (none alive, none known only from the record or presumed), as `removenode` relies on the operator in any cluster.
  The WARN says to make sure first that the node will not come back. After a rollback to DSE, the node is back in DSE's
  ring (caveat text). A node without the mode refuses the three removals while the upgrade is in progress; the removal
  runs from a node in the DSE 6 mode. A node that saw the lost DSE 6 node in the mode keeps it on its record of DSE 6
  peers and refuses to start outside the mode until it is removed (or with
  `cassandra.storage_compatibility_mode.ignore_dse_peers`); only then can a node without the mode replace it
  (`-Dcassandra.replace_address`), since `refuseJoinWithDsePeersInGossip` does not count the replaced node.
* Bulk load: a `BULK_LOAD` stream into a node fails while the upgrade is in progress there (in the DSE 6 mode, or
  without the mode while a DSE 6 peer is recorded); the initiator of the plan sees a failed session ("Stream failed",
  in-JVM `StreamPlan` only), what `sstableloader` prints is not established, and the reason is only in the WARN of the
  receiving node.
* `removenode` of a lost node while a DSE node "comes back" during streaming: the javadoc accepts ranges without data
  until a full repair after the upgrade. Data stays under-replicated meanwhile.
* Drain: `persistAtDrain` may add up to 10 s plus a synced write to every drain in the DSE 6 mode when the record
  changed. Interrupt handling is deliberate.
* Status log: `startStatusLog` schedules a WARN line every 10 min on `ScheduledExecutors.scheduledTasks`, and it is
  never cancelled. That is fine for a server, but `STATUS_LOG_STARTED` is static.
* Partial start: refusals of the node's own start throw `ConfigurationException` before `listen()`, so nothing has been
  written to the network. A rerun is idempotent.
* Schema freeze: a refused statement is applied in full before the refusal and may emit guardrail warnings (javadoc).
  An update handler that applies the transformation more than once counts each refusal more than once.
* Materialized views: a refused `CREATE MATERIALIZED VIEW` changes nothing. A view created on a node outside the mode
  still reaches the nodes of this software in the mode through the schema exchange (P14 exchanges schema between them;
  P17's in-JVM `Dse6ModeToUpgradingTest` shows a `CREATE TABLE` through the first `UPGRADING` node reaching them), and
  such a node then refuses its next start in the mode (P17).

**Test integrity**
* Existing tests changed (all added by earlier patches of this series):
  * Comment-only edits: `Dse6GossipTest`, `Dse6ModeSmokeTest`, `Dse6RollbackArtefactsTest`, `MetadataCollectorDse6Test`,
    `V11SerializationAuditTest`, `DseCommitLogReplayTest`.
  * `CassandraAuthorizerDse6Test`: a comment, and the fill test gains assertions: in the mode the setup of the
    replicated system keyspaces leaves the reverse index missing; without it the table is added and DSE's
    `grantables` column, the trigger of the fill, is kept. Nothing is removed.
  * `Dse6IndexClassesTest`: a comment, and the final `DROP INDEX` / `ALTER TABLE` of a test now runs with `allow_ddl`
    (its loop ends in the DSE 6 mode, where the schema is frozen). The assertions are unchanged.
  * `Dse6ResourceIndexFillTest` (P06): the existing test matches the fill thread by name
    (`nodeN_ResourceIndexFill:M`), checks that the thread is gone once every node filled, and checks the role found
    in the index rather than the shape of the result. Tightened, not weakened.
  * `Dse6SchemaExchangeTest`: expected log texts updated to the new wording.
  * `DsePeersRecordTest`: additions only. `Dse6StartupChecksTest` is no longer touched (its tests of the silence went
    with the silence).
  * No upstream test file is modified.
* New tests:
  * `Dse6UpgradeGuardsTest`: unit, no mocks; sets versions and gossip states directly. It covers the bulk-load refusal
    in both modes and the three removals refused without the mode, for a DSE 6 node and a node of this software.
  * `StreamDeserializingTaskBulkLoadTest`: unit; feeds a serialized `StreamInitMessage` of `BULK_LOAD` to the real
    task on an embedded channel and asserts the WARN, a one-byte `SESSION_FAILED` reply, no receiving stream, the
    closed channel and the counter; a repair stream and a bulk load outside the mode with no DSE peer pass.
  * `Dse6SchemaFreezeTest`: CQLTester, client and internal paths. `everySchemaStatementIsRefusedInDse6Mode` no longer
    lists the view statements; `createMaterializedViewIsRefusedEvenWithThePropertyThatLiftsTheFreeze`
    asserts the whole text without and with `allow_ddl`, also for `IF NOT EXISTS` of a missing view, three counted
    refusals and no view; `createMaterializedViewIfNotExistsOfAnExistingViewRuns` (a view created before the mode)
    counts nothing; `noneModeIsUnchanged` creates and drops a view.
  * `DsePeersRecordDrainTest`: per the commit message, it fails without the drain call.
  * `DseUpgradeGuardsWithoutMessagingTest`: runs as a tool (`toolInitialization`); the guards see no peer in either
    mode and do not register the messaging MBean.
  * In-JVM `Dse6GuardsTest`: real nodes of this software restarted in the DSE 6 mode (`DSE_6_8`). Its bulk-load step is
    a `StreamPlan` of `BULK_LOAD` that node 2 opens with node 1, not the `sstableloader` tool (it requests ranges: the
    refusal keys on the operation in `StreamInitMessage`, not on the direction of the data).
  * `Dse6LostDseNodeTest` and `Dse6LostNodeOfThisSoftwareTest`: in-JVM, but the lost node is a gossip state injected on
    node 1 and marked down by hand (`markDead`). The removals run in the DSE 6 mode; without the mode,
    `aNodeWithoutTheModeReplacesALostDseNode` asserts the refusal of `removenode` and `assassinate` (`removenode force`
    in the unit test only) and replaces the lost DSE 6 node with a node without the mode. Its node 1 never ran in the
    DSE 6 mode (no record of DSE 6 peers, no marker), so the refused start outside the mode of a node that recorded the
    lost node is not exercised. Failure detection and real heartbeat relay are not exercised.
  * `Dse6ResourceIndexFillTest.indexIsCreatedAndFilledAtTheFirstStartWithoutTheMode`: in-JVM, three nodes of this
    software only, with `storage_compatibility_mode: HCD_1`. Their first start stands for DSE: `AuthKeyspace.metadata()`
    is intercepted (ByteBuddy) to create DSE 6.9.26's `system_auth` tables and columns (`role_permissions` with
    `grantables` and `restricted`, no reverse index, no `network_permissions`; table parameters are this software's),
    and no fill is scheduled. A restart in the DSE 6 mode keeps those definitions; grants are made through the
    authorizer and one is written as DSE writes it; a restart in `HCD_1` (the upgrade marker ignored through
    `cassandra.storage_compatibility_mode.ignore_dse_peers`) adds the missing tables and fills the index on every node.
    It extends `TestBaseImpl`, so it runs in the regular in-JVM split. No DSE node and no DSE-written `system_auth`
    sstable are involved.
* Not covered by any test in the patch:
  * A real DSE (or HCD 1.2 with gossip) peer driving `pre40Peers` on a node outside the mode.
  * The `PrepareMessage` serializer refusal on the inbound side of a real connection.
  * nodetool's handling of the `IOException` from upgradesstables.
  * `startStatusLog` scheduling in a running node.
  * Freeze bypass through non-`AlterSchemaStatement` schema paths.
  * The `sstableloader` tool itself, and the bulk-load refusal on an in-JVM node without the mode (unit test only).
  * The refusal of `CREATE MATERIALIZED VIEW` on an in-JVM node (unit test only), and a view reaching a node in the
    mode through the schema exchange.

**Suggested reviewer questions**
* Does any deployment of this fork start nodes with `ds.current_messaging_version` at 10 or 11? That is the only way
  found for a node outside the mode on a cluster without DSE to record a peer below 4.0 and make `upgradeInProgress`
  true. The unit test `Dse6UpgradeGuardsTest.upgradeIsInProgressWithTheModeOrADsePeer` asserts 110 as inert without the
  mode, and 12 only through `pre40Peers()` in the mode; adding 13, 100, 101, 102, 168 and 255, and 11 and 256 as the
  first counted values, would pin the threshold.
* When a DSE 6 node is lost after the other nodes recorded it, each of them refuses to start outside the mode until it
  is removed from a node in the DSE 6 mode, since a node without the mode refuses the removals. Is that order (remove
  first, then switch to `HCD_1`) stated in the operator documents, and is
  `cassandra.storage_compatibility_mode.ignore_dse_peers` followed by a replacement an acceptable alternative?
* `sstableloader` gets only a failed stream: should the refusal reach the tool's output, given that the operator
  running it may not read the receiving node's log?
* Should `FrozenSchemaStatement` be rejected up front for statements whose `apply` has side effects (guardrail
  warnings, UDF compilation), instead of applying in full and then refusing?
* The view refusal says "create the view after the switch to storage_compatibility_mode UPGRADING". A view created
  through the first node in `UPGRADING` reaches the nodes still in the mode, which then refuse a start in the mode
  (P17) until they too run `UPGRADING`. Should the text say "once every node runs UPGRADING"?
* Throwing `UnsupportedOperationException` from `PrepareMessage.serializer.deserialize`: what does inbound messaging do
  with it, and can a DSE peer trigger it repeatedly?
* `resumeBootstrap` and `joinRing` refuse while upgrading, but the startup path already refuses an incomplete bootstrap.
  Which concrete sequence (`join_ring: false`, then `nodetool join`, outside the mode with DSE peers) are these meant to
  close, and is it tested?

## Group notes
* P15 completes P14: P14 closes the schema exchange and keeps DSE's system keyspace definitions, but only P15 stops the
  two cases P14 leaves open. A fresh node in the mode would get this software's definitions (P15 refuses bootstrap and
  replace), and local DDL would still go through (P15 freezes it). P15 also rewrites P14's javadocs and log texts
  ("the schema is frozen") and turns P14's "repair history insert fails and is logged" into "repair is refused". The two
  should be reviewed together, and neither is safe to ship alone.
* The upgrade detection is spread over several classes from earlier patches: `DsePeers` (P12),
  `DsePeersRecord` and startup checks (P05, #2740), `DseDialectVersions`, `DseCompat.messagingVersionFromGossip`. P15
  adds a third notion of "DSE peer" (`knownDsePeers`, `liveDsePeers`, `gossipsPre40Version`), deliberately wider than
  `DsePeers.gossipedDseVersion` (it counts 11 or less too). A reviewer should check that the three definitions cannot
  disagree in a way that leaves a node both "not upgrading" and "seeing DSE".
* P15's start refusal assumes bootstrap state `COMPLETED` on former DSE nodes, which is set by the DSE node metadata
  import (P04, #2739).
* The schema freeze makes P14's push-ignore path the only remaining way DSE-side DDL could reach this software. Both
  assume DDL is not run on DSE nodes during the upgrade. That is an operator rule, not enforced on the DSE side.
* The in-JVM harness (P13) runs the HCD 1.2 stand-ins without gossip. As a result, both patches test the DSE-facing
  side by hand-sent messages (P14) or injected gossip states (P15), never by a live pre-4.0 peer in gossip.
