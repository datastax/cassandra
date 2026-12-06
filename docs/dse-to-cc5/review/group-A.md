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

**Tier:** 1 — changes the answers to schema pulls and pushes and the startup setup of the replicated system keyspaces,
state that a rollback to DSE must find unchanged. **Without DSE:** minor — every change is behind `DseCompat.enabled()`;
the always-on edits are an indirection and one more term in two denylist checks.
**Size:** production +242 / −9 lines (`src/java`, `tools/dsepreflight/src`), tests +1007 / −10; 16 files.
**Base:** P13.

**What it does**
* In the DSE 6 mode a schema pull from a peer at the pre-4.0 dialect (a DSE 6 peer) gets an empty answer; a pull from
  any other peer not at this node's messaging version gets `failureResponse(UNKNOWN)`, so that it retries.
* In the mode, schema pushes from peers not at this node's messaging version are dropped before the handler lock.
* Empty answers and dropped pushes are counted in `nodetool compatstatus` (`schema pull (answered with no schema)`,
  `schema push (ignored)`); each case is logged at most once every ten minutes.
* `system_auth`, `system_distributed` and `system_traces` keep their loaded (DSE) definition in the mode; this
  software's additions are made at the first start in `UPGRADING`. A missing keyspace is still created.
* `AuthConfig` refuses the start with `CassandraNetworkAuthorizer`, `CassandraCIDRAuthorizer` or a mutual TLS
  authenticator, in one counted message naming the settings.
* `PartitionDenylist` is off in the mode (nothing denied; load, add and remove refused and counted); trace rows leave
  out the port columns.

**Look at first**
* `schema/DefaultSchemaUpdateHandler.java` — the `SchemaPushVerbHandler` lambda: a push from a node of this software
  whose version is not recorded yet is dropped too; the javadoc relies on the pull that follows its gossiped schema
  version. Check that this pull always comes.
* `DefaultSchemaUpdateHandler.schemaMutationsForPull` — the split is `DseDialectVersions.isPre40` alone (empty answer)
  versus anything else (failure). Check that a node of this software not yet recorded gets the failure, never the
  empty answer, and that the requester's `MigrationCoordinator` retries a failure within a bound.
* `schema/MigrationCoordinator.java` — `exchangesSchemaWith` delegates to `shouldPushSchemaTo` (raw version equal to
  `current_version`). Two upgraded nodes in the mode exchange schema only once each has recorded the other at that
  version; confirm no window where the gossiped `NET_VERSION` 12 leaves them refusing each other for good.
* `service/StorageService.java` — `setUpSystemKeyspace` and `schema/DseSystemKeyspaces.keepsLoadedDefinition`: in the
  mode a loaded keyspace returns before `Schema.instance.transform`; the deferred additions are logged once per keyspace
  per JVM (static `LOGGED`).
* `auth/AuthConfig.java` — `validateAgainstDseSystemAuth`: is the list complete for every `system_auth` table DSE 6
  lacks (`network_permissions`, `cidr_permissions`, `cidr_groups`, `identity_to_role`), for other authorizers or role
  managers that read them?
* `schema/PartitionDenylist.java` — `refuseInDse6` throws `IllegalStateException` from `load`, `addKeyToDenylist`,
  `removeKeyFromDenylist`; `initialLoad` returns before `loadAttempts++`; `isKeyPermitted` and
  `getDeniedKeysInRangeCount` gain a `DseCompat.enabled()` term on the hot path (always on).

**Removed in the simplification**
* The setting-by-setting refusal texts with the class to use meanwhile — one `DseCompatRefusals` text; the allow-all
  classes are in RUNBOOK-REFERENCE.md appendix A.6.
* The shared text constants (`DseSystemKeyspaces.DEFERRED`, `deferredTable`, `PartitionDenylist.UNAVAILABLE_IN_DSE6`)
  — gone: the common refusal helper builds the texts.
* The DSE block of `StorageService.setUpSystemKeyspace` and `AuthConfig.checkDse6CompatibilityMode` — moved to
  `DseSystemKeyspaces.keepsLoadedDefinition` and one mode check in `AuthConfig.applyAuth`.
* The `DsePeers.isDse` clause of the pull split — gone with `DsePeers.isDse` (P44c): a pre-4.0 peer is a DSE peer.
* The javadoc of `CassandraAuthorizer.maintainsResourceIndex` — not edited any more (P06's comment stays).

**Tests**
* `Dse6SchemaExchangeTest` (CQLTester): the handler's branches with a peer at version 11 and one of this software, in
  both modes. `MigrationCoordinatorTest`: two new tests on the existing mocked wrapper, including no push to a DSE peer
  in any mode. `DseSystemKeyspacesTest`, `StorageServiceDse6SystemKeyspacesTest`, `AuthConfigDse6Test`,
  `TraceKeyspaceDse6Test`, `PartitionDenylistTest.testDenylistOffInDse6Mode`: unit level.
* In-JVM `Dse6SystemKeyspacesTest`: the DSE side is an HCD 1.2 node that sends a pull and a push at the DSE dialect by
  reflection (the harness runs without gossip); ends with a restart in `UPGRADING` that makes the deferred additions.
* Changed: `CassandraAuthorizerDse6Test` (class javadoc; the fill test switches the mode off before setting up the
  keyspaces, same assertions in a new order).
* Not covered: schema exchange between two upgraded nodes in the mode; a real DSE node's reaction to empty answers;
  a failure answer reaching a real requester.

**Questions**
* Between two upgraded nodes in the mode, is the raw version always `current_version` after the handshake, even when
  gossip records `NET_VERSION` 12 first? If not, their pushes are dropped silently.
* Should `setUpSystemKeyspace` refuse instead of creating a missing replicated keyspace in the mode, rather than rely on
  P15's bootstrap refusal?

## P15 — operational guards and the schema freeze (#2755)

**Tier:** 1 — adds checks to startup, shadow rounds, topology, repair, sstable loading and streaming entry points of
every cluster, and a freeze to every DDL and role statement. **Without DSE:** yes — the guards refuse in every mode
while a DSE peer is known, the shadow-round check runs in every mode, and `compatstatus` lists DSE peers in every mode.
**Size:** production +341 / −39 lines (`src/java`, `tools/dsepreflight/src`), tests +2084 / −75; 34 files.
**Base:** P14.

**What it does**
* `DseUpgradeGuards.upgradeInProgress()`: the DSE 6 mode, or `DsePeers.knownDsePeers()` not empty (a peer recorded below
  4.0 or gossiping DSE's own `NET_VERSION`, less this node and nodes that left the ring; empty in a tool or client).
* While it holds: bootstrap and replace at startup and `nodetool join` (all without a completed bootstrap), bootstrap
  resume, decommission, removenode, move, rebuild, repair, refresh, import, an incoming bulk load, resetlocalschema and
  a change of `paxos_variant` to a v2 variant are refused and counted (`storage_compatibility_mode <mode> refuses
  <what>: it is not available while the upgrade from DSE is in progress`); `assassinate` and `removenode force`,
  which stream nothing, are allowed with one WARN.
* In every mode, a new or replacement node refuses to join when its shadow round shows a node gossiping a `NET_VERSION`
  of 11 or less or 256 or more, the replaced node excepted.
* `StreamDeserializingTask`: an incoming `BULK_LOAD` stream is refused before a session exists (WARN, `SESSION_FAILED`
  reply, channel closed).
* The freeze, DSE 6 mode only, lifted by `-Dcassandra.storage_compatibility_mode.allow_ddl=true`: a schema statement
  that would change the schema (client and internal paths), and every GRANT, REVOKE and role statement at execution.
  `CREATE MATERIALIZED VIEW` is refused in every DSE mode, property or not.
* `getDsePeers` (`nodetool compatstatus`) lists DSE peers in every mode.

**Look at first**
* `net/DsePeers.java` — `knownDsePeers`, the gate of every always-on guard. Without the mode
  `StorageService.updateNetVersion` records any gossiped `NET_VERSION` raw, so a peer gossiping 10 or 11 (a node started
  with the deprecated `ds.current_messaging_version`) counts too, while `MessagingServiceMBeanImpl.getDsePeers` does not
  list it.
* `service/StorageService.java` — `prepareToJoin`, `prepareForReplacement`, `checkForEndpointCollision`, `joinRing`:
  keyed on `SystemKeyspace.bootstrapComplete()`; a former DSE node needs its imported state `COMPLETED` (P04). Check
  `join_ring: false` and restarts after a failed import.
* `cql3/statements/schema/AlterSchemaStatement.java` — `FrozenSchemaStatement.apply` applies the statement in full and
  refuses a non-empty `Keyspaces.diff`; a handler that applies it twice counts twice; schema paths outside
  `AlterSchemaStatement` are not frozen. `AuthenticationStatement`/`PermissionsManagementStatement.execute` refuse at
  execution, also statements that change nothing (`IF [NOT] EXISTS`).
* `auth/CassandraAuthorizer.grant` — in the mode, with `allow_ddl`, permissions DSE 6 lacks are left out of data
  resources with a client warning; `GRANT MODIFY` over DSE's `UPDATE` + `TRUNCATE` pair no longer writes `MODIFY`.
* `streaming/StreamDeserializingTask.refusedBulkLoad` — the reply is awaited on the deserializing thread; counted once
  per stream session (a load with several connections counts several times); the initiator sees only "Stream failed".
* `service/StorageProxy.setPaxosVariant` — v2 variants only; in the DSE 6 mode `Paxos.setPaxosVariant` still refuses
  `v1_without_linearizable_reads_or_rejected_writes`, uncounted.

**Removed in the simplification**
* Lost-node rules (removals allowed for a node judged lost, refusals on a node without the mode, the replacement remedy,
  `Dse6LostNodeOfThisSoftwareTest`) — `assassinate`/`removenode force` with a WARN; RUNBOOK-REFERENCE.md section 6,
  "A node lost for good during the upgrade".
* The 10-minute status WARN — `nodetool compatstatus`; check P7 of RUNBOOK-REFERENCE.md section 3a.
* The repair refusal in `PrepareMessage` and the second refresh guard in `StorageService` — gone:
  `StorageService.repair` and `ColumnFamilyStore.loadNewSSTables` refuse them; the repair verbs have no pre-4.0 id.
* The refusal of upgradesstables and recompress_sstables — gone: in the mode they write what compaction writes, which
  DSE reads; RUNBOOK-REFERENCE.md section 1 item 5.
* The separate peer lists (`pre40Peers`, `liveDsePeers`, `knowsDsePeer`) — `DsePeers.knownDsePeers`.
* P06's GRANT special cases (refusal of a permission DSE 6 lacks, the forced `MODIFY` row) — the freeze of role and
  permission statements; RUNBOOK-REFERENCE.md section 1 item 5.
* Remedies and DSE peer lists in the refusal texts — RUNBOOK-REFERENCE.md appendix A.7. The drain write of the record of
  DSE 6 peers — gone: P44b removes the record.

**Tests**
* Unit: `Dse6UpgradeGuardsTest` (no mocks: versions and gossip states set directly),
  `DseUpgradeGuardsWithoutMessagingTest` (tool initialisation), `StreamDeserializingTaskBulkLoadTest` (a serialized
  `StreamInitMessage` fed to the real task on an embedded channel), `Dse6SchemaFreezeTest` (both paths, the view
  refusal with and without `allow_ddl`), `CassandraAuthorizerDse6Test.rolesAndPermissionsAreFrozenInDse6Mode`.
* In-JVM: `Dse6GuardsTest` (nodes of this software restarted in `DSE_6_8`; the bulk load is a `StreamPlan` of
  `BULK_LOAD`, not `sstableloader`); `Dse6LostDseNodeTest` (the lost DSE node is a gossip state injected and marked down
  by hand; assassination in the mode, then a replacement by a node in `UPGRADING`); a new test in
  `Dse6ResourceIndexFillTest` where `system_auth` looks like DSE 6.9.26's through an intercepted
  `AuthKeyspace.metadata()`.
* Changed assertions: `CassandraAuthorizerDse6Test` (`GRANT UNMASK` on data resources left out with a warning, no longer
  refused), `CassandraAuthorizerDseRowsTest` (`GRANT MODIFY` over the pair writes nothing), `DseGossipTest` and
  `CompatStatusTest` (`getDsePeers` lists peers without the mode). Other edits only set `allow_ddl`.
* Not covered: a real DSE or gossiping HCD 1.2 peer driving the guards without the mode; `sstableloader` itself; the
  bulk-load and view refusals on an in-JVM node; schema paths outside `AlterSchemaStatement`.

**Questions**
* Should `getDsePeers` and `knownDsePeers` share one rule, so that the peer behind every refusal is listed?
* A lost DSE node keeps the upgrade in progress on every node that saw it until it is assassinated; the test replaces it
  from a node in `UPGRADING`, while RUNBOOK-REFERENCE.md section 6 says no replacement during the upgrade. Which holds?

## Group notes
* Read P14 and P15 together: P14 keeps DSE's system keyspace definitions and closes the schema exchange; only P15 stops
  a fresh node in the mode from creating this software's definitions (bootstrap and replace refused) and local DDL from
  changing them (the freeze).
* Since the simplification there is one notion of a DSE peer for the guards, `DsePeers.knownDsePeers`; the schema
  exchange (P14) still uses `DseDialectVersions.isPre40`, and the MBean listing its own rule (see the P15 questions).
* The freeze makes P14's dropped pushes the only path by which DDL run on a DSE node could reach this software; both
  rely on the operator rule that no DDL runs on DSE nodes during the upgrade (RUNBOOK-REFERENCE.md section 1 item 5).
* P15 reverses P06's GRANT special cases; read the P06 brief's account of `CassandraAuthorizer.grant` against P15's.
* Both patches test the DSE side by hand: messages sent by reflection from an HCD 1.2 node (P14), gossip states
  injected on a node of this software (P15); no live pre-4.0 peer in gossip.
* P15's startup refusals assume the bootstrap state `COMPLETED` that the import of DSE node metadata (P04) sets.
