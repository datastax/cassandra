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

# Group D — one mode API and the cuts in code below P12

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

The three patches of this group sit between P11 and its two children, P12 and P18: P11 → P44a → P44b → P44c →
{P12, P18}. They exist as separate patches because the code they change cannot, or should not, be changed in place:
P44a moves code out of upstream classes and is easiest to review as a move; P44b changes code of patches already
merged on the feature branch; P44c changes code of P08, P10 and P11 without reopening those reviewed patches. Every
patch above them was rebuilt on the new names.

## P44a — one mode API, DSE startup checks and configuration in their own classes (pull request not opened yet)

**Tier:** 1 — it moves always-on startup and configuration code (`StartupChecks`, `DatabaseDescriptor`,
`CassandraDaemon`) and renames the filtered keyspace list: `Schema.distributedKeyspaces()` now returns what
`getNonLocalStrategyKeyspaces()` returned (the same set for the ring callers), the callers that need every keyspace move
to `distributedKeyspacesWithLocalStrategy()`, and `TableMetrics` is the one unedited caller whose set changes (only
with `LocalStrategy` keyspaces present). **Without DSE:** minor — the same keyspaces and the same checks, in the same
order, when no keyspace uses `LocalStrategy`.
**Size:** production +1032 / −900 lines (`src/java`, `tools/dsepreflight/src`), tests +518 / −530; 78 files.
**Base:** P11.

**Why a patch of its own.** It is a refactor of the DSE 6 code merged so far, with no key, accepted value or
operator text changed (`TableMetrics` above is the one change of a result). Kept apart so that it can be read with
`git diff --color-moved=dimmed-zebra --color-moved-ws=allow-indentation-change`, commit by commit: the moves show as
moved blocks, and the only edits inside them are qualified accessors, javadoc links, the renamed entry points and line
wrapping.

**What it does**
* One mode API: `InternodeCompatibilityMode` and its four `DatabaseDescriptor` accessors are removed. Node checks call
  `DseCompat.enabled()` (`getStorageCompatibilityMode().isDse6()`); what tools and clients write follows
  `DseCompat.writesForDse6()` (`getConfiguredStorageCompatibilityMode().isDse6()`); the trie version DSE 6 reads is the
  constant `DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION`. No derived mode is cached any more.
* `config/DseCompatibilityConfig` takes the DSE 6 block of `DatabaseDescriptor` unchanged (client mode property,
  settings the mode forces or checks, trie version, Paxos variant refusal, tool output checks).
  `DatabaseDescriptor` keeps two hooks: `apply(conf)` at the end of `applyCompatibilityMode()` and
  `verifySSTableFormat()` after `applySSTableFormats()` in `applyAll()`.
* `service/DseStartupChecks` takes the DSE startup checks, in the daemon's order: `beforeCommitLogStart` (called by
  `CassandraDaemon.runStartupChecksBeforeCommitLogStart`), then its entries in the default list of `StartupChecks`
  (before `checkSSTablesFormat`, and before `checkDatacenter`). `StartupChecks.checkSSTablesFormat` is back to its
  upstream form; the DSE check walks the data directories with its own walker.
* `Schema.distributedKeyspaces()` leaves out `LocalStrategy` keyspaces (the local keyspaces a DSE 6 node leaves in the
  schema); the upstream ring call sites are back to their upstream text. Callers that need every keyspace (drain
  flush via `Keyspace.distributed()`, `CompactionManager.disableAutoCompaction`, `SensorsRegistry`, `SchemaEvent`,
  `StorageService.getNonSystemKeyspaces`) read the new `distributedKeyspacesWithLocalStrategy()`.
* `DseCompatRefusals.refuse(what, reason)`: counts a refusal and returns
  `storage_compatibility_mode <mode> refuses <what>: <reason>`. Existing refusals keep their texts; later patches
  use it.

**Look at first**
* `schema/Schema.java` — `distributedKeyspaces()` / `distributedKeyspacesWithLocalStrategy()`: list every caller of
  both at the head and check the choice. `TableMetrics` stays on the filtered list without being edited (it already
  skips keyspaces with fewer than two replicas); the methods inside `Schema` read the field, which holds every keyspace.
* `service/StartupChecks.java` — `DEFAULT_TESTS` and `checkSSTablesFormat`: compare with `main`; the only differences
  left are the DSE list entries and `getPreFlightChecks`. Then `DseStartupChecks.walkSSTableFiles` and
  `isUnknownSystemTableDirectory`: the same skips as the upstream walker (snapshots, backups, commit log, saved caches,
  hints, unknown `system` tables).
* `config/DatabaseDescriptor.java` — the two hooks: `apply` must still run before `BtiFormat` initialises, on the
  daemon, tool and client paths; `verifySSTableFormat` now runs only in `applyAll` (it returned at once for tools and
  clients). `setPaxosVariant` no longer checks; its only caller, `Paxos.setPaxosVariant`, checks first.
* Every former `isDse6SSTableOutput()` call must now be `writesForDse6()` and every former `isDse6CompatibilityMode()`
  call `enabled()` (`LogFile`, `LogRecord`, `MetadataCollector`, `SerializationHeader`, `CellData`, `HintsDescriptor`):
  a swap would change what an offline tool writes for DSE 6.

**Removed in the simplification**
* `InternodeCompatibilityMode`, `getInternodeCompatibilityMode`, `isDse6CompatibilityMode`, `isDse6SSTableOutput`,
  their setter and the cached flags — gone: they were derived one to one from `storage_compatibility_mode`.
* The DSE check in `DatabaseDescriptor.setPaxosVariant` and the tool/client calls of the trie verification — gone:
  repeated by the only caller, or a no-op.
* `Schema.getNonLocalStrategyKeyspaces()` — now `distributedKeyspaces()`; the MBean `getNonLocalStrategyKeyspaces`
  keeps its upstream name.

**Tests**
* Test classes renamed with the code (`DseCompatibilityConfig{,Tool,Client}Test`); log captures follow the new logger
  classes; tests set the storage mode instead of the removed one. `DseCompatRefusalsTest` adds the uniform text.
* `PendingRangeCalculatorServiceTest` is back to its upstream form: its `LocalStrategy` case is gone, and the filtered
  list is asserted by `DseLocalKeyspacesTest` instead.
* After a refused `apply`, the test JVM is no longer left with a derived DSE mode (there is none). No test plays DSE.

## P44b — simplifications of the merged patches (pull request not opened yet)

**Tier:** 1 — it changes the name of the transaction logs written for DSE 6 (read by DSE after a rollback), the
startup refusal that runs in every mode before the commit log starts, and the always-on map of peer versions
(`EndpointMessagingVersions`). **Without DSE:** minor — `nodetool compatstatus` prints fewer lines and three JMX
attributes are gone; the startup check returns at once without the upgrade marker.
**Size:** production +207 / −1312 lines (`src/java`, `tools/dsepreflight/src`), tests +156 / −1096; 41 files.
**Base:** P44a.

**Why a patch of its own.** The code it cuts comes from P02 to P05 and P09, already merged on the feature branch,
which cannot be edited any more. One commit per cut; outside `DSE_6_8` / `DSE_6_9` nothing changes but the
reporting surface.

**What it does**
* The upgrade marker is the only evidence of DSE peers at startup: `DseStartupChecks.checkDsePeersWithoutFlag` refuses
  a start without the mode while the marker exists or cannot be checked, with
  `storage_compatibility_mode is <mode> but the DSE 6 upgrade marker <path> exists or cannot be checked: ...`;
  `-Dcassandra.storage_compatibility_mode.ignore_dse_peers=true` still overrides it.
* Transaction logs written for DSE 6 always name the type `compaction` (`DseTransactionLogs.fileName`).
* `-Dcassandra.storage_compatibility_mode.dse_version` accepts `6.8.1` or `none`; `6.8.0` is now refused.
* One mapping of DSE messaging versions: `DseCompat.dialectFor(int)`; `storedDecodingVersion` throws
  `IllegalArgumentException` for a version of 256 or more that is none of DSE 6's.
* `nodetool compatstatus` prints the mode, the DSE peers and the refusals, nothing else.
* Shorter yaml paragraph for the DSE 6 modes (in both yaml files, with a pointer to the operator documents; it names
  the deletion of the marker before `UPGRADING`); `cassandra_latest.yaml` describes `HCD_1` correctly. Shorter
  javadocs and four shorter log or refusal texts (files written without the mode, the WARN that announces the mode,
  the marker write WARN and ERROR, the stale node metadata import).

**Look at first**
* `service/DseStartupChecks.java` — `checkDsePeersWithoutFlag`: runs in every mode; `DseUpgradeMarker.exists()` is
  `!Files.notExists`, so an unreadable directory refuses. The marker is written at the first start in the mode and
  deleted only by the operator (RUNBOOK.md section 5).
* `db/lifecycle/DseTransactionLogs.java` — `fileName`: one type for every operation. The claim that DSE completes such
  a log from its records whatever the type is not established in the repository (no test runs DSE).
* `net/EndpointMessagingVersions.java` — `set`, `reset`, `assume` lose the record hooks and their lock; `assume` is a
  plain `putIfAbsent`. `DseDialectVersions.recordHandshakeVersion` still locks on the map, but a concurrent `set`
  (gossip) no longer takes that lock: check that its keep-or-set decision does not need the exclusion.
* `nodes/Dse6UpgradeNodesPersistence.java` — `awaitPendingCompletion` now forgets a failed completion after
  rethrowing it; only the start waits for it, and fails at the first rethrow.

**Removed in the simplification**
* The record of DSE 6 peers (`dse-peers-seen`, `DsePeersRecord`, its loader in the startup list, the hooks in
  `EndpointMessagingVersions`, JMX `DsePeersOnRecord`) — gone: it only covered a marker deleted too early by hand; the
  marker refusal is RUNBOOK.md appendix A.2.
* The reader of DSE's release in `nodes/local` — gone: no caller (the workload readers stay).
* The startup WARN of an EC2 snitch on the standard names (`Ec2Snitch` back to upstream) — PREFLIGHT.md section 3,
  `EC2_NAMING`, and RUNBOOK.md section 1 item 0, before the node is upgraded.
* The operation type in DSE 6 log names (the table of types DSE accepts) — gone: the type is a label.
* `dse_version` `6.8.0` — gone: same effect as `6.8.1`; RUNBOOK.md appendix A.1.
* `messagingVersionFromGossip`, `isUnknownStoredDseVersion` — `dialectFor` and the exception of
  `storedDecodingVersion`.
* JMX `SSTableFormatVersion`, `EndpointMessagingVersions` and the `compatstatus` lines and fallbacks for servers
  without the attributes — gone: the yaml and the startup WARN give the format; `DSE peers` names the DSE nodes.
* Test seams in production (`DseUpgradeMarker.ContentWriter` and `delete`, `DseStartupChecks.UpgradeMarkerWrite`,
  `resetPendingCompletion`, the no-argument `importState`, `DseCompatRefusals.reset`) — tests use Byteman,
  `Files.deleteIfExists` and the test helper `DseCompatRefusalsCounters`.

**Tests**
* Removed with the code: `DsePeersRecordTest`, the record and EC2 cases of `Dse6StartupChecksTest` (and the helper
  `Ec2Snitches`), the `compatstatus` cases of the removed attributes and fallbacks, the type table of
  `DseTransactionLogsTest`.
* Changed: `CompatStatusTest` prints three items; `DseTransactionLogsTest` expects `compaction`; a failed marker
  write is injected with Byteman. Evidence: hand-built files and this software only.

## P44c — simplifications of the commit log, codec and handshake code (pull request not opened yet)

**Tier:** 1 — it changes which peers get the pre-4.0 handshake on every connection type, the inbound handshake
timeout handler, and the send path of `MessagingService` and `OutboundConnection`. **Without DSE:** minor —
`MessagingService.doSend` loses a mode check that short-circuited; an `IllegalStateException` text with the mode off
now reads "Unknown".
**Size:** production +164 / −681 lines (`src/java`, `tools/dsepreflight/src`), tests +288 / −328; 36 files.
**Base:** P44b.

**Why a patch of its own.** The cuts are in code of P08 (commit log), P10 (pre-4.0 codec, refusals) and P11
(handshake); kept apart so that those three patches stay as they were reviewed. One commit per cut; the last commit
changes comments only. The pre-4.0 codec logic and the bytes on the wire do not change.

**What it does**
* A DSE peer is a peer the node knows at messaging version 11, or one that gossips a DSE `NET_VERSION`; the record of
  peers identified by their handshake (`DsePeers.identify`, `isDse`, `snapshot`) is gone.
  `DseDialectVersions.connectionVersion` sends any peer known at the dialect straight to the pre-4.0 handshake.
* `MessagingServiceMBeanImpl.getDsePeers` lists peers gossiping a DSE `NET_VERSION`, plus peers at the dialect that
  gossip none (`NET_VERSION unknown`).
* `InboundConnectionInitiator`: a pre-4.0 handshake whose first message requested 12 or was DSE-flagged and got no
  third message ends at the timeout with one DEBUG `no third pre-4.0 handshake message from ...`, whether or not the
  peer closed the socket; other timeouts keep the ERROR.
* A verb the dialect lacks is refused only when the connection sizes the message, before any byte is written:
  counted once, one WARN per 30 seconds at most, callback failed at once. The error bytes of a failed pre-4.0
  serialization are the canonical size.
* One parser of the gossiped `NET_VERSION` (`DsePeers.gossipedNetVersion`); one seeding entry point,
  `DseDialectVersions.seedFromSavedPeers(versions)`, called from `MessagingService.listen`.
* One-sentence texts: the read refusal (`... is not available until storage_compatibility_mode is UPGRADING or later
  on every node`, sent to clients), the INFO of a deleted DSE 6 commit log segment, the dialect log lines.

**Look at first**
* `net/DseDialectVersions.java` — `connectionVersion`: the `DsePeers.isDse` condition is gone. A peer at the dialect
  that is not DSE now gets the pre-4.0 handshake on every connection type instead of a 4.0-style probe each.
* `net/InboundConnectionInitiator.java` — the timeout lambda and `decode`: the `channelInactive` override and the
  `pre40Answered` / `pre40ConfirmStarted` fields are gone; the timeout now also fires on a socket the peer closed, and
  `failHandshake` must be safe there. A partial third message now gets the DEBUG line, not the ERROR.
* `net/MessagingService.java` — `doSend` is back to its upstream text; `OutboundConnection.onRefusedForPre40Peer` is
  the only refusal. A request to a DSE peer that is down now waits and times out.
* `net/OutboundConnection.java` — `onFailedSerialize`: `canonicalSize(message)` for pre-4.0 connections, no sizing
  under `catch Throwable` any more.

**Removed in the simplification**
* The handshake identification of DSE peers and its INFO `Identified <peer> as a DSE 6 node (...)`, the
  identification suffix of `compatstatus` entries, the listing of a peer known only from a handshake, and of a node
  rolled back to DSE whose stale `NET_VERSION` is 12 or more — gone: the dialect and gossip say the same.
* The `channelInactive` handling and the two DEBUG lines of an abandoned socket — gone: one DEBUG line at the
  timeout; nothing for the operator to do.
* The pre-queue refusal in `MessagingService.doSend` and its WARN — the connection's WARN `<connection> not sending
  <verb>: ...` stays (RUNBOOK.md appendix A.9); P15 refuses the operations behind most such verbs (repair, a Paxos
  v2 variant).
* `pre40SizeOrCanonical`, the skipped-payload counter of `Message` (the TRACE line stays),
  `gossipedVersion40OrLater`, the stream and supplier overloads of the seeding, `MessagingService.seedDseDialectPeers`,
  `inboundSockets()`, `DsePeers.reset` — gone: test-only or duplicate.
* Longer texts — RUNBOOK.md appendix A.10 has the new commit log segment INFO; appendix A.8 has the read refusal in
  the uniform form a later patch gives it.

**Tests**
* `Dse6RefusedVerbTest`: `refusedBeforeItIsQueued` deleted; refusals asserted at serialization and from `send` with a
  callback. `V11SerializationAuditTest` loses the two counter asserts.
* `DseHandshakeTest`: `partialThirdMessageAfterOurDowngradeIsAnError` reversed into `...IsQuiet`; the closed-socket
  test no longer expects a cancelled timeout; identification tests become "recorded at the dialect".
* `DseDialectVersionsTest`: the case "a peer at the dialect not identified as DSE keeps the 4.0-style handshake"
  is reversed; seeding tests use saved peers, `versions.assume` and Byteman.
* Evidence: captured DSE handshake bytes from P11, played by this software; no DSE process.

**Questions**
* With the identification gone, an HCD 1.2 node at the dialect is treated like a DSE peer on every connection type.
  Can such a node be in the cluster during this upgrade, and does it accept the pre-4.0 handshake on every type? Not
  established.

## Group notes
* Read in stack order: P44a renames, P44b and P44c cut on the new names. Every patch above (P12 to P38) was rebuilt
  on them; their briefs use the new names (`DseCompat.enabled()`, `DseCompatibilityConfig`, `DseStartupChecks`).
* Review P44a with `--color-moved`; a hunk outside a moved block that is not a rename is worth a look.
* P44b removes the record of DSE peers that P15's guards also read: from P15 on, DSE peers are known through gossip
  and the dialect only; see the P15 brief for a DSE peer that is down.
* P44c leaves for P12 and above what still identifies DSE peers (the gossiped `NET_VERSION` and `DseGossipStates`);
  P12's brief covers it. P12 and P18 both sit on P44c.
* `nodetool compatstatus` is shaped by P44b (three items) and P44c (who is a DSE peer); P39's documents quote it.
* The three patches change no wire bytes and no on-disk format except P44b's transaction log type.
