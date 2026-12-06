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

# Group B — messaging with DSE 6 peers

Part of the [reviewer triage guide](README.md), which explains the tiers, the review order and the layout of a brief.

## P10 — pre-4.0 message codec, payload serializers and the read guard (#2745)

**Tier:** 1 — the internode message header and the version 11 branches of serializers on the read and write paths of
every node. **Without DSE:** minor — version 11 never occurs; the codec refuses it, a few fields stay null.
**Size:** production +1821 / −124 lines (`src/java`, `tools/dsepreflight/src`), tests +5512 / −53; 49 files.
**Base:** P08.

**What it does**
* `Message.Serializer` dispatches on the version: 4.0 and later to the moved base code (`*Post40`), below 4.0 to a
  pre-4.0 header (int id, int creation time, address without port, int verb id, parameters by legacy alias, int payload
  size) after `DseCompat.checkPre40Layout`, which throws even with assertions disabled when the mode is off.
* Flags travel as legacy parameters (`FAIL`, `CAL_BAC`, `TrackRepaired`); responses go out as `REQUEST_RSP` or
  `INTERNAL_RSP` and their payload serializer comes from the request's callback (`RequestCallbacks.responseSerializer`);
  a response without a callback is skipped. Only verbs of the dialect (`Verb.PRE40_REQUEST_IDS`) are sent or accepted;
  any other is refused at serialization and its callback fails.
* `FWD_TO`/`FWD_FRM` use DSE's layout (int count and ids, raw address); `MutationVerbHandler.forwardToLocalNodes` gives
  each target its own id in the mode, as DSE coordinators expect.
* Version 11 branches in `ReadCommand`, `ReadResponse`, `ColumnFilter`, `DataLimits`, `RequestFailureReason`,
  `InetAddressAndPort` and `SerializationHeader`/`UnfilteredSerializer` (32-bit LIVE deletion time, refusal past 2038).
* Sstables written in the mode also use the 32-bit LIVE encoding (`isDse6SSTableOutput`), so a rollback reads them.
* `DseReadGuard` (from `StorageProxy.read` and `getRangeSlice`) refuses reads the dialect cannot carry (index hints, SAI
  options, disjunctions, nested groups, map-entry ranges, operators after `LIKE`, GROUP BY with a selector), counted.
* In the mode: no endpoint grouping of range reads, read repair at the oldest pre-4.0 version.

**Look at first**
* `net/Message.java` — `inferMessageSizePre40`, `extractParamsSizePre40`, `deserializeParamPre40`: every length from the
  peer is checked (negative counts, address length 4/16, oversize before the end is buffered, a parameter read limited
  to its declared length and the rest skipped, for DSE's 128-byte `FWD_TO`).
* `db/ReadCommand.java` — `Serializer.serialize`: below 4.0 it clears `ACCEPTS_TRANSIENT` and `NEEDS_RECONCILIATION`.
  A filtered read above ONE with a DSE replica can miss rows built from partial updates (CASSANDRA-19018 trade-off).
* `db/ReadResponse.java` — `LocalDataResponse` builds the data at the peer's version when the handler knows it
  (`ReadCommandVerbHandler`), otherwise `Pre40Data` re-serializes it (one-entry cache); the digest is taken after the
  build. Check the repaired-data digest on both paths.
* `db/SerializationHeader.java` — `writeDeletionTime`, `isFor32BitReader`: the sstable/messaging split; a node in the
  mode writes the delta encoding to its own sstables (always-on code, mode-gated value).
* `db/filter/ColumnFilter.java`, `DataLimits.java` — `PRE40_HEADER_MASK`, `hasFetchedColumns(version)`, DSE ordinals of
  limits: the deserializer maps fetch-all to `ALL_COLUMNS` in the mode only.
* `service/DseReadGuard.java` — is the refused set complete for what DSE 6 cannot parse, and nothing it accepts refused?

**Removed in the simplification**
* Nothing in P10 itself. P44c removes the pre-check in `MessagingService.doSend` (a refused verb now fails only at
  serialization; to a DSE peer that is down it times out), `pre40SizeOrCanonical`, the skipped-payload counter, and
  shortens the read refusal text.

**Tests**
* Wire evidence: `DseForwardToCaptureTest`, `DseForwardFromCaptureTest` (bytes from packet captures between DSE 6.9.26
  and this software); `V11SerializationAuditTest` (every dialect verb).
* `DseHintsAcknowledgementTest` (DSE's hint acknowledgement built byte by byte from DSE's layout),
  `DseHintsInPlaceTest` (DSE 6.8.65/6.9.26 hints files delivered to a version 11 peer).
* Unit: `MutationVerbHandlerForwardingTest`, `Dse6ReadGuardTest`, `Dse6RefusedVerbTest`, `Dse6EndpointGroupingTest`,
  `ReadResponseTest`, `SerializationHeaderTest`, `ColumnFilterTest`, `DataLimitsTest`, `BlockingReadRepairTest`.
* Changed: `MessageTest` restructured and parameterised by version (same post-4.0 cycles and size inference).
* Model only: the DSE reader of the LIVE encoding. Not covered: a real DSE node; the serialization-time refusal is
  tested in P11 (`Dse6RefusedVerbTest.refusedWhenSerializedOnAConnectionAtVersion11`).

**Questions**
* Is dropping `NEEDS_RECONCILIATION` towards DSE acceptable for the duration of the upgrade, or should such reads be
  refused by `DseReadGuard`?

## P11 — pre-4.0 handshake and legacy framing with DSE 6 peers (#2748)

**Tier:** 1 — connection setup on both sides, the framing codecs and reconnection, used by every connection.
**Without DSE:** yes — a handshake timeout with no first message now closes the socket (before: NPE, socket left open).
**Size:** production +2101 / −57 lines (`src/java`, `tools/dsepreflight/src`), tests +4456 / −30; 37 files.
**Base:** P42 (on P10).
**Review state:** open; under review.

**What it does**
* Inbound: `InboundConnectionInitiator` accepts DSE's 8-byte pre-4.0 first message in the mode (`initiatePre40`),
  answers 11, reads the third message (`ConfirmOutboundPre40`: version 11, 4- or 16-byte address) and installs
  `FrameDecoderLegacy`/`FrameDecoderLegacyLZ4`. Streaming, versions below 10 and unencrypted connections that must be
  encrypted are refused before answering.
* Outbound: `OutboundConnectionInitiator` sends the pre-4.0 message when the requested version is below 4.0; at 11 it
  accepts the echo or a well-formed DSE version (`DseCompat.isDseHandshakeVersion`, DSE 6.8.65 answers 1024); a pre-4.0
  answer to a 4.0 probe retries in the dialect.
* `DseDialectVersions` (new) decides the version per peer: peers saved with a DSE 6 release are seeded at 11 at
  `MessagingService.listen`; a handshake records its version unless the peer gossips 4.0 or later; a raised version
  interrupts outbound connections.
* `OutboundConnection` remakes a connection made in the dialect once the peer is at 4.0 or later (once, then the retry
  delay); `retryLater` extracted.
* Restored from before CASSANDRA-18314 (4bbfd64fcd7): `FrameDecoderLegacy*`, `FrameEncoderLegacy*`,
  `LegacyLZ4Constants`, with a decompressed-length check.
* `nodetool compatstatus` and an MBean attribute list the DSE peers (empty without the mode).

**Look at first**
* `net/InboundConnectionInitiator.java` — the timeout in `handlerAdded`: `initiate == null` closes the socket in every
  mode. Overlaps the standalone fix `InboundConnectionInitiator: close the socket on handshake timeout before the
  first message`: the fix closes the socket with an ERROR, P11 with a DEBUG line; the two overlap at rebase.
* `InboundConnectionInitiator.initiatePre40`, `confirmPre40` — encryption is checked on the claimed address with the
  default port; confirm no path answers 11 before the checks, and that the third message cannot pick a port.
* `net/OutboundConnectionInitiator.java` — the pre-4.0 reply handling: which answers are final (incompatible) and which
  retry; `max(request, VERSION_50)` in the 4.0 initiate's legacy byte, also for streaming.
* `net/DseDialectVersions.java` — `recordHandshakeVersion` (under the versions lock) against `recordGossipedNetVersion`
  (P12): can a peer of this software stay at 11, or a DSE peer be raised to 4.0?
* `net/OutboundConnection.java` — `onCompletedHandshake`: the superseded-dialect close and the second check after the
  connection is published; no reconnection loop.
* `FrameDecoderLegacyLZ4` — `channelRead`, length checks on input from the peer.

**Removed in the simplification**
* Nothing in P11 itself. P44c removes the identification record of `DsePeers` (and its INFO line and compatstatus
  suffix), the DEBUG/`channelInactive` handling of a socket a DSE node gives up (one DEBUG line on timeout), the
  `seedDseDialectPeers` seam, and simplifies the seeding and `connectionVersion`.

**Tests**
* `DseHandshakeTest` (43, real sockets; the DSE side is a fake port written from DSE's code, plus captured handshake
  bytes), `DseLegacyLZ4ConnectionTest` (real connections), `LegacyLZ4FramingTest` (EmbeddedChannel, malformed and
  corrupt input), `DseDialectVersionsTest`, `Dse6RefusedVerbTest`, `CompatStatusTest`; in-JVM `Dse6ModeSmokeTest`.
* Changed: `FramingTest` (setup moved to `@BeforeClass`, same assertions plus legacy cases); `DseCompatTest` adds
  `messagingVersionsOfThisSoftwareStayBelowDse`.
* The always-on timeout: `DseHandshakeTest.timeoutWithoutAFirstMessageIsQuietWithTheModeOff` (socket closed, one
  DEBUG line, nothing at WARN or above).
* Not covered: a real DSE node over the wire in an automated test.

## P12 — gossip with DSE 6 peers (#2749)

**Tier:** 1 — the gossip state serializer, the digest handlers and the echo of mark-alive run on every node.
**Without DSE:** yes — a failed or expired echo request is sent again at the next mark-alive, in every mode.
**Size:** production +603 / −125 lines (`src/java`, `tools/dsepreflight/src`), tests +1537 / −237; 24 files.
**Base:** P44c (sibling of P18).
**Review state:** open; under review.

**What it does**
* `gms/DseGossipStates` (new) translates application states with DSE peers: DSE ordinals 15-20 to `X2`..`X7`, 21 to
  `DISK_USAGE`, higher dropped (WARN); outgoing, `STATUS_WITH_PORT` and the `*_ADDRESS_AND_PORT` states split into DSE's
  address and port states; `SSTABLE_VERSIONS` and `INDEX_STATUS` not sent.
* `EndpointStateSerializer.dseOrdinals(version)`: DSE ordinals for every peer below 4.0 in the mode, whatever it is.
  The HCD-241 (820a3c0ab0e) translation for pre-4.0 peers is removed: below 4.0 only occurs in the mode now.
* `GossipDigestAckVerbHandler.requestedStates` and `Gossiper.examineGossiper(..., from)`: no CASSANDRA-19983
  (426eebb5139) "all own states" to a pre-4.0 peer in the mode.
* The node gossips `NET_VERSION` 12 and a `DSE_GOSSIP_STATE` JSON (`dse_version` 6.8.1 or `none`) in the mode;
  `deriveAddressesAndPorts` fills this software's states from DSE's.
* `DseDialectVersions.recordGossipedNetVersion`: a DSE version records the dialect, 12 never lowers a negotiated
  version, 10/11 WARN once per peer (not a DSE 6 node).
* `Gossiper.markAlive`: the echo callback removes the in-flight entry on failure (always on).
* Startup: WARN when no DSE peer is known after gossip settles; startup check of the `dse_version` property.

**Look at first**
* `gms/Gossiper.java` — `markAlive`: `invokeOnFailure` and `inflightEcho.remove(addr, localState)` in every mode. Same
  change as the standalone fix `Gossiper: send the echo request again after it fails or times out`; it leaves P12 once
  that fix is merged on `main`.
* `gms/EndpointState.java` — `EndpointStateSerializer.deserialize`/`filterOutgoingStates`: an unknown ordinal is dropped
  only with DSE ordinals; without the mode the legacy index-status filter is unchanged.
* `gms/DseGossipStates.java` — `toDse`, `fromDse`, `deriveAddressesAndPorts` (called in `Gossiper.applyStateLocally`
  before the removal of major-3 legacy states): the precedence of legacy states over combined ones.
* `gms/GossipDigestAckVerbHandler.java` — `requestedStates`: a DSE peer must still get what it asked for.
* `net/DseDialectVersions.java` — `recordGossipedNetVersion`: under the versions lock; interplay with P11's handshake
  record.
* `service/StorageService.java` — restart path in the mode reads `NET_VERSION` from the gossiper's current state.

**Removed in the simplification**
* Identification of DSE peers by gossip and presumption from the stored release (and the INFO/DEBUG lines): a peer
  below 4.0 in the mode is a DSE peer. Two nodes of this software at the dialect for a moment exchange DSE ordinals;
  `STATUS_WITH_PORT`, `SSTABLE_VERSIONS`, `INDEX_STATUS` return once they talk at 4.0.
* Per-message ordinal decision and the sender/recipient fields in `GossipDigestAck`/`Ack2` (back to base); filtering of
  DSE-only states from an unidentified sender.
* `DseEchoRetries` — replaced by the always-on echo fix; `Gossiper.evictFromMembership` private again.

**Tests**
* `DseGossipTest` (values from `nodetool gossipinfo` of a DSE 6.9.26 node, not wire bytes), `DsePeerGossipTest`,
  `DseDialectVersionsTest`, `V11SerializationAuditTest` (gossip verbs), `Dse6StartupChecksTest`.
* `GossiperTest.testEchoSentAgainAfterFailure` (mode-independent).
* Changed: `EndpointStateDeserializationEdgeCasesTest` (HCD-241 expectations reversed: an address without port becomes
  `INTERNAL_IP`/`NATIVE_TRANSPORT_ADDRESS`, no longer a port state); `EndpointStateIndexStatusTest` and
  `EndpointStateTest` pre-4.0 cases now run in `DSE_6_8`, same assertions.
* Not covered: multi-node gossip with DSE ordinals (in-JVM tests switch them off for HCD 1.2 stand-ins, P13); the
  `CassandraDaemon` call of the no-DSE-peer WARN.

**Questions**
* An HCD 1.x node at 11 in a DSE 6 mode cluster now gets DSE ordinals: confirm that only DSE 6 peers can be below 4.0
  there (the 10/11 WARN says so, nothing refuses).

## P18 — internode TLS ports of DSE 6 peers (#2750)

**Tier:** 1 — chooses the port every encrypted outbound connection dials, adds a TLS-only listener and replaces the
plain-text fallback. **Without DSE:** no — every helper returns the upstream answer outside the mode; yaml comment only.
**Size:** production +166 / −4 lines (`src/java`, `tools/dsepreflight/src`), tests +1108 / −0; 9 files.
**Base:** P44c (sibling of P12).
**Review state:** open; under review.

**What it does**
* `net/DseTlsPorts` (new) holds the decisions; see SECURITY.md section 4 and RUNBOOK.md section 3b.
* `InboundSockets.bindings`: in the mode, with encryption, also a TLS-only socket on `ssl_storage_port` for DSE 6 nodes
  (INFO), even with `legacy_ssl_storage_port_enabled` false.
* `OutboundConnection.attempt`: `withDsePort` dials `ssl_storage_port` for a pre-4.0 peer, unless it listens TLS on
  `storage_port` (DSE 6.9.7 or later, from gossip `NET_VERSION` or the stored release); unknown follows
  `legacy_ssl_storage_port_enabled`.
* `sslFallback`: towards a peer at or possibly at the dialect, the plain-text fallback (`NO_SSL`) becomes
  `SERVER_CONFIG`; WARN at most once a minute per peer.
* `NettyStreamingConnectionFactory.connect` stops when the fallback is replaced.

**Look at first**
* `net/DseTlsPorts.java` — `refusesPlainFallback`: both versions unknown counts as DSE; confirm a peer of this software
  never loses its fallback for good once its version is known.
* `DseTlsPorts.listensTlsOnStoragePort` — gossip first, then the stored release; a non-DSE `NET_VERSION` gives null.
* `streaming/async/NettyStreamingConnectionFactory.java` — `connect`: assumes `NO_SSL` is the last strategy.
* `net/InboundSockets.java` — `bindings`: the extra socket only when the ports differ; bind failure behaviour.

**Removed in the simplification**
* `OutboundConnectionSettings.withLegacyPortIfNecessary` (back to upstream) and the release-to-DSE-messaging-version
  map: one 6.9.7 decision in `withDsePort`, same ports dialled.
* The per-process set of logged peers (now `NoSpamLogger`, once a minute); the WARN no longer prints the reason or the
  `internode_encryption` value.
* `DseHandshakeTest.legacySslPortOnlyForPre40PeersInDse6Mode` (covered by `DseTlsPortsTest`).

**Tests**
* `DseTlsPortsTest` (decision tables), `DseTlsFallbackTest` (real sockets plus decision tables); in-JVM
  `Dse6InternodeTlsPortTest` (inbound only, between nodes of this software; plain DSE first messages refused).
* Not covered: an outbound connection landing on `ssl_storage_port` end to end, a real DSE node, streaming to DSE,
  a bind failure of the extra socket, the refusal in an in-JVM test.

## Group notes

* Read P10, then P11, then P12 and P18 (independent siblings on P44c). The simplification cuts of P10 and P11 are in
  P44c (group D): read its brief before re-reviewing P10/P11 code.
* A peer below 4.0 in the DSE 6 mode is a DSE peer everywhere in this group: codec, handshake, gossip ordinals and TLS
  ports all key on the recorded version, not on an identification.
* Always-on changes: P10's dispatch in `Message.Serializer` and the serializer signatures; P11's handshake timeout;
  P12's echo callback. P12 carries a change identical to the `Gossiper` fix on `main`; P11 rewrites the same lambda as
  the `InboundConnectionInitiator` fix, with a different log level.
* P11 and P18 bring back code removed by CASSANDRA-18314 (4bbfd64fcd7): the legacy framing (P11) and a TLS port for
  pre-4.0 peers (P18, now chosen in `DseTlsPorts` instead of `OutboundConnectionSettings`).
* The DSE side is captured or modelled, never live, in automated tests: packet captures (`FWD_TO`, `FWD_FRM`,
  handshake bytes), `gossipinfo` values, a fake DSE port written from DSE's code.
