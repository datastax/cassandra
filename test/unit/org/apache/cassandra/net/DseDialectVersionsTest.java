/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.net;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.GossipDigestAck2;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionSettings.Framing;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_DISABLE_THREAD_VALIDATION;
import static org.apache.cassandra.net.ConnectionType.LEGACY_MESSAGES;
import static org.apache.cassandra.net.ConnectionType.URGENT_MESSAGES;
import static org.apache.cassandra.net.MessagingService.VERSION_40;
import static org.apache.cassandra.net.MessagingService.current_version;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * DSE 6 compatibility mode: the saved peers stored with a DSE 6 release are recorded at the pre-4.0 dialect before
 * the first connection, so that they get the pre-4.0 first handshake message and never
 * the 4.0-style probe; a peer taken for a DSE node by mistake (a stale stored release) goes back to the 4.0-style
 * handshake as soon as its version of 4.0 or later is known, whichever way; a pre-4.0 handshake from a peer gossiping 4.0
 * or later does not lower its version, unless its first message is one only DSE sends. With the mode off nothing is
 * seeded and no connection corrects its version. The bytes of the first messages, and the retries, are asserted over
 * sockets in {@link DseHandshakeTest}.
 */
@Category(SlowDseUpgradeTests.class)
public class DseDialectVersionsTest
{
    private static final int DSE_DIALECT = DseCompat.DSE_DIALECT;
    private static final String DSE_RELEASE = DseVersion.DSE_6_9_26.releaseVersion;
    /** Set to make the injected rule raise the version once, see {@link #raiseVersionOnce}. */
    private static final AtomicBoolean raiseVersion = new AtomicBoolean();

    private static StorageCompatibilityMode storageModeBefore;
    private int minClusterVersionBefore;

    @BeforeClass
    public static void startup()
    {
        // the gossiper checks that state changes run on the gossip stage; the property is read when the class
        // initialises
        try (WithProperties properties = new WithProperties().set(GOSSIP_DISABLE_THREAD_VALIDATION, true))
        {
            SchemaLoader.prepareServer();
            Gossiper.instance.getClass();
        }
    }

    @Before
    public void saveState()
    {
        storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // resetting a version does not recompute the minimum when the map becomes empty: restored after each test
        minClusterVersionBefore = MessagingService.instance().versions.minClusterVersion;
    }

    @After
    public void restoreState()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        MessagingService.instance().versions.minClusterVersion = minClusterVersionBefore;
    }

    private static void dse6()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
    }

    private static void none()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
    }

    private static EndpointState stateWithNetVersion(String netVersion)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue(netVersion, 1));
        EndpointState state = new EndpointState(new HeartBeatState(1, 1), states);
        state.markDead(); // onRestart would otherwise first treat the peer as one that went down
        return state;
    }

    /**
     * In DSE_6 mode, not with NONE, the saved peers (system.peers) stored with a DSE 6 release and not known yet are
     * seeded at the dialect.
     */
    @Test
    public void onlySavedPeersStoredWithADseReleaseAndNotKnownYetAreSeeded() throws Exception
    {
        InetAddressAndPort dse = InetAddressAndPort.getByName("127.0.0.211:7000");
        InetAddressAndPort dseKnown = InetAddressAndPort.getByName("127.0.0.212:7000");
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.213:7000");
        InetAddressAndPort hcd = InetAddressAndPort.getByName("127.0.0.214:7000");
        InetAddressAndPort noRelease = InetAddressAndPort.getByName("127.0.0.215:7000");
        savePeer(dse, DseVersion.DSE_6_8_65.releaseVersion);
        savePeer(dseKnown, DSE_RELEASE);
        savePeer(upgraded, "5.0.7.0");
        savePeer(hcd, "4.0.11.0");
        savePeer(noRelease, null);
        try
        {
            none();
            EndpointMessagingVersions withModeOff = new EndpointMessagingVersions();
            DseDialectVersions.seedFromSavedPeers(withModeOff);
            assertThat(withModeOff.knows(dse)).isFalse();

            dse6();
            EndpointMessagingVersions versions = new EndpointMessagingVersions();
            // a handshake or gossip already spoke for this one
            versions.set(dseKnown, current_version);
            DseDialectVersions.seedFromSavedPeers(versions);
            assertThat(versions.getRaw(dse)).isEqualTo(DSE_DIALECT);
            assertThat(versions.getRaw(dseKnown)).isEqualTo(current_version);
            assertThat(versions.knows(upgraded)).isFalse();
            assertThat(versions.knows(hcd)).isFalse();
            assertThat(versions.knows(noRelease)).isFalse();
            assertThat(versions.minClusterVersion).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            for (InetAddressAndPort peer : new InetAddressAndPort[]{ dse, dseKnown, upgraded, hcd, noRelease })
                Nodes.peers().remove(peer, true, true);
        }
    }

    /** In DSE_5_1 mode the saved peers stored with a DSE 5.1 release are seeded at the dialect, those of DSE 6 not. */
    @Test
    public void theSavedDse51PeersAreSeededInDse51Mode() throws Exception
    {
        InetAddressAndPort dse51 = InetAddressAndPort.getByName("127.0.0.216:7000");
        InetAddressAndPort dse6 = InetAddressAndPort.getByName("127.0.0.217:7000");
        InetAddressAndPort apache311 = InetAddressAndPort.getByName("127.0.0.218:7000");
        savePeer(dse51, Dse51Fixtures.RELEASE_VERSION);
        savePeer(dse6, DseVersion.DSE_6_8_65.releaseVersion);
        savePeer(apache311, "3.11.17");
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            EndpointMessagingVersions versions = new EndpointMessagingVersions();
            DseDialectVersions.seedFromSavedPeers(versions);
            assertThat(versions.getRaw(dse51)).isEqualTo(DSE_DIALECT);
            assertThat(versions.knows(dse6)).isFalse();
            assertThat(versions.knows(apache311)).isFalse();
        }
        finally
        {
            for (InetAddressAndPort peer : new InetAddressAndPort[]{ dse51, dse6, apache311 })
                Nodes.peers().remove(peer, true, true);
        }
    }

    private static void savePeer(InetAddressAndPort address, String releaseVersion)
    {
        Nodes.peers().update(address,
                             p -> releaseVersion == null ? p
                                                         : p.setReleaseVersion(new CassandraVersion(releaseVersion)),
                             true);
    }

    /** The thread {@link #unreadableSavedPeersSeedNothing} fails the reads of the saved peers on. */
    public static volatile Thread UNREADABLE_ON;

    /** Saved peers that cannot be read leave every peer unknown, with a warning: each then gets the 4.0-style probe. */
    @Test
    public void unreadableSavedPeersSeedNothing() throws Throwable
    {
        dse6();
        Logger dialectLogger = (Logger) LoggerFactory.getLogger(DseDialectVersions.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        dialectLogger.addAppender(appender);
        // only on this thread: other threads may read the saved peers meanwhile
        UNREADABLE_ON = Thread.currentThread();
        Injection unreadable = Injections.newCustom("unreadable_saved_peers")
                                         .add(InvokePointBuilder.newInvokePoint()
                                                                .onClass(Nodes.Peers.class)
                                                                .onMethod("get()")
                                                                .atEntry())
                                         .add(ActionBuilder.newActionBuilder()
                                                           .conditions()
                                                           .when(DseDialectVersionsTest.class.getName() +
                                                                 ".UNREADABLE_ON == Thread.currentThread()")
                                                           .actions()
                                                           .doThrow(IllegalStateException.class,
                                                                    Expression.quote("unreadable")))
                                         .build();
        try
        {
            Injections.inject(unreadable);
            EndpointMessagingVersions versions = new EndpointMessagingVersions();
            DseDialectVersions.seedFromSavedPeers(versions);
            // nothing assumed: the minimum is still the current version
            assertThat(versions.minClusterVersion).isEqualTo(current_version);
            // the debug lines of connections other tests left reconnecting may be collected too
            assertThat(appender.list).filteredOn(e -> e.getLevel().isGreaterOrEqual(Level.WARN))
                                     .singleElement()
                                     .satisfies(e -> {
                                         assertThat(e.getLevel()).isEqualTo(Level.WARN);
                                         assertThat(e.getFormattedMessage())
                                         .startsWith("DSE compatibility mode: could not read the saved peers");
                                         assertThat(e.getThrowableProxy().getMessage()).isEqualTo("unreadable");
                                     });
        }
        finally
        {
            Injections.deleteAll();
            UNREADABLE_ON = null;
            dialectLogger.detachAppender(appender);
        }
    }

    /** Events of {@link #listeningSeedsFirst}, recorded by its injections. */
    public static final List<String> LISTEN_EVENTS = new CopyOnWriteArrayList<>();

    /**
     * At startup, after the wait for gossip to settle, a node in DSE_6 mode that knows no DSE 6 peer warns. A gossip
     * endpoint at the dialect or one gossiping a DSE NET_VERSION keeps it quiet; a node of this software and a DSE node
     * that left the ring do not. Nothing is logged without the mode.
     */
    @Test
    public void aNodeThatKnowsNoDsePeerAtStartupIsToldTheModeCanBeDropped() throws Exception
    {
        Logger peersLogger = (Logger) LoggerFactory.getLogger(DsePeers.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        peersLogger.addAppender(appender);
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.230:7000");
        InetAddressAndPort gossipingDse = InetAddressAndPort.getByName("127.0.0.231:7000");
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.232:7000");
        InetAddressAndPort left = InetAddressAndPort.getByName("127.0.0.233:7000");
        try
        {
            none();
            DsePeers.warnIfNoneKnownAtStartup();
            assertThat(appender.list).isEmpty();

            dse6();
            DsePeers.warnIfNoneKnownAtStartup();
            assertThat(appender.list).singleElement().satisfies(e -> {
                assertThat(e.getLevel()).isEqualTo(Level.WARN);
                assertThat(e.getFormattedMessage())
                .isEqualTo("No DSE peers found: once every node runs this software, delete the DSE upgrade marker " +
                           DseUpgradeMarker.path() + " and restart the node with storage_compatibility_mode UPGRADING");
            });

            // a node of this software, and a DSE node that left the ring, are not DSE peers
            Gossiper.instance.initializeNodeUnsafe(upgraded, UUID.randomUUID(), VERSION_40, 1);
            versions.set(upgraded, current_version);
            DseFixtures.gossipDse6Node(left, DseVersion.DSE_6_9_26, 1536);
            Gossiper.instance.endpointStateMap.get(left)
                                              .addApplicationState(ApplicationState.STATUS_WITH_PORT,
                                                                   StorageService.instance.valueFactory.left(Collections.singleton(DatabaseDescriptor.getPartitioner().getRandomToken()),
                                                                                                             Long.MAX_VALUE));
            assertThat(DsePeers.knownDsePeers()).isEmpty();

            // a gossip endpoint at the dialect
            Gossiper.instance.initializeNodeUnsafe(dsePeer, UUID.randomUUID(), 1);
            versions.set(dsePeer, DSE_DIALECT);
            assertThat(DsePeers.knownDsePeers()).containsExactly(dsePeer);
            versions.reset(dsePeer);
            Gossiper.instance.unsafeAnnulEndpoint(dsePeer);
            assertThat(DsePeers.knownDsePeers()).isEmpty();

            // a gossiped DSE NET_VERSION
            DseFixtures.gossipDse6Node(gossipingDse, DseVersion.DSE_6_9_26, 1536);
            assertThat(DsePeers.knownDsePeers()).containsExactly(gossipingDse);

            appender.list.clear();
            DsePeers.warnIfNoneKnownAtStartup();
            assertThat(appender.list).noneMatch(e -> e.getLevel() == Level.WARN);
        }
        finally
        {
            peersLogger.detachAppender(appender);
            Gossiper.instance.unsafeAnnulEndpoint(upgraded);
            Gossiper.instance.unsafeAnnulEndpoint(left);
            Gossiper.instance.unsafeAnnulEndpoint(gossipingDse);
            versions.reset(upgraded);
            versions.reset(dsePeer);
        }
    }

    /**
     * Only a missing release or a DSE 6 one (4.0.0.build) lets a DSE NET_VERSION count: not this software's, HCD 1.2's,
     * a three-part 4.0.0 or one that does not parse.
     */
    @Test
    public void onlyADse6ReleaseOrNoneLetsADseNetVersionCount()
    {
        for (String release : new String[]{ null, DseVersion.DSE_6_8_65.releaseVersion, DSE_RELEASE, "4.0.0.603" })
            assertThat(DsePeers.gossipedDseVersion(stateWith("1536", release))).as(release).isEqualTo(1536);
        for (String release : new String[]{ FBUtilities.getReleaseVersionString(), "4.0.11.0", "4.0.0", "5.0.7",
                                            FBUtilities.UNKNOWN_RELEASE_VERSION, "" })
            assertThat(DsePeers.gossipedDseVersion(stateWith("1536", release))).as(release).isEqualTo(-1);
    }

    private static EndpointState stateWith(String netVersion, String release)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue(netVersion, 1));
        if (release != null)
            states.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue(release, 1));
        return new EndpointState(new HeartBeatState(1, 1), states);
    }

    private static int selfNetVersion()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        return DsePeers.gossipedNetVersion(Gossiper.instance.getEndpointStateForEndpoint(self));
    }

    private static void publishOwnNetVersion()
    {
        Gossiper.instance.addLocalApplicationState(ApplicationState.NET_VERSION,
                                                   StorageService.instance.valueFactory.networkVersion());
    }

    private static void addStatus(InetAddressAndPort endpoint, VersionedValue status)
    {
        Gossiper.instance.endpointStateMap.get(endpoint).addApplicationState(ApplicationState.STATUS_WITH_PORT, status);
    }

    /**
     * Before a drain announces the shutdown, a node in the DSE 6 mode sets as its NET_VERSION the lowest DSE version
     * of its live DSE peers, and sends that state alone to each of them, an ACK2 followed by an ECHO_REQ, so that a
     * DSE peer, which keeps that version while the node is down, does not dial the node at a pre-4.0 version if it
     * comes back rolled back to DSE. DSE nodes that left the ring, were removed or are down are not sent it nor count,
     * nor does a node of this software gossiping a DSE version (as it does while it drains), nor this node; nothing
     * in DSE_5_1, NONE, or without a live DSE peer. A peer that does not answer the ECHO_REQ, whose ECHO_REQ fails,
     * or whose ACK2 is dropped is reported, and so is a DSE peer that is down.
     */
    @Test
    public void aDrainingNodeSendsTheLowestDseVersionOfItsDsePeersToEachOfThem() throws Exception
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort dse69 = InetAddressAndPort.getByName("127.0.0.240:7000");
        InetAddressAndPort dse68 = InetAddressAndPort.getByName("127.0.0.241:7000");
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.242:7000");
        InetAddressAndPort left = InetAddressAndPort.getByName("127.0.0.243:7000");
        InetAddressAndPort down = InetAddressAndPort.getByName("127.0.0.244:7000");
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.245:7000");
        InetAddressAndPort upgradedDraining = InetAddressAndPort.getByName("127.0.0.246:7000");
        boolean hadLocalState = Gossiper.instance.getEndpointStateForEndpoint(self) != null;
        Gossiper.instance.maybeInitializeLocalState(1);
        publishOwnNetVersion();
        // the messages sent, in order; the ECHO_REQs to the peers in answering are answered, those to the peers in
        // failing fail; the ACK2s to the peers in dropping are dropped, as by a full queue
        List<Pair<InetAddressAndPort, Message<?>>> sent = new CopyOnWriteArrayList<>();
        List<Pair<InetAddressAndPort, Message<?>>> echoes = new CopyOnWriteArrayList<>();
        Set<InetAddressAndPort> answering = ConcurrentHashMap.newKeySet();
        Set<InetAddressAndPort> failing = ConcurrentHashMap.newKeySet();
        Set<InetAddressAndPort> dropping = ConcurrentHashMap.newKeySet();
        MessagingService.instance().outboundSink.add((message, to) -> {
            if (message.verb() == Verb.GOSSIP_DIGEST_ACK2 && dropping.contains(to))
                MessagingService.instance().callbacks.remove(message.id(), to).callback
                                .onFailure(to, RequestFailureReason.TIMEOUT);
            sent.add(Pair.create(to, message));
            if (message.verb() == Verb.ECHO_REQ)
                echoes.add(Pair.create(to, message));
            if (message.verb() == Verb.ECHO_REQ && (answering.contains(to) || failing.contains(to)))
            {
                RequestCallbacks.CallbackInfo info = MessagingService.instance().callbacks.remove(message.id(), to);
                if (answering.contains(to))
                    info.callback.onResponse(Message.remoteResponse(to, Verb.ECHO_RSP, Message.NO_PARAMS,
                                                                    NoPayload.noPayload));
                else
                    info.callback.onFailure(to, RequestFailureReason.UNKNOWN);
            }
            return false;
        });
        try
        {
            Gossiper.instance.initializeNodeUnsafe(upgraded, UUID.randomUUID(), VERSION_40, 1);
            DseFixtures.gossipDse6Node(dse69, DseVersion.DSE_6_9_26, 1536);

            none();
            assertThat(DsePeers.sendDseVersionBeforeShutdown(1)).isNull();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThat(DsePeers.sendDseVersionBeforeShutdown(1)).isNull();
            assertThat(selfNetVersion()).isEqualTo(current_version);
            assertThat(sent).isEmpty();

            dse6();
            publishOwnNetVersion();
            DseFixtures.gossipDse6Node(dse68, DseVersion.DSE_6_8_65, 1024);
            // a DSE node that left the ring does not count, nor one that was removed
            DseFixtures.gossipDse6Node(left, DseVersion.DSE_6_8_65, 768);
            Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
            addStatus(left, StorageService.instance.valueFactory.left(Collections.singleton(token), Long.MAX_VALUE));
            DseFixtures.gossipDse6Node(removed, DseVersion.DSE_6_8_65, 768);
            addStatus(removed, StorageService.instance.valueFactory.removedNonlocal(UUID.randomUUID(), Long.MAX_VALUE));
            // nor does a DSE node that is down
            DseFixtures.gossipDse6Node(down, DseVersion.DSE_6_8_65, 512);
            Gossiper.instance.endpointStateMap.get(down).markDead();
            // nor a node of this software that drains at the same time
            Gossiper.instance.initializeNodeUnsafe(upgradedDraining, UUID.randomUUID(), 768, 1);
            assertThat(DsePeers.lowestGossipedDseVersion()).isEqualTo(1024);
            assertThat(DsePeers.knownDsePeers()).doesNotContain(upgradedDraining);
            assertThat(selfNetVersion()).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);

            answering.add(dse69);
            answering.add(dse68);
            // a state of this node set before the version, which the ACK2 does not carry
            Gossiper.instance.addLocalApplicationState(ApplicationState.RELEASE_VERSION,
                                                       StorageService.instance.valueFactory.releaseVersion());
            DsePeers.SentDseVersion result = DsePeers.sendDseVersionBeforeShutdown(10_000);
            assertThat(result.version).isEqualTo(1024);
            assertThat(result.answered).containsExactly(dse69, dse68);
            assertThat(result.unanswered).isEmpty();
            assertThat(result.down).containsExactly(down);
            assertThat(selfNetVersion()).isEqualTo(1024);
            // to each live DSE peer, and to no other node: this node's heartbeat and version alone, then an ECHO_REQ
            assertThat(sent).extracting(p -> p.left).containsExactly(dse69, dse69, dse68, dse68);
            for (int i = 0; i < sent.size(); i += 2)
            {
                Message<?> ack2 = sent.get(i).right;
                assertThat(ack2.verb()).isEqualTo(Verb.GOSSIP_DIGEST_ACK2);
                Map<InetAddressAndPort, EndpointState> states = ((GossipDigestAck2) ack2.payload).getEndpointStateMap();
                assertThat(states).containsOnlyKeys(self);
                assertThat(states.get(self).states()).extracting(Map.Entry::getKey)
                                                     .containsExactly(ApplicationState.NET_VERSION);
                assertThat(DsePeers.gossipedNetVersion(states.get(self))).isEqualTo(1024);
                assertThat(states.get(self).getHeartBeatState().getGeneration())
                .isEqualTo(Gossiper.instance.getEndpointStateForEndpoint(self).getHeartBeatState().getGeneration());
                assertThat(sent.get(i + 1).right.verb()).isEqualTo(Verb.ECHO_REQ);
            }
            // this node, which now gossips 1024 itself, is not one of its DSE peers (its address, and its release)
            assertThat(DsePeers.lowestGossipedDseVersion()).isEqualTo(1024);

            // a peer that does not answer is reported once the wait is over
            sent.clear();
            answering.remove(dse69);
            publishOwnNetVersion();
            result = DsePeers.sendDseVersionBeforeShutdown(1);
            assertThat(result.answered).containsExactly(dse68);
            assertThat(result.unanswered).containsExactly(dse69);
            assertThat(sent).hasSize(4);

            // nor one whose ECHO_REQ fails, and the wait ends with the failure
            failing.add(dse69);
            publishOwnNetVersion();
            long start = System.nanoTime();
            result = DsePeers.sendDseVersionBeforeShutdown(60_000);
            assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(30);
            assertThat(result.answered).containsExactly(dse68);
            assertThat(result.unanswered).containsExactly(dse69);

            // nor one whose ACK2 was dropped, though it answers the ECHO_REQ queued behind it
            failing.remove(dse69);
            answering.add(dse69);
            dropping.add(dse69);
            publishOwnNetVersion();
            result = DsePeers.sendDseVersionBeforeShutdown(10_000);
            assertThat(result.answered).containsExactly(dse68);
            assertThat(result.unanswered).containsExactly(dse69);
            assertThat(result.notConfirmed()).containsExactly(dse69, down);
            dropping.clear();

            // without live DSE peers, nothing is sent and the published 12 stays
            sent.clear();
            publishOwnNetVersion();
            Gossiper.instance.unsafeAnnulEndpoint(dse69);
            Gossiper.instance.unsafeAnnulEndpoint(dse68);
            assertThat(DsePeers.sendDseVersionBeforeShutdown(1)).isNull();
            assertThat(selfNetVersion()).isEqualTo(DseCompat.NET_VERSION_PUBLISHED);
            assertThat(sent).isEmpty();
        }
        finally
        {
            MessagingService.instance().outboundSink.clear();
            // the callbacks of the ECHO_REQs left unanswered would expire during later tests
            for (Pair<InetAddressAndPort, Message<?>> echo : echoes)
                MessagingService.instance().callbacks.remove(echo.right.id(), echo.left);
            for (InetAddressAndPort endpoint : new InetAddressAndPort[]{ dse69, dse68, upgraded, left, down, removed,
                                                                         upgradedDraining })
                Gossiper.instance.unsafeAnnulEndpoint(endpoint);
            // the sends above leave this node refusing pre-4.0 handshakes, as a drained node does
            DsePeers.unsafeSetRefusingPre40Handshakes(false);
            none();
            if (hadLocalState)
                publishOwnNetVersion();
            else
                Gossiper.instance.unsafeAnnulEndpoint(self);
        }
    }

    /** An answer that comes in while the result is made leaves its peer answered or unanswered, never neither. */
    @Test
    public void aLateAnswerLeavesItsPeerInOneSetOfTheResult() throws Exception
    {
        InetAddressAndPort first = InetAddressAndPort.getByName("127.0.0.240:7000");
        InetAddressAndPort late = InetAddressAndPort.getByName("127.0.0.241:7000");
        Set<InetAddressAndPort> sentTo = new TreeSet<>(Arrays.asList(first, late));
        // the answers so far, to which the late one is added once they have been copied
        Set<InetAddressAndPort> answered = new HashSet<InetAddressAndPort>(Collections.singleton(first))
        {
            @Override
            public Iterator<InetAddressAndPort> iterator()
            {
                Iterator<InetAddressAndPort> copy = new ArrayList<>(this).iterator();
                super.add(late);
                return copy;
            }
        };
        DsePeers.SentDseVersion result = new DsePeers.SentDseVersion(1536, sentTo, answered, Collections.emptySet());
        assertThat(result.answered).containsExactly(first);
        assertThat(result.unanswered).containsExactly(late);
    }

    /**
     * A DSE NET_VERSION gossiped by a node of this software, as it does while it drains, is not recorded, and a
     * pre-4.0 handshake with it does not lower its version: it stays the one a 4.0-style handshake negotiated. The
     * same value from a DSE 6 node is recorded at the dialect.
     */
    @Test
    public void aDseNetVersionGossipedByANodeOfThisSoftwareIsNotRecorded() throws Exception
    {
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.247:7000");
        InetAddressAndPort dse = InetAddressAndPort.getByName("127.0.0.248:7000");
        dse6();
        try
        {
            Gossiper.instance.initializeNodeUnsafe(upgraded, UUID.randomUUID(), VERSION_40, 1);
            versions.set(upgraded, current_version);
            DseDialectVersions.recordGossipedNetVersion(upgraded, "1536");
            assertThat(versions.getRawIfKnown(upgraded)).isEqualTo(current_version);
            // nor does a pre-4.0 handshake it began before it drained lower its version once it gossips 1536
            Gossiper.instance.injectApplicationState(upgraded, ApplicationState.NET_VERSION,
                                                     StorageService.instance.valueFactory.networkVersion(1536));
            DseDialectVersions.recordHandshakeVersion(upgraded, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRawIfKnown(upgraded)).isEqualTo(current_version);

            DseFixtures.gossipDse6Node(dse, DseVersion.DSE_6_9_26, 1536);
            DseDialectVersions.recordGossipedNetVersion(dse, "1536");
            assertThat(versions.getRawIfKnown(dse)).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(upgraded);
            Gossiper.instance.unsafeAnnulEndpoint(dse);
            versions.reset(upgraded);
            versions.reset(dse);
        }
    }

    /** The seeding runs when the messaging service starts listening, before its inbound sockets are opened. */
    @Test
    public void listeningSeedsFirst() throws Throwable
    {
        String events = DseDialectVersionsTest.class.getName() + ".LISTEN_EVENTS";
        Injection order = Injections.newCustom("listening_seeds_first")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(DseDialectVersions.class)
                                                           .onMethod("seedFromSavedPeers")
                                                           .atEntry())
                                    .add(ActionBuilder.newActionBuilder().actions()
                                                      .doAction(events + ".add(\"seed\")")
                                                      .toActionBuilder())
                                    .build();
        // the sockets are never opened: nothing to close afterwards
        Injection noSockets = Injections.newCustom("listening_opens_no_socket")
                                        .add(InvokePointBuilder.newInvokePoint()
                                                               .onClass(InboundSockets.class)
                                                               .onMethod("open()")
                                                               .atEntry())
                                        .add(ActionBuilder.newActionBuilder().actions()
                                                          .doAction(events + ".add(\"open\")")
                                                          .doThrow(IllegalStateException.class,
                                                                   Expression.quote("not opened")))
                                        .build();
        LISTEN_EVENTS.clear();
        try
        {
            Injections.inject(order, noSockets);
            MessagingService messaging = new MessagingService(true);
            try
            {
                messaging.listen();
            }
            catch (IllegalStateException e)
            {
                assertThat(e).hasMessage("not opened");
            }
            assertThat(LISTEN_EVENTS).containsExactly("seed", "open");
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    @Test
    public void gossipedVersions()
    {
        assertThat(DsePeers.gossipedNetVersion(stateWithNetVersion("12"))).isEqualTo(12);
        assertThat(DsePeers.gossipedNetVersion(stateWithNetVersion("11"))).isEqualTo(11);
        assertThat(DsePeers.gossipedNetVersion(stateWithNetVersion("6.9.26"))).isEqualTo(-1);
        assertThat(DsePeers.gossipedNetVersion(new EndpointState(new HeartBeatState(1, 1)))).isEqualTo(-1);
        assertThat(DsePeers.gossipedNetVersion(null)).isEqualTo(-1);
        assertThat(DsePeers.gossipedDseVersion(stateWithNetVersion("1536"))).isEqualTo(1536);
        assertThat(DsePeers.gossipedDseVersion(stateWithNetVersion(String.valueOf(current_version)))).isEqualTo(-1);
    }

    @Test
    public void aConnectionWithAStaleDialectTakesTheNodesVersion() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.218:7000");
        EndpointMessagingVersions node = new EndpointMessagingVersions();
        EndpointMessagingVersions connection = new EndpointMessagingVersions();
        connection.set(peer, DSE_DIALECT);

        // the node does not know the peer, or knows it at the dialect: the connection keeps the dialect
        assertThat(DseDialectVersions.connectionVersion(peer, DSE_DIALECT, connection, node)).isEqualTo(DSE_DIALECT);
        node.set(peer, DSE_DIALECT);
        assertThat(DseDialectVersions.connectionVersion(peer, DSE_DIALECT, connection, node)).isEqualTo(DSE_DIALECT);
        node.set(peer, 1536);
        assertThat(DseDialectVersions.connectionVersion(peer, DSE_DIALECT, connection, node)).as("a raw DSE version")
                                                                                             .isEqualTo(DSE_DIALECT);
        assertThat(connection.getRaw(peer)).isEqualTo(DSE_DIALECT);

        // the node knows it at 4.0 or later now: the connection's copy is corrected
        node.set(peer, VERSION_40);
        assertThat(DseDialectVersions.connectionVersion(peer, DSE_DIALECT, connection, node)).isEqualTo(VERSION_40);
        assertThat(connection.getRaw(peer)).isEqualTo(VERSION_40);

        // a connection at 4.0 or later, or one whose copy knows nothing, of a peer the node knows at the dialect
        // (another connection type was answered in it) goes straight to the dialect
        node.set(peer, DSE_DIALECT);
        assertThat(DseDialectVersions.connectionVersion(peer, current_version, connection, node))
        .isEqualTo(DSE_DIALECT);
        assertThat(connection.getRaw(peer)).isEqualTo(DSE_DIALECT);
        EndpointMessagingVersions another = new EndpointMessagingVersions();
        assertThat(DseDialectVersions.connectionVersion(peer, current_version, another, node)).isEqualTo(DSE_DIALECT);
        assertThat(another.getRaw(peer)).isEqualTo(DSE_DIALECT);
    }

    /**
     * The gossiper calls onRestart with the state from before the restart, after storing the new one: in DSE_6 mode the
     * NET_VERSION recorded is the new one. A DSE node upgraded to this software keeps the version its new handshake
     * negotiated (the old 1536 must not lower it, nor the raise that would follow interrupt its connections); a node
     * rolled back to DSE stays at the dialect (the old 12 must not raise it).
     */
    @Test
    public void aRestartRecordsTheNewNetVersionNotTheOldOne() throws Exception
    {
        dse6();
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.226:7000");
        InetAddressAndPort rolledBack = InetAddressAndPort.getByName("127.0.0.227:7000");
        InetAddressAndPort upgradedEarly = InetAddressAndPort.getByName("127.0.0.228:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        try
        {
            versions.set(upgraded, current_version);
            Gossiper.instance.initializeNodeUnsafe(upgraded, UUID.randomUUID(), VERSION_40, 2);
            StorageService.instance.onRestart(upgraded, stateWithNetVersion("1536"));
            assertThat(versions.getRaw(upgraded)).isEqualTo(current_version);

            versions.set(rolledBack, DSE_DIALECT);
            DseFixtures.gossipDse6Node(rolledBack, DseVersion.DSE_6_9_26, 1536);
            StorageService.instance.onRestart(rolledBack, stateWithNetVersion(String.valueOf(VERSION_40)));
            assertThat(versions.getRaw(rolledBack)).isEqualTo(DSE_DIALECT);

            // a DSE node upgraded before any new handshake with it: its new 12 raises it out of the dialect (the old 1536
            // would have left it there)
            versions.set(upgradedEarly, DSE_DIALECT);
            Gossiper.instance.initializeNodeUnsafe(upgradedEarly, UUID.randomUUID(), VERSION_40, 2);
            StorageService.instance.onRestart(upgradedEarly, stateWithNetVersion("1536"));
            assertThat(versions.getRaw(upgradedEarly)).isEqualTo(VERSION_40);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(upgraded);
            Gossiper.instance.unsafeAnnulEndpoint(rolledBack);
            Gossiper.instance.unsafeAnnulEndpoint(upgradedEarly);
            versions.reset(upgraded);
            versions.reset(rolledBack);
            versions.reset(upgradedEarly);
        }
    }

    @Test
    public void aConnectionMadeInTheDialectIsSupersededOnlyByANodeVersionOf40OrLater() throws Exception
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.223:7000");
        EndpointMessagingVersions node = new EndpointMessagingVersions();
        assertThat(DseDialectVersions.supersededDialect(peer, DSE_DIALECT, node)).as("unknown").isFalse();
        node.set(peer, DSE_DIALECT);
        assertThat(DseDialectVersions.supersededDialect(peer, DSE_DIALECT, node)).isFalse();
        node.set(peer, 1536);
        assertThat(DseDialectVersions.supersededDialect(peer, DSE_DIALECT, node)).as("a raw DSE version").isFalse();
        node.set(peer, VERSION_40);
        assertThat(DseDialectVersions.supersededDialect(peer, DSE_DIALECT, node)).isTrue();
        assertThat(DseDialectVersions.supersededDialect(peer, current_version, node)).as("a connection at 4.0 or later")
                                                                                     .isFalse();
        node.reset(peer);
        assertThat(DseDialectVersions.supersededDialect(peer, DSE_DIALECT, node)).as("forgotten").isFalse();
    }

    @Test
    public void aPeerAnsweringTheProbeInTheDialectIsRecordedAtIt() throws Exception
    {
        dse6();
        InetAddressAndPort rolledBack = InetAddressAndPort.getByName("127.0.0.224:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        try
        {
            versions.set(rolledBack, current_version);
            DseDialectVersions.answeredInTheDialect(rolledBack, DSE_DIALECT);
            assertThat(versions.getRaw(rolledBack)).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            versions.reset(rolledBack);
        }
    }

    @Test
    public void pre40HandshakeDoesNotLowerThePeerGossipingVersion40OrLaterUnlessOnlyDseSendsIt() throws Exception
    {
        dse6();
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.219:7000");
        InetAddressAndPort dse = InetAddressAndPort.getByName("127.0.0.220:7000");
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.221:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        Gossiper.instance.initializeNodeUnsafe(upgraded, UUID.randomUUID(), VERSION_40, 1);
        DseFixtures.gossipDse6Node(dse, DseVersion.DSE_6_9_26, 1536);
        try
        {
            versions.set(upgraded, current_version);
            DseDialectVersions.recordHandshakeVersion(upgraded, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(upgraded)).isEqualTo(current_version);
            versions.reset(upgraded);
            DseDialectVersions.recordHandshakeVersion(upgraded, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.knows(upgraded)).isFalse();

            // a first message only DSE sends means the node was rolled back to DSE, whatever its stale gossip state
            // says
            for (int onlyDse : new int[]{ DseCompat.DSE_VERSION_BYTE, DseCompat.NET_VERSION_PUBLISHED })
            {
                versions.set(upgraded, current_version);
                DseDialectVersions.recordHandshakeVersion(upgraded, DSE_DIALECT, onlyDse, URGENT_MESSAGES);
                assertThat(versions.getRaw(upgraded)).as("requested " + onlyDse).isEqualTo(DSE_DIALECT);
            }
            versions.set(upgraded, current_version);
            DseDialectVersions.recordHandshakeVersion(upgraded, DSE_DIALECT, DSE_DIALECT, LEGACY_MESSAGES);
            assertThat(versions.getRaw(upgraded)).as("connection type bits at 0").isEqualTo(DSE_DIALECT);

            // a DSE node, and a node whose gossip state is not known yet, are recorded at the dialect
            DseDialectVersions.recordHandshakeVersion(dse, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(dse)).isEqualTo(DSE_DIALECT);
            DseDialectVersions.recordHandshakeVersion(unknown, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(unknown)).isEqualTo(DSE_DIALECT);

            // a 4.0-style handshake is recorded, and raises a peer out of the dialect
            DseDialectVersions.recordHandshakeVersion(unknown, current_version, current_version, URGENT_MESSAGES);
            assertThat(versions.getRaw(unknown)).isEqualTo(current_version);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(upgraded);
            Gossiper.instance.unsafeAnnulEndpoint(dse);
            versions.reset(upgraded);
            versions.reset(dse);
            versions.reset(unknown);
        }
    }

    /**
     * A plain pre-4.0 handshake at 11 from a peer that announced DSE lowers the version of a peer gossiping 4.0 or
     * later, as DSE 6.8.65 reconnects once rolled back. Upgraded again, the peer may still send a plain message at 11
     * from a stale version of this node, recorded at the dialect while the announcement is known; its first 4.0-style
     * handshake raises it to 4.0 or later and forgets the announcement, so that a later plain message at 11 no longer
     * lowers it.
     */
    @Test
    public void pre40HandshakeFromAPeerThatAnnouncedDseLowersIt() throws Exception
    {
        dse6();
        InetAddressAndPort rolledBack = InetAddressAndPort.getByName("127.0.0.226:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        Gossiper.instance.initializeNodeUnsafe(rolledBack, UUID.randomUUID(), VERSION_40, 1);
        try
        {
            versions.set(rolledBack, current_version);
            AnnouncedDsePeers.record(rolledBack.getAddress(), DseCompat.DSE_681_VERSION);
            DseDialectVersions.recordHandshakeVersion(rolledBack, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(rolledBack)).isEqualTo(DSE_DIALECT);

            // upgraded again: a plain message at 11 from a stale version of this node, then the 4.0-style handshake
            DseDialectVersions.recordHandshakeVersion(rolledBack, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(rolledBack)).isEqualTo(DSE_DIALECT);
            DseDialectVersions.recordHandshakeVersion(rolledBack, current_version, current_version, URGENT_MESSAGES);
            assertThat(versions.getRaw(rolledBack)).isEqualTo(current_version);
            assertThat(AnnouncedDsePeers.version(rolledBack)).isEqualTo(-1);
            DseDialectVersions.recordHandshakeVersion(rolledBack, DSE_DIALECT, DSE_DIALECT, URGENT_MESSAGES);
            assertThat(versions.getRaw(rolledBack)).isEqualTo(current_version);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(rolledBack);
            versions.reset(rolledBack);
            AnnouncedDsePeers.forgetAll();
        }
    }

    /**
     * The gossiper's removal of an endpoint (decommission, removenode, assassinate, replacement) forgets whether its
     * address announced DSE in the DSE 6 mode; outside the mode the gossiper's removal forgets nothing.
     */
    @Test
    public void removedEndpointForgetsItsDseAnnouncement() throws Exception
    {
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.227:7000");
        try
        {
            for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8,
                                                                                 StorageCompatibilityMode.NONE })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                Gossiper.instance.initializeNodeUnsafe(removed, UUID.randomUUID(), VERSION_40, 1);
                AnnouncedDsePeers.record(removed.getAddress(), DseCompat.DSE_681_VERSION);
                Gossiper.instance.removeEndpoint(removed);
                int expected = mode.isDse6() ? -1 : DseCompat.DSE_681_VERSION;
                assertThat(AnnouncedDsePeers.version(removed)).as(mode.name()).isEqualTo(expected);
                Gossiper.instance.unsafeAnnulEndpoint(removed);
            }
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(removed);
            MessagingService.instance().versions.reset(removed);
            AnnouncedDsePeers.forgetAll();
        }
    }

    public static volatile Thread ANNOUNCE_ON;
    public static final AtomicInteger ANNOUNCED_DURING_REMOVAL = new AtomicInteger();

    /**
     * A DSE-flagged first message handled right after the gossiper's removal forgets the announcement records nothing:
     * the removed endpoint is quarantined first.
     */
    @Test
    public void announcementDuringTheRemovalIsNotRecorded() throws Throwable
    {
        dse6();
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.226:7000");
        // only on this thread: other threads may forget announcements meanwhile
        ANNOUNCE_ON = Thread.currentThread();
        ANNOUNCED_DURING_REMOVAL.set(0);
        Injection announce = Injections.newCustom("announce_after_the_removal_forgets")
                                       .add(InvokePointBuilder.newInvokePoint()
                                                              .onClass(AnnouncedDsePeers.class)
                                                              .onMethod("forget")
                                                              .atExit())
                                       .add(ActionBuilder.newActionBuilder()
                                                         .conditions()
                                                         .when(DseDialectVersionsTest.class.getName() +
                                                               ".ANNOUNCE_ON == Thread.currentThread()")
                                                         .actions()
                                                         .doAction(Expression.expr(DseDialectVersionsTest.class
                                                                                   .getName())
                                                                             .method("announce")
                                                                             .args(Expression.arg(1))))
                                       .build();
        try
        {
            Gossiper.instance.initializeNodeUnsafe(removed, UUID.randomUUID(), VERSION_40, 1);
            Injections.inject(announce);
            Gossiper.instance.removeEndpoint(removed);
            assertThat(ANNOUNCED_DURING_REMOVAL.get()).as("announced during the removal").isEqualTo(1);
            assertThat(AnnouncedDsePeers.announced(removed)).isFalse();
        }
        finally
        {
            Injections.deleteAll();
            ANNOUNCE_ON = null;
            Gossiper.instance.unsafeAnnulEndpoint(removed);
            MessagingService.instance().versions.reset(removed);
            AnnouncedDsePeers.forgetAll();
        }
    }

    /** Called by the injection of {@link #announcementDuringTheRemovalIsNotRecorded}. */
    public static void announce(InetAddressAndPort peer)
    {
        ANNOUNCED_DURING_REMOVAL.incrementAndGet();
        AnnouncedDsePeers.record(peer.getAddress(), DseCompat.DSE_681_VERSION);
    }

    /**
     * DSE_5_1 mode, a node rolled back to DSE 5.1 while its stale gossip state still shows this software: its first
     * message (the captured one, at 11 as this software's pre-4.0 ones, but with the connection type bits at 0) records
     * it at the dialect, so that the answers go to it in the dialect, on the port it listens on; this software's
     * pre-4.0 first message, sent to an upgraded peer stored with a DSE 5.1 release, keeps the version of 4.0 or later.
     */
    @Test
    public void aPeerRolledBackToDse51IsRecordedAtTheDialectWhateverItsStaleGossipState() throws Exception
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.229:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        Gossiper.instance.initializeNodeUnsafe(peer, UUID.randomUUID(), current_version, 1);
        try
        {
            for (ConnectionType type : ConnectionType.MESSAGING_TYPES)
            {
                HandshakeProtocol.Initiate ours = decode(new HandshakeProtocol.Initiate(DSE_DIALECT, null, type,
                                                                                        Framing.CRC, peer).encode());
                versions.set(peer, current_version);
                DseDialectVersions.recordHandshakeVersion(peer, DSE_DIALECT, ours.requestMessagingVersion, ours.type);
                assertThat(versions.getRaw(peer)).as(type.toString()).isEqualTo(current_version);
            }

            byte[] msg1 = DseFixtures.dse51().handshakes().get(0).msg1;
            HandshakeProtocol.Initiate dse51 = decode(Unpooled.wrappedBuffer(msg1));
            DseDialectVersions.recordHandshakeVersion(peer, DSE_DIALECT, dse51.requestMessagingVersion, dse51.type);
            assertThat(versions.getRaw(peer)).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            Gossiper.instance.unsafeAnnulEndpoint(peer);
            versions.reset(peer);
        }
    }

    private static HandshakeProtocol.Initiate decode(ByteBuf buf) throws IOException
    {
        try
        {
            HandshakeProtocol.Initiate initiate = HandshakeProtocol.Initiate.maybeDecode(buf);
            assertThat(initiate.isPre40()).isTrue();
            return initiate;
        }
        finally
        {
            buf.release();
        }
    }

    /**
     * A node of this software taken for a DSE node (a stale stored release) is connected to at the dialect, which this
     * software accepts; its version of 4.0 or later, learnt from its gossiped NET_VERSION 12 or from a 4.0-style
     * handshake it makes, closes that connection, and the next one is made with the 4.0-style handshake, at the current
     * version.
     */
    @Test
    public void upgradedPeerTakenForADseNodeIsReconnectedAtTheCurrentVersion() throws Throwable
    {
        dse6();
        // its gossiped NET_VERSION
        reconnectedAtTheCurrentVersion(endpoint -> StorageService.instance.onRestart(endpoint, stateWithNetVersion(String.valueOf(VERSION_40))));
        // a 4.0-style handshake it makes with this node
        reconnectedAtTheCurrentVersion(endpoint -> DseDialectVersions.recordHandshakeVersion(endpoint, current_version,
                                                                                             current_version,
                                                                                             URGENT_MESSAGES));
    }

    private interface VersionRaise
    {
        void raise(InetAddressAndPort endpoint) throws Exception;
    }

    private static void reconnectedAtTheCurrentVersion(VersionRaise raise) throws Throwable
    {
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open().sync();
        InetAddressAndPort endpoint = inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
        MessagingService messaging = MessagingService.instance();
        Semaphore delivered = new Semaphore(0);
        Supplier<? extends IVerbHandler<?>> echoHandler =
            Verb.ECHO_REQ.unsafeSetHandler(() -> message -> delivered.release());
        try
        {
            // the inbound handshakes of other tests record this node's own address, which the inbound sockets bind to
            messaging.versions.reset(endpoint);
            assertThat(messaging.versions.assume(endpoint, DSE_DIALECT)).isTrue();
            messaging.send(Message.out(Verb.ECHO_REQ, noPayload), endpoint);
            assertThat(delivered.tryAcquire(30, TimeUnit.SECONDS)).isTrue();
            OutboundConnection connection = messaging.channelManagers.get(endpoint)
                                                     .connectionFor(Message.out(Verb.ECHO_REQ, noPayload));
            assertThat(connection.messagingVersion())
            .as("this software answers a pre-4.0 first message with the dialect")
            .isEqualTo(DSE_DIALECT);
            assertThat(connection.successfulConnections()).isEqualTo(1);

            raise.raise(endpoint);
            assertThat(DseDialectVersions.isPre40(messaging.versions, endpoint)).isFalse();
            Util.spinAssertEquals(false, connection::isConnected, 10);

            messaging.send(Message.out(Verb.ECHO_REQ, noPayload), endpoint);
            assertThat(delivered.tryAcquire(30, TimeUnit.SECONDS)).isTrue();
            assertThat(connection.messagingVersion()).isEqualTo(current_version);
            assertThat(connection.successfulConnections()).isEqualTo(2);
        }
        finally
        {
            closeOutbound(messaging, endpoint);
            inbound.close().get(30, TimeUnit.SECONDS);
            Verb.ECHO_REQ.unsafeSetHandler(echoHandler);
            messaging.versions.reset(endpoint);
        }
    }

    /**
     * The peer's version rises after the outbound handshake completed in the dialect was checked and before the
     * connection is established, so the interrupt of its outbound connections finds this one still connecting: the
     * connection is made again at the current version once it is established.
     */
    @Test
    public void versionRaisedWhileADialectConnectionIsEstablishedReconnectsIt() throws Throwable
    {
        dse6();
        InboundSockets inbound = new InboundSockets(new InboundConnectionSettings().withAcceptMessaging(null));
        inbound.open().sync();
        InetAddressAndPort endpoint = inbound.sockets().stream().map(s -> s.settings.bindAddress).findFirst().get();
        MessagingService messaging = MessagingService.instance();
        Semaphore delivered = new Semaphore(0);
        Supplier<? extends IVerbHandler<?>> echoHandler =
            Verb.ECHO_REQ.unsafeSetHandler(() -> message -> delivered.release());
        Injection raise = Injections.newCustom("raise_version_after_superseded_dialect_check")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(DseDialectVersions.class)
                                                           .onMethod("supersededDialect")
                                                           .atExit())
                                    .add(ActionBuilder.newActionBuilder().actions()
                                                      .doAction(Expression.expr(DseDialectVersionsTest.class.getName())
                                                                          .method("raiseVersionOnce")
                                                                          .args(Expression.arg(1))))
                                    .build();
        try
        {
            // the peer gossips 4.0, as an upgraded peer does, so that the inbound side of this node (the peer here)
            // does not record the dialect from the third message, racing with the raise
            assertThat(Gossiper.instance.getEndpointStateForEndpoint(endpoint)).isNull();
            Gossiper.instance.initializeNodeUnsafe(endpoint, UUID.randomUUID(), VERSION_40, 1);
            messaging.versions.reset(endpoint);
            assertThat(messaging.versions.assume(endpoint, DSE_DIALECT)).isTrue();
            Injections.inject(raise);
            raiseVersion.set(true);
            messaging.send(Message.out(Verb.ECHO_REQ, noPayload), endpoint);
            assertThat(delivered.tryAcquire(30, TimeUnit.SECONDS)).isTrue();
            assertThat(raiseVersion.get()).as("raised").isFalse();

            OutboundConnections connections = messaging.channelManagers.get(endpoint);
            OutboundConnection connection = connections.connectionFor(Message.out(Verb.ECHO_REQ, noPayload));
            messaging.send(Message.out(Verb.ECHO_REQ, noPayload), endpoint);
            assertThat(delivered.tryAcquire(30, TimeUnit.SECONDS)).isTrue();
            Util.spinAssertEquals(current_version, connection::messagingVersion, 10);
            assertThat(connection.successfulConnections()).isEqualTo(2);
        }
        finally
        {
            raiseVersion.set(false);
            Injections.deleteAll();
            closeOutbound(messaging, endpoint);
            inbound.close().get(30, TimeUnit.SECONDS);
            Gossiper.instance.unsafeAnnulEndpoint(endpoint);
            Verb.ECHO_REQ.unsafeSetHandler(echoHandler);
            messaging.versions.reset(endpoint);
        }
    }

    /**
     * Called by the injected rule: records the peer at the current version once, as a 4.0-style handshake it makes
     * would.
     */
    @SuppressWarnings("unused")
    public static void raiseVersionOnce(InetAddressAndPort peer)
    {
        if (raiseVersion.compareAndSet(true, false))
            DseDialectVersions.recordHandshakeVersion(peer, current_version, current_version, URGENT_MESSAGES);
    }

    /** Closes the outbound connections to {@code endpoint} and waits, so that none reconnects during the next test. */
    private static void closeOutbound(MessagingService messaging, InetAddressAndPort endpoint) throws Exception
    {
        OutboundConnections connections = messaging.channelManagers.remove(endpoint);
        if (connections != null)
            connections.close(false).get(30, TimeUnit.SECONDS);
    }

    /**
     * A connection whose own copy of the versions has the dialect for a peer the node knows at 4.0 or later corrects
     * its copy before connecting in the DSE 6 mode, and only then: with the mode off it keeps the version it had. The
     * peer does not listen, so the copy is observed without a handshake overwriting it.
     */
    @Test
    public void aStaleDialectIsCorrectedBeforeConnectingOnlyInDse6Mode() throws Throwable
    {
        for (boolean dse6 : new boolean[]{ true, false })
        {
            // bound but not listening for the whole test: connections to it are refused, and no other process takes
            // the port
            try (Socket notListening = new Socket())
            {
                notListening.bind(new InetSocketAddress(InetAddressAndPort.getByName("127.0.0.1").getAddress(), 0));
                InetAddressAndPort endpoint =
                    InetAddressAndPort.getByAddressOverrideDefaults(notListening.getLocalAddress(),
                                                                    notListening.getLocalPort());
                staleDialectBeforeConnecting(endpoint, dse6);
            }
        }
    }

    private static void staleDialectBeforeConnecting(InetAddressAndPort endpoint, boolean dse6) throws Throwable
    {
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        versions.set(endpoint, DSE_DIALECT);
        OutboundConnectionSettings template = new OutboundConnectionSettings(endpoint)
                                              .withDefaultReserveLimits()
                                              .withDefaults(ConnectionCategory.MESSAGING);
        ResourceLimits.Concurrent endpointReserve =
            new ResourceLimits.Concurrent(template.applicationSendQueueReserveEndpointCapacityInBytes);
        ResourceLimits.EndpointAndGlobal reserve =
            new ResourceLimits.EndpointAndGlobal(endpointReserve,
                                                 template.applicationSendQueueReserveGlobalCapacityInBytes);
        OutboundConnection outbound = new OutboundConnection(ConnectionType.SMALL_MESSAGES, template, reserve);
        try
        {
            if (dse6)
                dse6();
            else
                none();
            versions.set(endpoint, current_version);
            assertThat(outbound.messagingVersion()).as("the connection's copy").isEqualTo(DSE_DIALECT);
            outbound.enqueue(Message.out(Verb.ECHO_REQ, noPayload));
            if (dse6)
            {
                Util.spinAssertEquals(current_version, outbound::messagingVersion, 10);
            }
            else
            {
                // two attempts: the first one has certainly decided its version by the time the second one starts
                Util.spinAssertEquals(true, () -> outbound.connectionAttempts() >= 2, 30);
                assertThat(outbound.messagingVersion()).as("NONE").isEqualTo(DSE_DIALECT);
            }
        }
        finally
        {
            outbound.close(false).get(30, TimeUnit.SECONDS);
            versions.reset(endpoint);
        }
    }

    /** Assuming a version never replaces a known one and lowers the minimum like any version. */
    @Test
    public void assumingAVersion() throws Exception
    {
        dse6();
        InetAddressAndPort known = InetAddressAndPort.getByName("127.0.0.230:7000");
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.231:7000");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        try
        {
            versions.set(known, VERSION_40);
            assertThat(versions.assume(known, DSE_DIALECT)).isFalse();
            assertThat(versions.getRaw(known)).isEqualTo(VERSION_40);

            assertThat(versions.assume(unknown, DSE_DIALECT)).isTrue();
            assertThat(versions.getRaw(unknown)).isEqualTo(DSE_DIALECT);
            assertThat(versions.minClusterVersion).isEqualTo(DSE_DIALECT);
        }
        finally
        {
            versions.reset(known);
            versions.reset(unknown);
        }
    }
}
