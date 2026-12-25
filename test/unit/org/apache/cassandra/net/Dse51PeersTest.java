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

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dsecompat.Dse51Fixtures;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.GossipState;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.DseUpgradeGuards;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The DSE 5.1 peers in the DSE 5.1 compatibility mode: a peer gossiping the {@code NET_VERSION} 11 of DSE 5.1 is
 * recorded at that version and is a known DSE peer, without the WARN the DSE 6 mode logs for a pre-4.0 peer; one
 * gossiping 4.0 or later is not. Without a DSE mode a peer at 10 or 11 is one only when its gossip shows a DSE 5.1
 * release. The states are those DSE 5.1.51 nodes gossiped ({@link Dse51Fixtures#gossipInfo}).
 */
public class Dse51PeersTest
{
    private static final Dse51Fixtures DSE51 = DseFixtures.dse51();
    private static final String BOOTSTRAP = "bootstrapping a new node";
    private static InetAddressAndPort node1;
    private static InetAddressAndPort node2;

    private StorageCompatibilityMode modeBefore;
    private final Logger logger = (Logger) LoggerFactory.getLogger(DsePeers.class);
    private final ListAppender<ILoggingEvent> appender = new ListAppender<>();

    @BeforeClass
    public static void init() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        node1 = InetAddressAndPort.getByName("127.0.51.11");
        node2 = InetAddressAndPort.getByName("127.0.51.12");
    }

    @Before
    public void dse51Mode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        appender.start();
        logger.addAppender(appender);
    }

    @After
    public void restore()
    {
        logger.detachAppender(appender);
        for (InetAddressAndPort node : List.of(node1, node2))
        {
            Gossiper.instance.endpointStateMap.remove(node);
            MessagingService.instance().versions.reset(node);
        }
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void aPeerGossipingTheNetVersionOfDse51IsAKnownDsePeer() throws Exception
    {
        EndpointState state = capturedState(node1);
        String netVersion = state.getApplicationState(ApplicationState.NET_VERSION).value;
        assertThat(netVersion).isEqualTo("11");
        Gossiper.instance.endpointStateMap.put(node1, state);
        DseDialectVersions.recordGossipedNetVersion(node1, netVersion);

        assertThat(MessagingService.instance().versions.getRaw(node1)).isEqualTo(MessagingService.VERSION_3014);
        assertThat(DsePeers.knownDsePeers()).containsExactly(node1);
        assertThat(MessagingService.instance().getDsePeers().get(node1.getHostAddressAndPort()))
        .startsWith("release " + Dse51Fixtures.RELEASE_VERSION + ", NET_VERSION 11");
        assertThat(warnings()).isEmpty();

        // an upgraded peer gossips 4.0 or later
        DseDialectVersions.recordGossipedNetVersion(node2, String.valueOf(MessagingService.current_version));
        assertThat(DsePeers.knownDsePeers()).containsExactly(node1);
    }

    @Test
    public void noDsePeerKnownAtStartupIsWarned()
    {
        DsePeers.warnIfNoneKnownAtStartup();
        assertThat(warnings())
        .containsExactly("No DSE peers found: once every node runs this software, delete the DSE upgrade marker " +
                         DseUpgradeMarker.path() + " and restart the node with storage_compatibility_mode UPGRADING");
        appender.list.clear();
        MessagingService.instance().versions.set(node1, MessagingService.VERSION_3014);
        DsePeers.warnIfNoneKnownAtStartup();
        assertThat(warnings()).isEmpty();
    }

    /**
     * Without a DSE mode a peer at 10 or 11 is a DSE peer, for the guards and compatstatus, only when its gossip shows
     * a DSE 5.1 release, a {@code RELEASE_VERSION} 3.11.3.x or a {@code dse_version} 5.1.x: a node of this software
     * started with {@code -Dds.current_messaging_version} at 10 or 11 gossips that version too.
     */
    @Test
    public void withoutTheModeAPeerAt10Or11IsADsePeerOnlyWithADse51Release() throws Exception
    {
        EndpointState captured = capturedState(node1);
        VersionedValue dse51Release = captured.getApplicationState(ApplicationState.RELEASE_VERSION);
        VersionedValue dse51State = captured.getApplicationState(ApplicationState.X_11_PADDING);
        VersionedValue ownRelease = VersionedValue.unsafeMakeVersionedValue(FBUtilities.getReleaseVersionString(), 4);
        for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.NONE,
                                                     StorageCompatibilityMode.UPGRADING))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014 })
            {
                String as = mode + ", version " + version;
                MessagingService.instance().versions.set(node1, version);

                EndpointState thisSoftware = stateAt(version, ApplicationState.RELEASE_VERSION, ownRelease);
                Gossiper.instance.endpointStateMap.put(node1, thisSoftware);
                assertThat(DsePeers.knownDsePeers()).as(as).isEmpty();
                assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD)).as(as).isNull();
                assertThat(MessagingService.instance().getDsePeers()).as(as).isEmpty();
                DseUpgradeGuards.refuseJoinWithDsePeersInGossip(Map.of(node1, thisSoftware), BOOTSTRAP);

                for (EndpointState dse51 : List.of(stateAt(version, ApplicationState.RELEASE_VERSION, dse51Release),
                                                   stateAt(version, ApplicationState.X_11_PADDING, dse51State)))
                {
                    Gossiper.instance.endpointStateMap.put(node1, dse51);
                    assertThat(DsePeers.knownDsePeers()).as(as).containsExactly(node1);
                    assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD)).as(as).isNotNull();
                    assertThat(MessagingService.instance().getDsePeers())
                    .as(as)
                    .containsOnlyKeys(node1.getHostAddressAndPort());
                    assertThatThrownBy(() -> DseUpgradeGuards.refuseJoinWithDsePeersInGossip(Map.of(node1, dse51),
                                                                                             BOOTSTRAP))
                    .as(as)
                    .isInstanceOf(ConfigurationException.class)
                    .hasMessageContaining("refuses " + BOOTSTRAP);
                }
            }
        }
    }

    /** Without a DSE mode a DSE 5.1 peer known only from gossip, before its version is recorded, is a DSE peer. */
    @Test
    public void withoutTheModeADse51PeerInGossipOnlyIsADsePeer() throws Exception
    {
        Gossiper.instance.endpointStateMap.put(node1, capturedState(node1));
        for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.NONE,
                                                     StorageCompatibilityMode.UPGRADING))
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertThat(MessagingService.instance().versions.getRawIfKnown(node1)).isNull();
            assertThat(DsePeers.knownDsePeers()).as(mode.name()).containsExactly(node1);
            assertThat(DseUpgradeGuards.refusalWhileUpgrading(DseUpgradeGuards.BULK_LOAD)).as(mode.name()).isNotNull();
            assertThat(MessagingService.instance().getDsePeers())
            .as(mode.name())
            .containsOnlyKeys(node1.getHostAddressAndPort());
        }
    }

    /**
     * In {@code DSE_5_1} a DSE 5.1 peer known only from gossip, before its version is recorded, is a DSE peer: it
     * gossips 11 and the {@code RELEASE_VERSION} of DSE 5.1. A node of this software gossips 11 and the
     * {@code dse_version} of DSE 5.1 too, with its own release.
     */
    @Test
    public void aDse51PeerInGossipOnlyIsADsePeer() throws Exception
    {
        EndpointState dse51 = capturedState(node1);
        Gossiper.instance.endpointStateMap.put(node1, dse51);
        assertThat(MessagingService.instance().versions.getRawIfKnown(node1)).isNull();
        assertThat(DsePeers.knownDsePeers()).containsExactly(node1);
        assertThat(MessagingService.instance().getDsePeers())
        .containsOnlyKeys(node1.getHostAddressAndPort());

        VersionedValue ownRelease = VersionedValue.unsafeMakeVersionedValue(FBUtilities.getReleaseVersionString(), 4);
        EndpointState thisSoftware = stateAt(MessagingService.VERSION_3014, ApplicationState.RELEASE_VERSION,
                                             ownRelease);
        thisSoftware.addApplicationState(ApplicationState.X_11_PADDING,
                                         dse51.getApplicationState(ApplicationState.X_11_PADDING));
        Gossiper.instance.endpointStateMap.put(node2, thisSoftware);
        assertThat(DsePeers.knownDsePeers()).containsExactly(node1);
        assertThat(MessagingService.instance().getDsePeers()).containsOnlyKeys(node1.getHostAddressAndPort());
    }

    /** A peer recorded at the version of DSE 5.1 is listed by compatstatus before its gossip state reaches this node. */
    @Test
    public void aDsePeerWithoutGossipStateIsListed()
    {
        MessagingService.instance().versions.set(node1, MessagingService.VERSION_3014);
        assertThat(Gossiper.instance.getEndpointStateForEndpoint(node1)).isNull();
        assertThat(DsePeers.knownDsePeers()).containsExactly(node1);
        assertThat(MessagingService.instance().getDsePeers())
        .containsExactly(Map.entry(node1.getHostAddressAndPort(), "release unknown, NET_VERSION unknown"));
    }

    /** A peer gossiping {@code NET_VERSION} {@code version} and {@code state} as {@code value}. */
    private static EndpointState stateAt(int version, ApplicationState state, VersionedValue value)
    {
        EndpointState endpointState = new EndpointState(new HeartBeatState(1, 1));
        endpointState.addApplicationState(ApplicationState.NET_VERSION,
                                          VersionedValue.unsafeMakeVersionedValue(String.valueOf(version), 1));
        endpointState.addApplicationState(state, value);
        return endpointState;
    }

    /** The endpoint state a DSE 5.1.51 node gossiped, as node 1 printed it, but its tokens, which it hides. */
    private static EndpointState capturedState(InetAddressAndPort node) throws Exception
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (GossipState state : DSE51.gossipStates(DSE51.gossipInfo(1), '/' + node.getHostAddress(false)))
            if (!state.name.equals("TOKENS"))
                states.put(ApplicationState.valueOf(state.name),
                           VersionedValue.unsafeMakeVersionedValue(state.value, state.version));
        return new EndpointState(new HeartBeatState(1, 1), states);
    }

    private List<String> warnings()
    {
        List<String> warnings = new ArrayList<>();
        for (ILoggingEvent event : appender.list)
            if (event.getLevel() == Level.WARN)
                warnings.add(event.getFormattedMessage());
        return warnings;
    }
}
