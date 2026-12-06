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

package org.apache.cassandra.tools.nodetool;

import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.net.DseCompatRefusalsCounters;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class CompatStatusTest extends CQLTester
{
    @BeforeClass
    public static void setup() throws Exception
    {
        requireNetwork();
        startJMXServer();
    }

    @Test
    public void helpIsListed()
    {
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("help", "compatstatus");
        tool.assertOnCleanExit();
        assertThat(tool.getStdout()).contains("compatstatus").contains("compatibility");
    }

    @Test
    public void printsTheModeTheDsePeersAndTheRefusals()
    {
        DseCompatRefusalsCounters.clear();
        ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
        tool.assertOnCleanExit();
        // outside the DSE 6 mode no DSE peer is listed
        assertThat(tool.getStdout().split("\\R"))
        .containsExactly("Storage compatibility mode   : " + DatabaseDescriptor.getStorageCompatibilityMode().name(),
                         "DSE peers                    : 0",
                         "Requests refused (upgrade)   : 0");
    }

    @Test
    public void printsTheRefusalsByReason()
    {
        DseCompatRefusalsCounters.clear();
        try
        {
            ToolRunner.ToolResult none = ToolRunner.invokeNodetool("compatstatus");
            none.assertOnCleanExit();
            assertThat(none.getStdout()).contains("Requests refused (upgrade)   : 0");

            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("verb PING_REQ to a DSE 6 peer");
            DseCompatRefusals.refused("read with an index hint");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
            assertThat(lines).contains("Requests refused (upgrade)   : 3");
            assertThat(lines).contains(String.format("  %-45s %d", "read with an index hint", 1));
            assertThat(lines).contains(String.format("  %-45s %d", "verb PING_REQ to a DSE 6 peer", 2));
        }
        finally
        {
            DseCompatRefusalsCounters.clear();
        }
    }

    @Test
    public void printsTheRefusalsInDse6Mode()
    {
        StorageCompatibilityMode storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        DseCompatRefusalsCounters.clear();
        try
        {
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("repair");
            DseCompatRefusals.refused("schema change");
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            String out = tool.getStdout();
            assertThat(out).contains("Storage compatibility mode   : DSE_6_8");
            assertThat(out).contains("Requests refused (upgrade)   : 3");
            assertThat(out).containsPattern("repair +2");
            assertThat(out).containsPattern("schema change +1");
        }
        finally
        {
            DseCompatRefusalsCounters.clear();
            DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
        }
    }

    @Test
    public void listsTheDsePeersSeenInGossip() throws Exception
    {
        InetAddressAndPort dsePeer = InetAddressAndPort.getByName("127.0.0.44:7000");
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue("1024", 1));
        states.put(ApplicationState.RELEASE_VERSION, VersionedValue.unsafeMakeVersionedValue("4.0.0.6865", 4));
        states.put(ApplicationState.X_11_PADDING, VersionedValue.unsafeMakeVersionedValue("{\"dse_version\":\"6.8.65\",\"workload\":\"Cassandra\"}", 808));
        // a ring member: gossip evicts an endpoint without tokens ("fat client") after a second of silence
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), dsePeer);
        Gossiper.instance.endpointStateMap.put(dsePeer, new EndpointState(new HeartBeatState(1, 1), states));
        StorageCompatibilityMode storageModeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        // the DSE peers are listed in DSE 6 compatibility mode only
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            ToolRunner.ToolResult tool = ToolRunner.invokeNodetool("compatstatus");
            tool.assertOnCleanExit();
            List<String> lines = Arrays.asList(tool.getStdout().split("\\R"));
            assertThat(lines).contains("DSE peers                    : 1")
                             .contains(String.format("  %-45s %s", "127.0.0.44:7000",
                                                     "release 4.0.0.6865, NET_VERSION 1024, DSE 6.8.65"));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(storageModeBefore);
            Gossiper.instance.endpointStateMap.remove(dsePeer);
            StorageService.instance.getTokenMetadata().removeEndpoint(dsePeer);
        }
    }

    /**
     * The attribute itself, in the DSE modes and without them: a DSE node gossiping its DSE version is listed even
     * without a release or a DSE version in its {@code DSE_GOSSIP_STATE}, and so is a node at the pre-4.0 version,
     * gossiping a pre-4.0 version (DSE 5.1's 11) or none, while the DSE nodes that left the ring (decommissioned or
     * removed) and the nodes at 4.0 or later, gossiping their version or not, are not.
     */
    @Test
    public void dsePeersAttributeLeavesOutNodesThatLeftTheRing() throws Exception
    {
        InetAddressAndPort bare = InetAddressAndPort.getByName("127.0.0.48:7000");
        InetAddressAndPort left = InetAddressAndPort.getByName("127.0.0.49:7000");
        InetAddressAndPort removed = InetAddressAndPort.getByName("127.0.0.50:7000");
        InetAddressAndPort dse51 = InetAddressAndPort.getByName("127.0.0.51:7000");
        InetAddressAndPort atTheDialect = InetAddressAndPort.getByName("127.0.0.52:7000");
        InetAddressAndPort upgraded = InetAddressAndPort.getByName("127.0.0.53:7000");
        InetAddressAndPort current = InetAddressAndPort.getByName("127.0.0.54:7000");
        InetAddressAndPort[] peers = { bare, left, removed, dse51, atTheDialect, upgraded, current };
        gossip(bare, Map.of(ApplicationState.NET_VERSION, "1536", ApplicationState.X_11_PADDING, "{\"workload\":\"Cassandra\"}"));
        gossip(left, Map.of(ApplicationState.NET_VERSION, "1536", ApplicationState.STATUS_WITH_PORT, VersionedValue.STATUS_LEFT + ",0,0"));
        gossip(removed, Map.of(ApplicationState.NET_VERSION, "1024", ApplicationState.STATUS_WITH_PORT, VersionedValue.REMOVED_TOKEN + ",0,0"));
        gossip(dse51, Map.of(ApplicationState.NET_VERSION, String.valueOf(MessagingService.VERSION_3014)));
        gossip(atTheDialect, Map.of(ApplicationState.RELEASE_VERSION, "4.0.0.6865"));
        gossip(upgraded, Map.of(ApplicationState.RELEASE_VERSION, "5.0.7.0"));
        gossip(current, Map.of(ApplicationState.NET_VERSION, String.valueOf(MessagingService.current_version)));
        int minClusterVersionBefore = MessagingService.instance().versions.minClusterVersion;
        MessagingService.instance().versions.set(dse51, MessagingService.VERSION_3014);
        MessagingService.instance().versions.set(atTheDialect, MessagingService.VERSION_3014);
        MessagingService.instance().versions.set(upgraded, MessagingService.current_version);
        MessagingService.instance().versions.set(current, MessagingService.current_version);
        StorageCompatibilityMode modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            MessagingService.instance().versions.set(left, MessagingService.VERSION_3014);
            Map<String, String> listed = Map.of("127.0.0.48:7000", "release unknown, NET_VERSION 1536",
                                                "127.0.0.51:7000", "release unknown, NET_VERSION 11",
                                                "127.0.0.52:7000", "release 4.0.0.6865, NET_VERSION unknown");
            for (StorageCompatibilityMode mode : List.of(StorageCompatibilityMode.DSE_6_8,
                                                         StorageCompatibilityMode.DSE_5_1))
            {
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                assertThat(MessagingService.instance().getDsePeers()).as(mode.name())
                                                                     .containsExactlyInAnyOrderEntriesOf(listed);
            }

            // the same without a DSE mode, where these peers keep the upgrade in progress too
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(MessagingService.instance().getDsePeers())
            .containsOnlyKeys("127.0.0.48:7000", "127.0.0.51:7000", "127.0.0.52:7000");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
            for (InetAddressAndPort peer : peers)
            {
                MessagingService.instance().versions.reset(peer);
                Gossiper.instance.endpointStateMap.remove(peer);
                StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            }
            MessagingService.instance().versions.minClusterVersion = minClusterVersionBefore;
        }
    }

    /** A gossip state of {@code peer} with the given values, for a ring member (gossip evicts an endpoint without tokens). */
    private static void gossip(InetAddressAndPort peer, Map<ApplicationState, String> values)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        int version = 1;
        for (Map.Entry<ApplicationState, String> e : values.entrySet())
            states.put(e.getKey(), VersionedValue.unsafeMakeVersionedValue(e.getValue(), version++));
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), peer);
        Gossiper.instance.endpointStateMap.put(peer, new EndpointState(new HeartBeatState(1, 1), states));
    }
}
