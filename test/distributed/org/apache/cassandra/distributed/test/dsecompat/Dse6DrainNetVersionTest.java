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

package org.apache.cassandra.distributed.test.dsecompat;

import java.net.InetSocketAddress;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.UNSAFE_SYSTEM;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.formerDseNodes;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A drain in the DSE 6 mode sends the DSE version of the live DSE peers, as its {@code NET_VERSION}, straight to each
 * of them before it announces the shutdown, so that a DSE peer dials the node at that version if it comes back as DSE.
 * Node 2 stands in for a DSE peer of node 1: node 1 sees it gossip a DSE 6 release and version. The gossip rounds
 * between the two nodes and the shutdown announcement to node 2 are dropped, so node 2 can only have the version from
 * the message sent to it. Node 2, a node of this software, ignores that version.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6DrainNetVersionTest extends TestBaseImpl
{
    /** See {@link Dse6GuardsTest}: the mode sets a system property the in-JVM instances share. */
    private WithProperties trieIndexFormatVersion;

    @Before
    public void setSystemProperties()
    {
        trieIndexFormatVersion = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
    }

    @After
    public void restoreSystemProperties()
    {
        trieIndexFormatVersion.close();
    }

    @Test
    public void aDrainSendsTheDseVersionToEachDsePeerBeforeTheShutdown() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            drainWithNode2AsADsePeer(cluster);
            assertThat(cluster.get(1).logs().grep("Sent NET_VERSION 1536 to the live DSE peers \\[.*\\] before the " +
                                                  "shutdown, and each took it").getResult()).hasSize(1);
            assertNode2HasTheDseVersionOfNode1(cluster);
            shutdownDrained(cluster);
        }
    }

    @Test
    public void aDsePeerThatDoesNotAnswerIsReported() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            cluster.filters().verbs(Verb.ECHO_REQ.id).from(1).to(2).drop();
            drainWithNode2AsADsePeer(cluster);
            assertThat(cluster.get(1).logs().grep("Sent NET_VERSION 1536 to the live DSE peers \\[.*\\] before the " +
                                                  "shutdown, and \\[.*\\] did not confirm it").getResult()).hasSize(1);
            assertThat(cluster.get(1).logs().grep("and each took it").getResult()).isEmpty();
            assertNode2HasTheDseVersionOfNode1(cluster);
            shutdownDrained(cluster);
        }
    }

    private static void drainWithNode2AsADsePeer(Cluster cluster)
    {
        InetSocketAddress node2 = cluster.get(2).broadcastAddress();
        String dseRelease = DseVersion.DSE_6_9_26.releaseVersion;
        cluster.get(1).runOnInstance(() -> Gossiper.runInGossipStageBlocking(() -> {
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(InetAddressAndPort.getByAddress(node2));
            // below the versions node 2 gossips: node 1 does not ask node 2 for them again
            state.addApplicationState(ApplicationState.RELEASE_VERSION,
                                      VersionedValue.unsafeMakeVersionedValue(dseRelease, 1));
            state.addApplicationState(ApplicationState.NET_VERSION, VersionedValue.unsafeMakeVersionedValue("1536", 1));
        }));
        cluster.filters().verbs(Verb.GOSSIP_DIGEST_SYN.id).from(1).to(2).drop();
        cluster.filters().verbs(Verb.GOSSIP_DIGEST_SYN.id).from(2).to(1).drop();
        cluster.filters().verbs(Verb.GOSSIP_SHUTDOWN.id).from(1).to(2).drop();
        cluster.get(1).nodetoolResult("drain").asserts().success();
    }

    /** Node 2 has node 1's DSE version, keeps node 1 at 12 and out of its DSE peers. */
    private static void assertNode2HasTheDseVersionOfNode1(Cluster cluster)
    {
        InetSocketAddress node1 = cluster.get(1).broadcastAddress();
        cluster.get(2).runOnInstance(() -> {
            InetAddressAndPort drained = InetAddressAndPort.getByAddress(node1);
            assertThat(DsePeers.gossipedNetVersion(Gossiper.instance.getEndpointStateForEndpoint(drained)))
            .isEqualTo(1536);
            assertThat(MessagingService.instance().versions.get(drained)).isEqualTo(MessagingService.current_version);
            assertThat(DsePeers.knownDsePeers()).doesNotContain(drained);
        });
    }

    /** The flush of the in-JVM shutdown fails on a drained node: skipped. */
    private static void shutdownDrained(Cluster cluster) throws Exception
    {
        try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, true))
        {
            cluster.get(1).shutdown().get();
        }
    }
}
