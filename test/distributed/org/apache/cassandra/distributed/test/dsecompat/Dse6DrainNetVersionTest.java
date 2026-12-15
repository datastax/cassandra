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
import java.net.UnknownHostException;
import java.util.UUID;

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
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.CassandraRelevantProperties.UNSAFE_SYSTEM;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.DSE_NODE;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.formerDseNodes;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A drain in the DSE 6 mode gossips the DSE version of the live DSE peers as {@code NET_VERSION}, so that a DSE peer
 * dials the node at that version if it comes back as DSE; a peer of this software ignores that version.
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
    public void aDrainGossipsTheDseVersionOfTheDsePeersWhichAPeerOfThisSoftwareIgnores() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            String dseRelease = DseVersion.DSE_6_9_26.releaseVersion;
            // node 1 gossips a live DSE 6.9.26 node
            cluster.get(1).runOnInstance(() -> Gossiper.runInGossipStageBlocking(() -> {
                try
                {
                    InetAddressAndPort dseNode = InetAddressAndPort.getByName(DSE_NODE);
                    Gossiper.instance.initializeNodeUnsafe(dseNode, UUID.randomUUID(), 1536, 1);
                    VersionedValue release = StorageService.instance.valueFactory.releaseVersion(dseRelease);
                    Gossiper.instance.getEndpointStateForEndpoint(dseNode)
                                     .addApplicationState(ApplicationState.RELEASE_VERSION, release);
                }
                catch (UnknownHostException e)
                {
                    throw new RuntimeException(e);
                }
            }));

            cluster.get(1).nodetoolResult("drain").asserts().success();
            assertThat(cluster.get(1).logs().grep("Gossiping NET_VERSION 1536 before the shutdown").getResult())
            .hasSize(1);

            // node 2 got it, and keeps the version of node 1 at 12 and node 1 out of its DSE peers
            InetSocketAddress node1 = cluster.get(1).broadcastAddress();
            cluster.get(2).runOnInstance(() -> {
                InetAddressAndPort drained = InetAddressAndPort.getByAddress(node1);
                assertThat(DsePeers.gossipedNetVersion(Gossiper.instance.getEndpointStateForEndpoint(drained)))
                .isEqualTo(1536);
                assertThat(MessagingService.instance().versions.get(drained))
                .isEqualTo(MessagingService.current_version);
                assertThat(DsePeers.knownDsePeers()).doesNotContain(drained);
            });

            // the flush of the in-JVM shutdown fails on a drained node: skip it
            try (WithProperties properties = new WithProperties().set(UNSAFE_SYSTEM, true))
            {
                cluster.get(1).shutdown().get();
            }
        }
    }
}
