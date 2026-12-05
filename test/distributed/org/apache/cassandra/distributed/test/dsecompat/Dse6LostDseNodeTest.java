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

import java.net.UnknownHostException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.NetworkTopology.singleDcNetworkTopology;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.SUBNET;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.assertRefused;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.formerDseNodes;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A DSE 6 node lost for good during the upgrade, a gossip state injected on node 1 as a ring member that is down (the
 * in-JVM nodes of HCD 1.2 run without gossip): in {@code DSE_6} mode removenode stays refused and assassinate removes
 * it; once every node runs without the mode, a node without the mode replaces it.
 */
public class Dse6LostDseNodeTest extends TestBaseImpl
{
    /** A DSE node lost for good: a ring member that exists only in the gossip state injected on node 1, convicted down. */
    private static final String LOST_DSE_NODE = "127.0.10.98:7012";
    /** The NET_VERSION a DSE 6.8 node gossips. */
    private static final int DSE_NET_VERSION = 1536;

    /** As in {@link Dse6GuardsTest}: the trie version of the mode is a JVM-wide property. */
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

    /** removenode of the lost DSE 6 node is refused; assassinate, which streams nothing, removes it with a WARN. */
    @Test
    public void aLostDseNodeIsAssassinatedDuringTheUpgrade() throws Throwable
    {
        try (Cluster cluster = formerDseNodes(2, builder -> {}))
        {
            IInvokableInstance node = cluster.get(1);
            String hostId = UUID.randomUUID().toString();
            node.runOnInstance(() -> injectRingMember(LOST_DSE_NODE, hostId, 0L));
            awaitStatus(node, "DN", address(LOST_DSE_NODE));
            String listed = "(?m)^  /?" + Pattern.quote(LOST_DSE_NODE) + " ";
            assertThat(node.nodetoolResult("compatstatus").getStdout()).containsPattern(listed);

            assertRefused(node.nodetoolResult("removenode", hostId), "removenode is refused while the DSE 6 upgrade");
            node.nodetoolResult("assassinate", LOST_DSE_NODE).asserts().success();
            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> !node.nodetoolResult("status").getStdout().contains(address(LOST_DSE_NODE)));
            String warned = "assassinate of /" + LOST_DSE_NODE + " during the DSE upgrade";
            assertThat(node.logs().grep(Pattern.quote(warned)).getResult()).hasSize(1);
            String out = node.nodetoolResult("compatstatus").getStdout();
            assertThat(out).contains("Requests refused (upgrade)   : 1\n");
            assertThat(out).containsPattern("  removenode +1\n");
            assertThat(out).doesNotContainPattern(listed);
        }
    }

    /**
     * Once every node runs without the mode, a node without the mode replaces a DSE 6 node lost for good (its gossip
     * state injected on node 1 as a ring member that is down, which keeps the upgrade in progress there): its shadow
     * round does not count the replaced node, and no other DSE 6 node is in gossip, so it takes over the tokens of the
     * lost node and streams their data from node 1. The other guarded operations stay refused on node 1.
     */
    @Test
    public void aNodeWithoutTheModeReplacesALostDseNode() throws Throwable
    {
        // the storage port of every node, the one of the lost node too (a replacement names the replaced node by its
        // address, at its own storage port)
        try (Cluster cluster = init(Cluster.build(1).withSubnet(SUBNET)
                                           .withTokenSupplier(evenlyDistributedTokens(4, 1))
                                           .withNodeIdTopology(singleDcNetworkTopology(4, "dc0", "rack0"))
                                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                             .set("storage_compatibility_mode", "UPGRADING"))
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            String hostId = UUID.randomUUID().toString();
            node.runOnInstance(() -> injectRingMember(LOST_DSE_NODE, hostId, 12345L));
            awaitStatus(node, "DN", address(LOST_DSE_NODE));
            // the upgrade is in progress on node 1, without the mode, because of the lost DSE 6 node
            assertRefused(node.nodetoolResult("move", "1"),
                          "move is refused while the DSE 6 upgrade is in progress (storage_compatibility_mode: " +
                          "UPGRADING, but DSE 6 peers are in the cluster: [/" + LOST_DSE_NODE + "])");

            IInstanceConfig replacement = cluster.newInstanceConfig();
            replacement.set("auto_bootstrap", true);
            IInvokableInstance replacing = cluster.bootstrap(replacement);
            try (WithProperties properties = new WithProperties().set(REPLACE_ADDRESS, LOST_DSE_NODE))
            {
                replacing.startup(cluster);
            }
            String address = replacing.broadcastAddress().getAddress().getHostAddress();
            awaitStatus(node, "UN", address);
            await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
                   .until(() -> !node.nodetoolResult("status").getStdout().contains(address(LOST_DSE_NODE)));
            assertThat(replacing.callOnInstance(() -> StorageService.instance.getTokens().toString())).isEqualTo("[12345]");
        }
    }

    /**
     * Adds a DSE 6.8 node to the gossip state of this instance as a ring member that never answers (its address has no
     * node), marked down as the failure detector marks a node lost for good.
     */
    private static void injectRingMember(String address, String hostId, long token)
    {
        try
        {
            InetAddressAndPort endpoint = InetAddressAndPort.getByName(address);
            VersionedValue.VersionedValueFactory values = StorageService.instance.valueFactory;
            Collection<Token> tokens = Collections.singleton(new Murmur3Partitioner.LongToken(token));
            Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
            states.put(ApplicationState.NET_VERSION, values.networkVersion(DSE_NET_VERSION));
            states.put(ApplicationState.HOST_ID, values.hostId(UUID.fromString(hostId)));
            states.put(ApplicationState.RELEASE_VERSION, values.releaseVersion("4.0.0.6865"));
            states.put(ApplicationState.DC, values.datacenter(DatabaseDescriptor.getLocalDataCenter()));
            states.put(ApplicationState.RACK, values.rack(DatabaseDescriptor.getEndpointSnitch().getLocalRack()));
            states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, values.internalAddressAndPort(endpoint));
            states.put(ApplicationState.RPC_ADDRESS, values.rpcaddress(endpoint.getAddress()));
            states.put(ApplicationState.TOKENS, values.tokens(tokens));
            states.put(ApplicationState.STATUS_WITH_PORT, values.normal(tokens));
            states.put(ApplicationState.STATUS, values.normal(tokens));
            EndpointState state = new EndpointState(new HeartBeatState(1, 1), states);
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.applyStateLocally(Collections.singletonMap(endpoint, state)));
            // its echo is never answered (?N in nodetool status): convicted as a node that stopped answering is
            Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.markDead(endpoint, Gossiper.instance.getEndpointStateForEndpoint(endpoint)));
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static String address(String addressAndPort)
    {
        return addressAndPort.substring(0, addressAndPort.lastIndexOf(':'));
    }

    /** Waits until {@code nodetool status} of {@code node} shows {@code address} (without port) in {@code status}. */
    private static void awaitStatus(IInvokableInstance node, String status, String address)
    {
        String line = "(?m)^" + status + " +" + Pattern.quote(address) + "\\b";
        await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS)
               .untilAsserted(() -> assertThat(node.nodetoolResult("status").getStdout()).containsPattern(line));
    }
}
