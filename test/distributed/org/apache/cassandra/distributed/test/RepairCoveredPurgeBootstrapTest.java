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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.locator.PendingRangeMaps;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.repair.purge.RepairPurgeHistory;
import org.apache.cassandra.service.StorageService;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * A node bootstrapping into the ranges a repair covered: the repair stops covering them, on every node, until a repair
 * with their new replicas does. Its own cluster, as the node stays in the ring.
 */
public class RepairCoveredPurgeBootstrapTest extends RepairCoveredPurgeTestBase
{
    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        // room for a fourth node in the ring and in the topology
        startCluster(builder -> builder.withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4, builder.getTokenCount()))
                                       .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0")));
    }

    @Test
    public void bootstrapUncoversRange()
    {
        String table = createTable(true);
        long beforeRepairSec = nowInSec();
        repair(1, "-full", KEYSPACE, table);

        // the one job of the repair covered the whole ring, the same on every node
        long repairedBefore = repairedBefore(1, table);
        assertTrue("node1 recorded no repair", repairedBefore >= beforeRepairSec);
        for (int node = 1; node <= 3; node++)
        {
            assertEquals(repairedBefore, repairedBefore(node, table));
            assertEquals(repairedBefore, coveredBefore(node, table));
        }

        IInvokableInstance node4 = ClusterUtils.addInstance(cluster, cluster.get(1).config(), config -> config.set("auto_bootstrap", true));
        node4.startup(cluster);
        for (IInvokableInstance node : cluster)
            awaitJoined(node, node4);

        // the ring ranges node4 now replicates have new replicas, the others keep theirs
        String taken = null;
        String kept = null;
        for (String token : ClusterUtils.getTokenMetadataTokens(cluster.get(1)))
        {
            if (replicasOf(token).contains(4))
                taken = token;
            else
                kept = token;
        }
        assertNotNull("node4 replicates no ring range", taken);
        assertNotNull("node4 replicates every ring range", kept);

        // the history keeps the entry, but it covers nothing on any node where the replicas changed
        for (int node = 1; node <= 3; node++)
        {
            assertEquals(repairedBefore, repairedBefore(node, table, taken));
            assertEquals(repairedBefore, repairedBefore(node, table, kept));
            assertEquals(repairedBefore, coveredBefore(node, table, kept));
        }
        for (int node = 1; node <= 4; node++)
            assertEquals("node" + node + " covers a range node4 took", RepairPurgeHistory.NEVER, coveredBefore(node, table, taken));

        // a repair with node4 covers it again on its replicas
        long beforeSecondRepairSec = nowInSec();
        repair(4, "-full", KEYSPACE, table);
        for (int node : replicasOf(taken))
            assertTrue("node" + node + " does not cover a range node4 repaired", coveredBefore(node, table, taken) >= beforeSecondRepairSec);
    }

    /**
     * Waits for the node to see the joined node in the ring, and no pending range left from its bootstrap.
     */
    private static void awaitJoined(IInvokableInstance node, IInvokableInstance joined)
    {
        ClusterUtils.awaitRingJoin(node, joined);
        await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
            PendingRangeMaps pending = StorageService.instance.getTokenMetadata().getPendingRanges(KEYSPACE);
            return pending == null || !pending.iterator().hasNext();
        }));
    }

    /**
     * @return the nodes that are the natural replicas of the token, as node1 sees them
     */
    private static Set<Integer> replicasOf(String token)
    {
        List<String> addresses = cluster.get(1).callOnInstance(() -> {
            Token parsed = DatabaseDescriptor.getPartitioner().getTokenFactory().fromString(token);
            List<String> replicas = new ArrayList<>();
            for (Replica replica : Keyspace.open(KEYSPACE).getReplicationStrategy().getNaturalReplicasForToken(parsed))
                replicas.add(replica.endpoint().getHostAddress(false));
            return replicas;
        });
        Set<Integer> nodes = new HashSet<>();
        for (int node = 1; node <= cluster.size(); node++)
        {
            if (addresses.contains(host(node)))
                nodes.add(node);
        }
        return nodes;
    }
}
