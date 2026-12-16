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
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The repairs an operator runs on a cluster laid out as in production: two datacenters of two nodes, nodes 1 and 2 in
 * dc1 and 3 and 4 in dc2, each with four tokens, and the test keyspace replicated with NetworkTopologyStrategy
 * {dc1: 2, dc2: 2}, so that every node replicates every token. A second keyspace, {dc1: 2, dc2: 1}, has the nodes of dc2
 * replicate about half the ring each.
 */
public class RepairCoveredPurgeMultiDcTest extends RepairCoveredPurgeTestBase
{
    private static final String HALF_RING_IN_DC2 = "half_ring_in_dc2";

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        startCluster(builder -> builder.withNodes(4)
                                       .withTokenCount(4)
                                       .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4, 4))
                                       .withNodeIdTopology(NetworkTopology.networkTopology(4, node -> dcAndRack(node <= 2 ? "dc1" : "dc2", "rack1"))));
        cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 2}"));
        cluster.schemaChange("CREATE KEYSPACE " + HALF_RING_IN_DC2 + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2, 'dc2': 1}");
    }

    @Test
    public void parallelRepairRecordsOnEveryNodeAndConverges() throws InterruptedException
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);

        repair(1, "-full", KEYSPACE, table);

        assertCoversDeletion(table, deletedBySec, 1, 2, 3, 4);
        compactAndAssertPurged(table, 4, 3, 2, 1);
    }

    @Test
    public void dcParallelRepairRecordsOnEveryNode() throws InterruptedException
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);

        repair(1, "-full", "-dcpar", KEYSPACE, table);

        assertCoversDeletion(table, deletedBySec, 1, 2, 3, 4);
        compactAndAssertPurged(table, 1, 2, 3, 4);
    }

    @Test
    public void repairOfOneDcRecordsNothing() throws InterruptedException
    {
        String table = createTable(true);
        missDeletion(table);

        repair(1, "-full", "-dc", "dc1", KEYSPACE, table);

        assertNothingRecorded(table, 1, 2, 3, 4);
    }

    @Test
    public void repairOfLocalDcRecordsNothing() throws InterruptedException
    {
        String table = createTable(true);
        missDeletion(table);

        repair(3, "-full", "-local", KEYSPACE, table);

        assertNothingRecorded(table, 1, 2, 3, 4);
    }

    /**
     * Node 3 replicates about half the ring, so its sstables of a table span ranges it does not replicate: whole-sstable
     * expiry there goes by the ranges it replicates, which its own full repair covers.
     */
    @Test
    public void fullyExpiredSSTableDroppedOnNodeReplicatingPartOfRing() throws InterruptedException
    {
        String table = createTable(HALF_RING_IN_DC2, true);
        cluster.get(3).nodetool("disableautocompaction", HALF_RING_IN_DC2, table);
        for (int k = 0; k < 100; k++)
            cluster.coordinator(1).execute("INSERT INTO " + HALF_RING_IN_DC2 + '.' + table + " (k, v) VALUES (?, ?) USING TTL 1",
                                           ConsistencyLevel.ALL, k, k);
        cluster.forEach(node -> node.flush(HALF_RING_IN_DC2));
        // past the TTL and gc_grace_seconds, and earlier than the time the repair below fixes its data at
        TimeUnit.SECONDS.sleep(3);

        assertTrue("no sstable of node3 spans a range it does not replicate", spansRangeNotReplicated(3, table));
        int sstables = halfRingSSTableCount(3, table);
        assertEquals("node3 found sstables fully expired before any repair", 0, fullyExpiredCount(3, table));

        repair(3, "-full", HALF_RING_IN_DC2, table);

        assertEquals("node3 did not find every sstable fully expired", sstables, fullyExpiredCount(3, table));
        cluster.get(3).forceCompact(HALF_RING_IN_DC2, table);
        assertEquals(0, halfRingSSTableCount(3, table));
    }

    /**
     * @return whether one of the sstables of the table on the node spans a ring range of the keyspace that the node does
     * not replicate
     */
    private static boolean spansRangeNotReplicated(int node, String table)
    {
        return cluster.get(node).callOnInstance(() -> {
            Set<Range<Token>> replicated = new HashSet<>(StorageService.instance.getLocalReplicas(HALF_RING_IN_DC2).ranges());
            List<Token> ringTokens = StorageService.instance.getTokenMetadata().sortedTokens();
            for (SSTableReader sstable : Keyspace.open(HALF_RING_IN_DC2).getColumnFamilyStore(table).getLiveSSTables())
            {
                Token first = sstable.getFirst().getToken();
                Token last = sstable.getLast().getToken();
                for (int i = 0; i < ringTokens.size(); i++)
                {
                    Token right = ringTokens.get(i);
                    Range<Token> range = new Range<>(ringTokens.get(i == 0 ? ringTokens.size() - 1 : i - 1), right);
                    if (!replicated.contains(range) && first.compareTo(right) < 0 && right.compareTo(last) < 0)
                        return true;
                }
            }
            return false;
        });
    }

    private static int fullyExpiredCount(int node, String table)
    {
        return cluster.get(node).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(HALF_RING_IN_DC2).getColumnFamilyStore(table);
            return CompactionController.getFullyExpiredSSTables(cfs, cfs.getLiveSSTables(), overlapping -> Collections.emptySet(),
                                                                cfs.gcBefore(FBUtilities.nowInSeconds())).size();
        });
    }

    private static int halfRingSSTableCount(int node, String table)
    {
        return cluster.get(node).callOnInstance(() -> Keyspace.open(HALF_RING_IN_DC2).getColumnFamilyStore(table).getLiveSSTables().size());
    }
}
