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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import com.google.common.collect.ObjectArrays;
import org.junit.AfterClass;
import org.junit.Before;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.repair.purge.RepairPurgeHistory;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPAIR_PURGE_COVERAGE_MARGIN_SECONDS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The cluster, the missed deletion and the inspection of each node that the end-to-end tests of
 * only_purge_repair_covered_tombstones share.
 * <p>
 * The missed deletion is the reported one: node1 has a row and its deletion, node3 the row only, node2 neither, and the
 * deletion is past gc_grace_seconds when the repair runs.
 */
public abstract class RepairCoveredPurgeTestBase extends TestBaseImpl
{
    protected static final int KEY = 1;

    protected static Cluster cluster;
    private static WithProperties properties;
    private static final AtomicInteger tables = new AtomicInteger();

    /**
     * Starts three nodes with repair_covered_tombstone_purge_enabled on, each replicating every token.
     */
    protected static void startCluster() throws IOException
    {
        startCluster(builder -> {});
    }

    /**
     * As {@link #startCluster()}, with the builder customized before the cluster starts, which may change the number of
     * nodes and their topology.
     */
    protected static void startCluster(Consumer<Cluster.Builder> customization) throws IOException
    {
        // no clock skew between the nodes of one JVM, so that the repair covers deletions up to when its data was fixed
        properties = new WithProperties().set(REPAIR_PURGE_COVERAGE_MARGIN_SECONDS, 0);
        Cluster.Builder builder = Cluster.build(3)
                                         .withConfig(config -> config.set("repair_covered_tombstone_purge_enabled", true)
                                                                     .set("hinted_handoff_enabled", false)
                                                                     .with(NETWORK, GOSSIP));
        customization.accept(builder);
        cluster = init(builder.start());
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (cluster != null)
            cluster.close();
        if (properties != null)
            properties.close();
    }

    @Before
    public void allNodesUpWithFlagOn()
    {
        cluster.filters().reset();
        for (IInvokableInstance node : cluster)
        {
            if (node.isShutdown())
                node.startup();
        }
        for (IInvokableInstance node : cluster)
        {
            ClusterUtils.awaitRingHealthy(node);
            node.runOnInstance(() -> DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(true));
        }
    }

    protected static String createTable(boolean onlyPurgeRepairCovered)
    {
        return createTable(KEYSPACE, onlyPurgeRepairCovered);
    }

    protected static String createTable(String keyspace, boolean onlyPurgeRepairCovered)
    {
        String table = "tbl" + tables.incrementAndGet();
        String compaction = onlyPurgeRepairCovered
                            ? " AND compaction = {'class': 'SizeTieredCompactionStrategy', 'only_purge_repair_covered_tombstones': 'true'}"
                            : "";
        cluster.schemaChange("CREATE TABLE " + keyspace + '.' + table + " (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 1" + compaction);
        return table;
    }

    /**
     * Writes the missed deletion to each of the tables, flushes every node, and waits for the deletions to pass
     * gc_grace_seconds.
     *
     * @return a time in seconds no earlier than the local deletion time of any of the deletions
     */
    protected static long missDeletion(String... tables) throws InterruptedException
    {
        for (String table : tables)
        {
            cluster.get(1).executeInternal(insert(table));
            cluster.get(1).executeInternal(delete(table, 2000));
            cluster.get(3).executeInternal(insert(table));
        }
        long deletedBySec = nowInSec();
        flushAndPassGcGrace();
        return deletedBySec;
    }

    /**
     * Flushes every node and waits for the deletions written before to pass gc_grace_seconds, and to be earlier than any
     * time a repair started after this fixes its data at.
     */
    protected static void flushAndPassGcGrace() throws InterruptedException
    {
        for (IInvokableInstance node : cluster)
            node.flush(KEYSPACE);
        TimeUnit.SECONDS.sleep(3);
    }

    /**
     * @return the row the missed deletion deletes
     */
    protected static String insert(String table)
    {
        return withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (" + KEY + ", 1) USING TIMESTAMP 1000");
    }

    protected static String delete(String table, long timestamp)
    {
        return withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP " + timestamp + " WHERE k = " + KEY);
    }

    protected static long nowInSec()
    {
        return TimeUnit.MILLISECONDS.toSeconds(System.currentTimeMillis());
    }

    protected static void repair(int node, String... args)
    {
        cluster.get(node).nodetoolResult(repairCommand(args)).asserts().success();
    }

    /**
     * Runs the repair from node1 with the repair messages it sends retried twice, each attempt timing out after the RPC
     * timeout, so that a purge coverage round missing an answer fails within half a minute, once its retries are spent.
     */
    protected static void repairWithRetries(String... args)
    {
        boolean retriesBefore = cluster.get(1).callOnInstance(() -> DatabaseDescriptor.getRepairRetrySpec().isEnabled());
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.getRepairRetrySpec().setEnabled(true));
        try
        {
            repair(1, args);
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.getRepairRetrySpec().setEnabled(retriesBefore));
        }
    }

    protected static String[] repairCommand(String... args)
    {
        return ObjectArrays.concat("repair", args);
    }

    /**
     * Counts the messages with the verb that any node sends, letting them through.
     */
    protected static AtomicInteger countSent(Verb verb)
    {
        AtomicInteger sent = new AtomicInteger();
        cluster.filters().verbs(verb.id).messagesMatching((from, to, message) -> {
            sent.incrementAndGet();
            return false;
        }).drop();
        return sent;
    }

    protected static String host(int node)
    {
        return cluster.get(node).broadcastAddress().getAddress().getHostAddress();
    }

    protected static Object[][] rows(int node, String table)
    {
        return cluster.get(node).executeInternal(withKeyspace("SELECT k, v FROM %s." + table + " WHERE k = " + KEY));
    }

    protected static int sstableCount(int node, String table)
    {
        return cluster.get(node).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getLiveSSTables().size());
    }

    /**
     * @return the time before which the node's repair purge history, as recorded, covers the key's deletions
     */
    protected static long repairedBefore(int node, String table)
    {
        return repairedBefore(node, table, keyToken());
    }

    protected static long repairedBefore(int node, String table, String token)
    {
        return repairedBefore(node, KEYSPACE, table, token);
    }

    protected static long repairedBefore(int node, String keyspace, String table, String token)
    {
        return cluster.get(node).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
            return cfs.getRepairPurgeHistory().repairedBefore(cfs.getPartitioner().getTokenFactory().fromString(token));
        });
    }

    /**
     * @return the time before which compaction on the node may purge the key's deletions
     */
    protected static long coveredBefore(int node, String table)
    {
        return coveredBefore(node, table, keyToken());
    }

    protected static long coveredBefore(int node, String table, String token)
    {
        return cluster.get(node).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
            return cfs.repairPurgeBound().coveredBefore(cfs.getPartitioner().getTokenFactory().fromString(token));
        });
    }

    private static String keyToken()
    {
        return cluster.get(1).callOnInstance(() -> {
            IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
            return partitioner.getTokenFactory().toString(partitioner.getToken(Int32Type.instance.decompose(KEY)));
        });
    }

    /**
     * Asserts that the repair purge history of each of the nodes covers the key's deletions before deletedBySec, and that
     * compaction there goes by it.
     */
    protected static void assertCoversDeletion(String table, long deletedBySec, int... nodes)
    {
        for (int node : nodes)
        {
            long repairedBefore = repairedBefore(node, table);
            assertTrue("node" + node + " covers the deletion only before " + repairedBefore, repairedBefore > deletedBySec);
            assertEquals(repairedBefore, coveredBefore(node, table));
        }
    }

    /**
     * Major-compacts the table on the nodes in the order given, then asserts that no node returns the key and that every
     * node purged the deletion.
     */
    protected static void compactAndAssertPurged(String table, int... compactionOrder)
    {
        for (int node : compactionOrder)
            cluster.get(node).forceCompact(KEYSPACE, table);
        for (int node = 1; node <= cluster.size(); node++)
        {
            assertRows(rows(node, table));
            assertEquals("node" + node + " purged the deletion", 0, sstableCount(node, table));
        }
    }

    protected static void assertPreviewInSync(String... tables)
    {
        cluster.get(1).nodetoolResult(repairCommand(ObjectArrays.concat(new String[]{ "-full", "--preview", KEYSPACE }, tables, String.class)))
               .asserts()
               .success()
               .notificationContains("Previewed data was in sync");
    }

    protected static void assertNothingRecorded(String table, int... nodes)
    {
        assertNothingRecorded(KEYSPACE, table, nodes);
    }

    protected static void assertNothingRecorded(String keyspace, String table, int... nodes)
    {
        for (int node : nodes)
        {
            boolean empty = cluster.get(node).callOnInstance(() -> RepairPurgeHistory.EMPTY.equals(Keyspace.open(keyspace)
                                                                                                          .getColumnFamilyStore(table)
                                                                                                          .getRepairPurgeHistory()));
            assertTrue("node" + node + " has a repair purge history", empty);
        }
    }
}
