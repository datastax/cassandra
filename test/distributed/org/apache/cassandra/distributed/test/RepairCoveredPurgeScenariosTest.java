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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionStrategyOptions;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.RepairMetrics;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.PendingRangeCalculatorService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_RECORD_REQ;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_REQ;
import static org.apache.cassandra.net.Verb.REPAIR_RSP;
import static org.apache.cassandra.net.Verb.SNAPSHOT_MSG;
import static org.apache.cassandra.net.Verb.VALIDATION_REQ;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The missed deletion of {@link RepairCoveredPurgeTest} with the option turned on late, under sequential repairs, with a
 * record lost and across a restart; and consistent replicas of which only one has compacted, which repair must not tell
 * apart.
 */
public class RepairCoveredPurgeScenariosTest extends RepairCoveredPurgeTestBase
{
    private static final String RF2_KEYSPACE = KEYSPACE + "_rf2";

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        startCluster();
    }

    @Test
    public void enabledAfterOptionOffRepairs() throws InterruptedException
    {
        // before the feature: the flag off on every node, and the table without the option
        setFlagOnEveryNode(false);
        String table = createTable(false);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        long deletedBySec = missDeletion(table);

        repair(1, "-full", KEYSPACE, table);
        cluster.get(3).forceCompact(KEYSPACE, table);

        // the rotation: node3 purged the deletion streamed to it, and node2 has the row from node3
        assertRows(rows(1, table));
        assertRows(rows(2, table), row(KEY, 1));
        assertRows(rows(3, table));
        assertEquals(0, asks.get());
        assertEquals(0, records.get());
        assertNothingRecorded(table, 1, 2, 3);

        // the flag on every node, then the option on the table, which keeps its compaction strategy
        setFlagOnEveryNode(true);
        String strategy = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getCompactionParams().klass().getName());
        cluster.schemaChange(withKeyspace("ALTER TABLE %s." + table + " WITH compaction = " +
                                          "{'class': '" + strategy + "', 'only_purge_repair_covered_tombstones': 'true'}"));

        // nothing covers the deletion yet, so node1's validation keeps it and the repair syncs it, then covers it
        repair(1, "-full", KEYSPACE, table);
        assertEquals(3, asks.get());
        assertEquals(3, records.get());
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);

        compactAndAssertPurged(table, 1, 2, 3);
        assertPreviewInSync(table);
    }

    @Test
    public void consistentReplicasOneCompacted() throws InterruptedException
    {
        String table = createTable(true);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        // every node has the row and its deletion
        for (IInvokableInstance node : cluster)
        {
            node.executeInternal(insert(table));
            node.executeInternal(delete(table, 2000));
        }
        long deletedBySec = nowInSec();
        flushAndPassGcGrace();

        repair(1, "-full", KEYSPACE, table);
        assertEquals(3, records.get());
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);

        // only node1 purges the deletion
        cluster.get(1).forceCompact(KEYSPACE, table);
        assertEquals(0, sstableCount(1, table));
        assertTrue("node2 no longer has the deletion", sstableCount(2, table) > 0);
        assertTrue("node3 no longer has the deletion", sstableCount(3, table) > 0);

        // node2 and node3 leave the deletion out of their validations, as node1 no longer has it
        assertPreviewInSync(table);
    }

    @Test
    public void oneNodeOptionOffDoesNotRecord()
    {
        String table = createTable(true);
        setOptionLocally(2, table, false);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        long mark = cluster.get(1).logs().mark();

        repair(1, "-full", KEYSPACE, table);

        // node2 answers that it did not apply the rule
        assertEquals(3, asks.get());
        assertEquals(0, records.get());
        List<String> notApplied = cluster.get(1).logs().grep(mark, "Not recording the purge coverage of " + KEYSPACE + '.' + table +
                                                                   ": .* did not validate it").getResult();
        assertEquals(notApplied.toString(), 1, notApplied.size());
        assertTrue(notApplied.get(0), notApplied.get(0).contains('/' + host(2) + ':'));
        assertNothingRecorded(table, 1, 2, 3);

        // the same repair records once node2 has the option on again
        setOptionLocally(2, table, true);
        long beforeRepairSec = nowInSec();
        repair(1, "-full", KEYSPACE, table);
        assertEquals(3, records.get());
        for (int node = 1; node <= 3; node++)
            assertTrue("node" + node + " recorded no repair", repairedBefore(node, table) >= beforeRepairSec);
    }

    @Test
    public void sequentialRepairDoesNotCoverLaterDelete() throws Exception
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);

        // Each node acknowledges the snapshot request once it has taken its snapshot, and the coordinator reads the time
        // to validate at, and sends the first validation request, only once all three have: hold the acknowledgements.
        Set<Integer> snapshotRequests = ConcurrentHashMap.newKeySet();
        cluster.filters().outbound().verbs(SNAPSHOT_MSG.id).from(1).messagesMatching((from, to, message) -> {
            snapshotRequests.add(message.id());
            return false;
        }).drop();
        CountDownLatch snapshotsTaken = new CountDownLatch(3);
        CountDownLatch release = new CountDownLatch(1);
        cluster.filters().outbound().verbs(REPAIR_RSP.id).to(1).messagesMatching((from, to, message) -> {
            if (snapshotRequests.contains(message.id()))
            {
                snapshotsTaken.countDown();
                Uninterruptibles.awaitUninterruptibly(release, 1, TimeUnit.MINUTES);
            }
            return false;
        }).drop();

        CompletableFuture<NodeToolResult> repair = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult(repairCommand("-full", "-seq", KEYSPACE, table)));
        long laterDeletedFromSec;
        NodeToolResult repaired = null;
        Throwable failed = null;
        try
        {
            assertTrue("the snapshots were not all taken", snapshotsTaken.await(1, TimeUnit.MINUTES));
            // node1 deletes the row again after every snapshot, and validation starts in a later second, so that a
            // repair taking its time from validation would cover the deletion
            laterDeletedFromSec = nowInSec();
            cluster.get(1).executeInternal(delete(table, 3000));
            long laterDeletedBySec = nowInSec();
            await().until(() -> nowInSec() > laterDeletedBySec);
        }
        catch (Throwable t)
        {
            failed = t;
            throw t;
        }
        finally
        {
            release.countDown();
            // also when the test fails above, so that the repair cannot run on into the next test, without hiding why
            try
            {
                repaired = repair.get(1, TimeUnit.MINUTES);
            }
            catch (Exception e)
            {
                if (failed == null)
                    throw e;
                failed.addSuppressed(e);
            }
        }
        repaired.asserts().success();

        // the validations read the snapshots, so the repair covers the missed deletion and not the later one
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);
        long coveredBefore = coveredBefore(1, table);
        assertTrue("node1 covers a deletion from " + laterDeletedFromSec + ", written after its snapshot, as it covers " +
                   "deletions before " + coveredBefore, coveredBefore <= laterDeletedFromSec);
    }

    @Test
    public void globalSequentialRepairRecords() throws InterruptedException
    {
        String table = createTable(true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        long deletedBySec = missDeletion(table);
        writeRowUnflushed(table);
        long mark1 = cluster.get(1).logs().mark();
        long mark3 = cluster.get(3).logs().mark();

        repair(1, "-full", "-seq", KEYSPACE, table);

        // the nodes validated their snapshots, taken with what was in their memtables
        assertEquals("SNAPSHOT", flushReason(1, mark1, table));
        assertEquals("SNAPSHOT", flushReason(3, mark3, table));
        assertEquals(3, asks.get());
        assertEquals(3, records.get());
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);

        compactAndAssertPurged(table, 3, 1, 2);
        assertPreviewInSync(table);
    }

    @Test
    public void sequentialRepairOfTwoTablesRecordsBoth() throws InterruptedException
    {
        String first = createTable(true);
        String second = createTable(true);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        long deletedBySec = missDeletion(first, second);
        writeRowUnflushed(first);
        writeRowUnflushed(second);
        long mark1 = cluster.get(1).logs().mark();
        long mark3 = cluster.get(3).logs().mark();

        repair(1, "-full", "-seq", KEYSPACE, first, second);

        // A repair takes one snapshot on each node, of the table it is first asked to: each node validated one of the
        // tables from its snapshot, and the other after flushing it.
        Set<String> bothPaths = ImmutableSet.of("SNAPSHOT", "VALIDATION");
        assertEquals(bothPaths, ImmutableSet.of(flushReason(1, mark1, first), flushReason(1, mark1, second)));
        assertEquals(bothPaths, ImmutableSet.of(flushReason(3, mark3, first), flushReason(3, mark3, second)));
        assertEquals(6, records.get());
        assertCoversDeletion(first, deletedBySec, 1, 2, 3);
        assertCoversDeletion(second, deletedBySec, 1, 2, 3);

        compactAndAssertPurged(first, 1, 2, 3);
        compactAndAssertPurged(second, 1, 2, 3);
        assertPreviewInSync(first, second);
    }

    @Test
    public void missedRecordConvergesOnNextRepair() throws InterruptedException
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);

        AtomicInteger recordsToNode2 = new AtomicInteger();
        IMessageFilters.Filter countedRecord = cluster.filters().verbs(PURGE_COVERAGE_RECORD_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            recordsToNode2.incrementAndGet();
            return false;
        }).drop();
        // node2 never gets the record, however often it is sent, so it alone does not cover the deletion
        IMessageFilters.Filter lostRecord = cluster.filters().verbs(PURGE_COVERAGE_RECORD_REQ.id).from(1).to(2).drop();
        long mark = cluster.get(1).logs().mark();
        repairWithRetries("-full", KEYSPACE, table);
        lostRecord.off();
        countedRecord.off();

        assertEquals(3, recordsToNode2.get());
        assertEquals(1, cluster.get(1).logs().grep(mark, "WARN .*Not recording the purge coverage of " + KEYSPACE + '.' + table +
                                                         ": the purge coverage round failed").getResult().size());
        assertCoversDeletion(table, deletedBySec, 1, 3);
        assertNothingRecorded(table, 2);

        // node1 and node3 purge the deletion, node2 keeps it, and no node returns the row
        for (int node = 1; node <= 3; node++)
            cluster.get(node).forceCompact(KEYSPACE, table);
        for (int node = 1; node <= 3; node++)
            assertRows(rows(node, table));
        assertEquals(0, sstableCount(1, table));
        assertTrue("node2 purged a deletion it does not cover", sstableCount(2, table) > 0);
        assertEquals(0, sstableCount(3, table));

        // node2 syncs its deletion to the others again, and the next repair covers it on all three
        repair(1, "-full", KEYSPACE, table);
        String history = history(1, table);
        assertEquals(history, history(2, table));
        assertEquals(history, history(3, table));
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);
        for (int node = 1; node <= 3; node++)
            assertRows(rows(node, table));
        assertPreviewInSync(table);

        compactAndAssertPurged(table, 1, 2, 3);
    }

    /**
     * node2 applies the record, but its acknowledgement is lost: node2 is sent the record again, applies it again, and
     * acknowledges it.
     */
    @Test
    public void recordWithLostAcknowledgementIsRetried() throws InterruptedException
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);
        Set<Integer> recordsToNode2 = ConcurrentHashMap.newKeySet();
        cluster.filters().outbound().verbs(PURGE_COVERAGE_RECORD_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            recordsToNode2.add(message.id());
            return false;
        }).drop();
        AtomicBoolean acknowledgementLost = new AtomicBoolean();
        cluster.filters().outbound().verbs(REPAIR_RSP.id).from(2).to(1).messagesMatching((from, to, message) ->
            recordsToNode2.contains(message.id()) && acknowledgementLost.compareAndSet(false, true)
        ).drop();
        long retriedBefore = retriedRecords();
        long timedOutBefore = recordsTimedOutAfterRetries();

        repairWithRetries("-full", KEYSPACE, table);

        assertTrue(acknowledgementLost.get());
        assertEquals(2, recordsToNode2.size());
        // the record was answered on its second attempt
        assertEquals(retriedBefore + 1, retriedRecords());
        assertEquals(timedOutBefore, recordsTimedOutAfterRetries());
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);
        String history = history(1, table);
        assertEquals(history, history(2, table));
        assertEquals(history, history(3, table));
    }

    /**
     * @return how many records node1 has sent again that were then answered, or timed out on their last attempt
     */
    private static long retriedRecords()
    {
        return cluster.get(1).callOnInstance(() -> RepairMetrics.retriesByVerb.get(PURGE_COVERAGE_RECORD_REQ).getCount());
    }

    private static long recordsTimedOutAfterRetries()
    {
        return cluster.get(1).callOnInstance(() -> RepairMetrics.retryTimeoutByVerb.get(PURGE_COVERAGE_RECORD_REQ).getCount());
    }

    @Test
    public void restartKeepsHistory() throws Exception
    {
        String table = createTable(true);
        long deletedBySec = missDeletion(table);
        repair(1, "-full", KEYSPACE, table);
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);
        String recorded = history(1, table);
        long coveredBefore = coveredBefore(1, table);

        // the history is saved through the commit log only, so the restart has to replay it
        boolean nothingToReplay = cluster.get(1).callOnInstance(() -> Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME)
                                                                              .getColumnFamilyStore(SystemKeyspace.REPAIR_PURGE_HISTORY)
                                                                              .getTracker().getView().getCurrentMemtable().isClean());
        assertFalse("node1 has no repair purge history to replay", nothingToReplay);
        cluster.get(1).shutdown().get();
        cluster.get(1).startup();
        ClusterUtils.awaitRingHealthy(cluster.get(1));

        assertEquals(recorded, history(1, table));
        assertEquals(coveredBefore, coveredBefore(1, table));
        cluster.get(1).forceCompact(KEYSPACE, table);
        assertRows(rows(1, table));
        assertEquals("node1 purged the deletion", 0, sstableCount(1, table));
    }

    /**
     * A repair of a range of node1 and node2 while node3, which does not replicate it, restarts: node1 applies the normal
     * state of node3 again, with its tokens unchanged, which bumps its ring version and has its pending ranges calculated
     * again. The repair covers the range all the same.
     */
    @Test
    public void restartOfOtherNodeDuringValidationRecords() throws Exception
    {
        cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + RF2_KEYSPACE +
                             " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        String table = createTable(RF2_KEYSPACE, true);
        String node2 = host(2);
        // a range that does not wrap around the ring, as -st and -et cannot give one that does
        String[] range = cluster.get(1).callOnInstance(() -> {
            for (Range<Token> localRange : StorageService.instance.getLocalReplicas(RF2_KEYSPACE).ranges())
            {
                Set<String> replicas = new HashSet<>();
                for (Replica replica : Keyspace.open(RF2_KEYSPACE).getReplicationStrategy().getNaturalReplicasForToken(localRange.right))
                    replicas.add(replica.endpoint().getHostAddress(false));
                if (replicas.equals(ImmutableSet.of(FBUtilities.getBroadcastAddressAndPort().getHostAddress(false), node2)))
                {
                    long right = ((Murmur3Partitioner.LongToken) localRange.right).token;
                    return new String[]{ Long.toString(right - 1000), Long.toString(right) };
                }
            }
            throw new AssertionError("node1 and node2 are not the replicas of any range");
        });
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);

        // hold the job once it has started, before its validation
        CountDownLatch validationRequested = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        cluster.filters().outbound().verbs(VALIDATION_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            validationRequested.countDown();
            Uninterruptibles.awaitUninterruptibly(release, 2, TimeUnit.MINUTES);
            return false;
        }).drop();

        long beforeRepairSec = nowInSec();
        CompletableFuture<NodeToolResult> repair = CompletableFuture.supplyAsync(() -> cluster.get(1).nodetoolResult(
            repairCommand("-full", "-st", range[0], "-et", range[1], RF2_KEYSPACE, table)));
        NodeToolResult repaired = null;
        Throwable failed = null;
        try
        {
            assertTrue("the job did not request a validation", validationRequested.await(1, TimeUnit.MINUTES));
            long ringVersion = cluster.get(1).callOnInstance(() -> StorageService.instance.getTokenMetadata().getRingVersion());
            cluster.get(3).shutdown().get();
            cluster.get(3).startup();
            ClusterUtils.awaitRingHealthy(cluster.get(1));
            cluster.get(1).runOnInstance(() -> PendingRangeCalculatorService.instance.blockUntilFinished());
            assertTrue("node1 did not apply the normal state of node3 again",
                       cluster.get(1).callOnInstance(() -> StorageService.instance.getTokenMetadata().getRingVersion()) > ringVersion);
        }
        catch (Throwable t)
        {
            failed = t;
            throw t;
        }
        finally
        {
            release.countDown();
            // also when the test fails above, so that the repair cannot run on into the next test, without hiding why
            try
            {
                repaired = repair.get(2, TimeUnit.MINUTES);
            }
            catch (Exception e)
            {
                if (failed == null)
                    throw e;
                failed.addSuppressed(e);
            }
        }
        repaired.asserts().success();

        assertEquals(2, asks.get());
        for (int node = 1; node <= 2; node++)
            assertTrue("node" + node + " recorded no repair", repairedBefore(node, RF2_KEYSPACE, table, range[1]) >= beforeRepairSec);
        assertNothingRecorded(RF2_KEYSPACE, table, 3);
    }

    private static void setFlagOnEveryNode(boolean enabled)
    {
        for (IInvokableInstance node : cluster)
            node.runOnInstance(() -> DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(enabled));
    }

    /**
     * Sets the option on the node only, as compaction params set through the table's MBean are, until the next schema
     * change of the table. The MBean's method is called on the node, not through JMX.
     */
    private static void setOptionLocally(int node, String table, boolean on)
    {
        cluster.get(node).runOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
            Map<String, String> params = new HashMap<>(cfs.getCompactionParameters());
            params.put(CompactionStrategyOptions.ONLY_PURGE_REPAIR_COVERED_TOMBSTONES, Boolean.toString(on));
            cfs.setCompactionParameters(params);
        });
        assertEquals(on, cluster.get(node).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).onlyPurgeRepairCoveredTombstones()));
    }

    /**
     * Writes the row of the missed deletion again to the nodes that have it, node1 and node3, leaving it in their
     * memtables, so that their logs tell why the repair flushed the table.
     */
    private static void writeRowUnflushed(String table)
    {
        cluster.get(1).executeInternal(insert(table));
        cluster.get(3).executeInternal(insert(table));
    }

    /**
     * @return the reason for the one flush of the table the node logged after the mark
     */
    private static String flushReason(int node, long mark, String table)
    {
        List<String> flushes = cluster.get(node).logs().grep(mark, "Enqueuing flush of " + KEYSPACE + '.' + table + ", Reason: ").getResult();
        assertEquals("node" + node + " flushed " + table + ' ' + flushes, 1, flushes.size());
        Matcher reason = Pattern.compile("Reason: (\\w+)").matcher(flushes.get(0));
        assertTrue(flushes.get(0), reason.find());
        return reason.group(1);
    }

    private static String history(int node, String table)
    {
        return cluster.get(node).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getRepairPurgeHistory().toString());
    }
}
