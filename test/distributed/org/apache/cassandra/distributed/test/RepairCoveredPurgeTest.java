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
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.ObjectArrays;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_RECORD_REQ;
import static org.apache.cassandra.net.Verb.PURGE_COVERAGE_REQ;
import static org.junit.Assert.assertEquals;

/**
 * A deletion that reached only some replicas before gc_grace_seconds passed, and the repairs that do, and do not, let
 * compaction purge it once only_purge_repair_covered_tombstones is on.
 * <p>
 * The missed deletion is the reported one: node1 has a row and its deletion, node3 the row only, node2 neither, and the
 * deletion is past gc_grace_seconds when the repair runs.
 */
public class RepairCoveredPurgeTest extends RepairCoveredPurgeTestBase
{
    private static final String RF2_KEYSPACE = KEYSPACE + "_rf2";

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        startCluster();
    }

    @Test
    public void optionOffRotates() throws InterruptedException
    {
        String table = createTable(false);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        missDeletion(table);

        repair(1, "-full", KEYSPACE, table);
        cluster.get(3).forceCompact(KEYSPACE, table);

        // validation left the expired deletion out, so it never reached node2, which now has the row from node3
        assertRows(rows(2, table), row(KEY, 1));
        assertRows(rows(3, table));
        // nothing new on the wire for a table without the option
        assertEquals(0, asks.get());
        assertEquals(0, records.get());
    }

    @Test
    public void optionOnConvergesToDeleted() throws InterruptedException
    {
        convergesToDeleted(3, 1, 2);
        convergesToDeleted(2, 1, 3);
    }

    private void convergesToDeleted(int... compactionOrder) throws InterruptedException
    {
        String table = createTable(true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        long deletedBySec = missDeletion(table);

        repair(1, "-full", KEYSPACE, table);
        assertEquals(3, asks.get());
        assertEquals(3, records.get());
        assertCoversDeletion(table, deletedBySec, 1, 2, 3);

        compactAndAssertPurged(table, compactionOrder);
        assertPreviewInSync(table);
    }

    @Test
    public void forcedRepairWithNodeDownDoesNotRecord() throws Exception
    {
        String table = createTable(true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        cluster.get(3).shutdown().get();
        ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Down");

        repair(1, "-full", "--force", KEYSPACE, table);

        assertEquals(0, asks.get());
        assertNothingRecorded(table, 1, 2);
    }

    @Test
    public void hostsSubsetDoesNotRecord()
    {
        assertRepairDoesNotAsk("-full", "-hosts", host(1) + ',' + host(2));
    }

    @Test
    public void previewDoesNotRecord()
    {
        assertRepairDoesNotAsk("-full", "--preview");
    }

    @Test
    public void incrementalDoesNotRecord()
    {
        assertRepairDoesNotAsk();
    }

    @Test
    public void pushDoesNotRecord()
    {
        assertRepairDoesNotAsk("-full", "--push");
    }

    /**
     * Repairs a new table with the option from node1, with the repair options given, and asserts that no node was asked
     * for the purge coverage and none recorded any.
     */
    private static void assertRepairDoesNotAsk(String... options)
    {
        String table = createTable(true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);

        repair(1, ObjectArrays.concat(options, new String[]{ KEYSPACE, table }, String.class));

        assertEquals(0, asks.get());
        assertNothingRecorded(table, 1, 2, 3);
    }

    /**
     * With replication factor 2, the ranges of node1 have two sets of replicas, so that a repair from node1 has a job of
     * the table for each: why the repair does not record the purge coverage of the table is logged once.
     */
    @Test
    public void whyNotRecordedIsLoggedOncePerRepairAndTable()
    {
        cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + RF2_KEYSPACE +
                             " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        String table = createTable(RF2_KEYSPACE, true);
        long mark = cluster.get(1).logs().mark();

        repair(1, RF2_KEYSPACE, table);

        assertEquals(2, cluster.get(1).logs().grep(mark, RF2_KEYSPACE + '.' + table + " is fully synced").getResult().size());
        List<String> notRecorded = cluster.get(1).logs().grep(mark, "Not recording the purge coverage of " + RF2_KEYSPACE + '.' + table +
                                                                     ": an incremental repair does not count").getResult();
        assertEquals(notRecorded.toString(), 1, notRecorded.size());
    }

    @Test
    public void pullDoesNotRecord()
    {
        // A pull repair is between two hosts, of ranges they have in common. With replication factor 2, the two can be
        // all the natural replicas of a range, so that the repair is not covering only because it is a pull repair.
        cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + RF2_KEYSPACE +
                             " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        String table = createTable(RF2_KEYSPACE, true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);

        String[] rangeAndOtherReplica = cluster.get(1).callOnInstance(() -> {
            for (Range<Token> range : StorageService.instance.getLocalReplicas(RF2_KEYSPACE).ranges())
            {
                // -st and -et cannot give a range that wraps around the ring
                if (range.left.compareTo(range.right) >= 0)
                    continue;
                for (Replica replica : Keyspace.open(RF2_KEYSPACE).getReplicationStrategy().getNaturalReplicasForToken(range.right))
                {
                    if (!replica.isSelf())
                        return new String[]{ range.left.toString(), range.right.toString(), replica.endpoint().getHostAddress(false) };
                }
            }
            throw new AssertionError("node1 replicates no range that does not wrap around the ring");
        });
        repair(1, "-full", "--pull", "-hosts", host(1) + ',' + rangeAndOtherReplica[2],
               "-st", rangeAndOtherReplica[0], "-et", rangeAndOtherReplica[1], RF2_KEYSPACE, table);

        assertEquals(0, asks.get());
        assertNothingRecorded(RF2_KEYSPACE, table, 1, 2, 3);
    }

    @Test
    public void failedRoundLeavesRepairSuccessful()
    {
        String table = createTable(true);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);
        AtomicInteger asksToNode2 = new AtomicInteger();
        cluster.filters().verbs(PURGE_COVERAGE_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            asksToNode2.incrementAndGet();
            return false;
        }).drop();
        // node2 never gets the ask, however often it is sent, so the round fails once the last attempt times out
        cluster.filters().verbs(PURGE_COVERAGE_REQ.id).from(1).to(2).drop();
        long mark = cluster.get(1).logs().mark();
        repairWithRetries("-full", KEYSPACE, table);

        assertEquals(3, asksToNode2.get());
        assertEquals(1, cluster.get(1).logs().grep(mark, "WARN .*Not recording the purge coverage of " + KEYSPACE + '.' + table +
                                                         ": the purge coverage round failed").getResult().size());
        assertEquals(0, records.get());
        assertNothingRecorded(table, 1, 2, 3);
    }

    @Test
    public void flagOffOnOneNodeDoesNotRecord()
    {
        String table = createTable(true);
        cluster.get(3).runOnInstance(() -> DatabaseDescriptor.setRepairCoveredTombstonePurgeEnabled(false));
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);

        repair(1, "-full", KEYSPACE, table);

        // node3 answers that it did not apply the rule
        assertEquals(3, asks.get());
        assertEquals(0, records.get());
        assertNothingRecorded(table, 1, 2, 3);
    }

    @Test
    public void nonGlobalSequentialDoesNotRecord()
    {
        String table = createTable(true);
        AtomicInteger asks = countSent(PURGE_COVERAGE_REQ);
        AtomicInteger records = countSent(PURGE_COVERAGE_RECORD_REQ);

        // all the natural replicas are in the one data center, but the snapshot of a non-global repair is only of the
        // job's ranges, so its validations tell no time
        repair(1, "-full", "-seq", "-local", KEYSPACE, table);

        assertEquals(3, asks.get());
        assertEquals(0, records.get());
        assertNothingRecorded(table, 1, 2, 3);
    }
}
