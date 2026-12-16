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

package org.apache.cassandra.repair.purge;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExternalResource;
import org.junit.runner.RunWith;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.db.compaction.CompactionSSTable;
import org.apache.cassandra.db.compaction.CompactionStrategy;
import org.apache.cassandra.db.compaction.ExpirationTask;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.repair.CassandraValidationIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.alterReplicationFactor;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.compaction;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.flagOn;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.fullRing;
import static org.apache.cassandra.repair.purge.RepairCoveredPurgeTestUtil.registerFullRepair;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
@BMRules(rules = { @BMRule(name = "count the compactions that run on cursors",
                           targetClass = "org.apache.cassandra.db.compaction.CompactionTask$CompactionOperationCursor",
                           targetMethod = "<init>",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.repair.purge.RepairCoveredPurgeCompactionTest.cursorCompactions.incrementAndGet()"),
                   @BMRule(name = "count the compactions that run on iterators",
                           targetClass = "org.apache.cassandra.db.compaction.CompactionTask$CompactionOperationIterator",
                           targetMethod = "<init>",
                           targetLocation = "AT EXIT",
                           action = "org.apache.cassandra.repair.purge.RepairCoveredPurgeCompactionTest.iteratorCompactions.incrementAndGet()") })
public class RepairCoveredPurgeCompactionTest extends CQLTester
{
    // CompactionTask falls back to iterators without telling, for instance for a table with an index
    public static final AtomicInteger cursorCompactions = new AtomicInteger();
    public static final AtomicInteger iteratorCompactions = new AtomicInteger();

    // later than every deletion the tests make, so that only the repair purge bound can keep one
    private static final long GC_BEFORE = Integer.MAX_VALUE;

    @Rule
    public final ExternalResource flag = flagOn();
    @Rule
    public final FakeRing ring = FakeRing.withPartner();

    private WithProperties properties;

    /**
     * Compaction runs on iterators unless a test switches it to cursors.
     */
    @Before
    public void setUp()
    {
        properties = new WithProperties().set(ALLOW_CURSOR_COMPACTION, false);
        cursorCompactions.set(0);
        iteratorCompactions.set(0);
        schemaChange(alterReplicationFactor(KEYSPACE, 2));
    }

    @After
    public void restoreCursors()
    {
        properties.close();
    }

    private ColumnFamilyStore createTable(String strategy, boolean onlyPurgeRepairCovered, String moreCompactionOptions)
    {
        createTable("CREATE TABLE %s (k int, c int, v int, s set<int>, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0 AND " +
                    compaction(strategy, onlyPurgeRepairCovered, moreCompactionOptions));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        return cfs;
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered, String moreCompactionOptions)
    {
        return createTable("SizeTieredCompactionStrategy", onlyPurgeRepairCovered, moreCompactionOptions);
    }

    private ColumnFamilyStore createTable(boolean onlyPurgeRepairCovered)
    {
        return createTable(onlyPurgeRepairCovered, "");
    }

    private void cover(ColumnFamilyStore cfs, Range<Token> range, long repairedBefore)
    {
        cfs.recordRepairPurgeCoverage(Collections.singleton(range), repairedBefore, ring.replicas);
    }

    private void cover(ColumnFamilyStore cfs, long repairedBefore)
    {
        cover(cfs, fullRing(), repairedBefore);
    }

    // later than any deletion the tests make, even rounded up to the minute as tombstone histograms do
    private static long inTheFuture()
    {
        return FBUtilities.nowInSeconds() + 3600;
    }

    private static void compact(ColumnFamilyStore cfs) throws Exception
    {
        Util.compactAll(cfs, GC_BEFORE).get();
    }

    /**
     * The partition-level deletion of every partition the live sstables hold, by key.
     */
    private static Map<Integer, DeletionTime> partitionsOnDisk(ColumnFamilyStore cfs)
    {
        Map<Integer, DeletionTime> partitions = new TreeMap<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        partitions.put(Int32Type.instance.compose(partition.partitionKey().getKey()), partition.partitionLevelDeletion());
                    }
                }
            }
        }
        return partitions;
    }

    private static Set<CompactionSSTable> fullyExpired(ColumnFamilyStore cfs, SSTableReader sstable)
    {
        return CompactionController.getFullyExpiredSSTables(cfs, Collections.singleton(sstable), overlapping -> Collections.emptySet(), GC_BEFORE);
    }

    private static CassandraValidationIterator validate(ColumnFamilyStore cfs, long nowInSec) throws Exception
    {
        Collection<Range<Token>> ranges = Collections.singleton(fullRing());
        TimeUUID parentId = registerFullRepair(cfs, ranges);
        try
        {
            return new CassandraValidationIterator(cfs, SharedContext.Global.instance, ranges, parentId, nextTimeUUID(), false, nowInSec, null);
        }
        finally
        {
            ActiveRepairService.instance().removeParentRepairSession(parentId);
        }
    }

    private static int partitions(CassandraValidationIterator validation)
    {
        int partitions = 0;
        while (validation.hasNext())
        {
            try (UnfilteredRowIterator ignored = validation.next())
            {
                ++partitions;
            }
        }
        return partitions;
    }

    /**
     * Runs the compactions the strategy picks among the unrepaired sstables, which here can only be tombstone
     * compactions of a single sstable, or the expiration of a fully expired one.
     */
    private static int runBackgroundCompactions(ColumnFamilyStore cfs)
    {
        Collection<AbstractCompactionTask> tasks = backgroundTasks(cfs);
        tasks.forEach(AbstractCompactionTask::execute);
        return tasks.size();
    }

    private static Collection<AbstractCompactionTask> backgroundTasks(ColumnFamilyStore cfs)
    {
        List<AbstractCompactionTask> tasks = new ArrayList<>();
        for (CompactionStrategy strategy : cfs.getCompactionStrategyContainer().getStrategies(false, null))
            tasks.addAll(strategy.getNextBackgroundTasks(GC_BEFORE));
        return tasks;
    }

    @Test
    public void uncoveredTombstoneSurvivesMajorCompaction() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        compact(cfs);

        Map<Integer, DeletionTime> partitions = partitionsOnDisk(cfs);
        assertEquals(ImmutableSet.of(1), partitions.keySet());
        assertFalse(partitions.get(1).isLive());
    }

    @Test
    public void coveredTombstoneIsPurged() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        cover(cfs, inTheFuture());
        compact(cfs);

        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void boundEqualToDeletionTimeKeepsAndOneAbovePurges() throws Throwable
    {
        assertEquals("bound at the deletion time", ImmutableSet.of(1, 2), keysAfterCompactionCoveredUpTo(0));
        assertEquals("bound one above the deletion time", ImmutableSet.of(2), keysAfterCompactionCoveredUpTo(1));
    }

    /**
     * Compacts a deleted partition, covered before the given number of seconds after its deletion time, and a live one,
     * so that the sstable cannot be dropped as fully expired.
     */
    private Set<Integer> keysAfterCompactionCoveredUpTo(long secondsAfterDeletion) throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        cover(cfs, partitionsOnDisk(cfs).get(1).localDeletionTime() + secondsAfterDeletion);
        compact(cfs);
        return partitionsOnDisk(cfs).keySet();
    }

    @Test
    public void perTokenBound() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2");
        Util.flush(cfs);

        LongToken token = (LongToken) cfs.decorateKey(Int32Type.instance.decompose(1)).getToken();
        cover(cfs, new Range<>(new LongToken(token.token - 1), token), inTheFuture());
        compact(cfs);

        assertEquals(ImmutableSet.of(2), partitionsOnDisk(cfs).keySet());
    }

    /**
     * With one replica in all, no other replica can have missed the deletion, and no repair can cover it.
     */
    @Test
    public void replicationFactorOnePurgesUncoveredTombstone() throws Throwable
    {
        schemaChange(alterReplicationFactor(KEYSPACE, 1));
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        compact(cfs);

        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    /**
     * At replication factor 2 on a one-node ring, this node is the only replica of every token, which no repair can
     * cover, so the deletion is never purged: the coverage recorded while the partner was a replica no longer applies.
     */
    @Test
    public void onlyReplicaAboveReplicationFactorOneKeepsUncoveredTombstone() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);
        cover(cfs, inTheFuture());

        ring.tokenMetadata.removeEndpoint(ring.partnerAddress);
        compact(cfs);

        Map<Integer, DeletionTime> partitions = partitionsOnDisk(cfs);
        assertEquals(ImmutableSet.of(1), partitions.keySet());
        assertFalse(partitions.get(1).isLive());
    }

    @Test
    public void optionOffPurgesAsToday() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(false);
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        compact(cfs);

        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void expiredTtlCellFollowsSameRule() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("UPDATE %s USING TTL 1 SET v = 1 WHERE k = 1 AND c = 1");
        Util.flush(cfs);
        long expiresAt = Iterables.getOnlyElement(cfs.getLiveSSTables()).getMaxLocalDeletionTime();
        while (FBUtilities.nowInSeconds() < expiresAt)
            Thread.sleep(100);

        compact(cfs);
        assertEquals(ImmutableSet.of(1), partitionsOnDisk(cfs).keySet());

        cover(cfs, inTheFuture());
        compact(cfs);
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void rangeAndPartitionDeletionsFollowSameRule() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2 AND c >= 1 AND c <= 5");
        // and the row and cell deletions, which go through the same predicate
        execute("DELETE FROM %s WHERE k = 3 AND c = 1");
        execute("DELETE v FROM %s WHERE k = 4 AND c = 1");
        Util.flush(cfs);

        compact(cfs);
        assertEquals(ImmutableSet.of(1, 2, 3, 4), partitionsOnDisk(cfs).keySet());

        cover(cfs, inTheFuture());
        compact(cfs);
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void cursorCompactionPathAppliesRule() throws Throwable
    {
        properties.set(ALLOW_CURSOR_COMPACTION, true);
        ColumnFamilyStore cfs = createTable(true);
        // a live partition, so that the sstable cannot be dropped as fully expired
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);
        long deletionTime = partitionsOnDisk(cfs).get(1).localDeletionTime();

        compact(cfs);
        assertEquals(ImmutableSet.of(1, 2), partitionsOnDisk(cfs).keySet());

        cover(cfs, deletionTime);
        compact(cfs);
        assertEquals(ImmutableSet.of(1, 2), partitionsOnDisk(cfs).keySet());

        cover(cfs, deletionTime + 1);
        compact(cfs);
        assertEquals(ImmutableSet.of(2), partitionsOnDisk(cfs).keySet());
        assertEquals(3, cursorCompactions.get());
        assertEquals(0, iteratorCompactions.get());
    }

    @Test
    public void everyKindOfDeletionFollowsSameRuleOnIterators() throws Throwable
    {
        everyKindOfDeletionFollowsSameRule(false);
    }

    @Test
    public void everyKindOfDeletionFollowsSameRuleOnCursors() throws Throwable
    {
        everyKindOfDeletionFollowsSameRule(true);
    }

    /**
     * Each kind of deletion, with a live partition, so that the sstable is compacted rather than dropped as fully
     * expired.
     */
    private void everyKindOfDeletionFollowsSameRule(boolean onCursors) throws Throwable
    {
        properties.set(ALLOW_CURSOR_COMPACTION, onCursors);
        ColumnFamilyStore cfs = createTable(true);
        execute("INSERT INTO %s (k, c, v) VALUES (0, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2 AND c >= 1 AND c <= 5");
        execute("DELETE FROM %s WHERE k = 3 AND c = 1");
        execute("DELETE v FROM %s WHERE k = 4 AND c = 1");
        // a complex deletion of the whole collection, and the deletion of one of its cells
        execute("DELETE s FROM %s WHERE k = 5 AND c = 1");
        execute("UPDATE %s SET s = s - {1} WHERE k = 6 AND c = 1");
        long ttlWrittenFromSec = FBUtilities.nowInSeconds();
        execute("UPDATE %s USING TTL 1 SET v = 1 WHERE k = 7 AND c = 1");
        Util.flush(cfs);
        // the live partition leaves the sstable no maximum local deletion time to wait for
        while (FBUtilities.nowInSeconds() <= ttlWrittenFromSec + 2)
            Thread.sleep(100);

        compact(cfs);
        assertEquals(ImmutableSet.of(0, 1, 2, 3, 4, 5, 6, 7), partitionsOnDisk(cfs).keySet());

        cover(cfs, inTheFuture());
        compact(cfs);
        assertEquals(ImmutableSet.of(0), partitionsOnDisk(cfs).keySet());
        assertEquals(onCursors ? 2 : 0, cursorCompactions.get());
        assertEquals(onCursors ? 0 : 2, iteratorCompactions.get());
    }

    @Test
    public void forcedCompactionOfKeyKeepsUncoveredTombstoneOnIterators() throws Throwable
    {
        forcedCompactionOfKeyKeepsUncoveredTombstone(false);
    }

    @Test
    public void forcedCompactionOfKeyKeepsUncoveredTombstoneOnCursors() throws Throwable
    {
        forcedCompactionOfKeyKeepsUncoveredTombstone(true);
    }

    /**
     * nodetool forcecompact purges the tombstones of the keys it is given whatever gc_grace_seconds is, here far from
     * passed, but never past the repair purge bound.
     */
    private void forcedCompactionOfKeyKeepsUncoveredTombstone(boolean onCursors) throws Throwable
    {
        properties.set(ALLOW_CURSOR_COMPACTION, onCursors);
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 864000 AND " +
                    compaction(true));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 1)");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);

        cfs.forceCompactionKeysIgnoringGcGrace("1");
        assertEquals(ImmutableSet.of(1, 2), partitionsOnDisk(cfs).keySet());

        cover(cfs, inTheFuture());
        cfs.forceCompactionKeysIgnoringGcGrace("1");
        assertEquals(ImmutableSet.of(2), partitionsOnDisk(cfs).keySet());
        assertEquals(onCursors ? 2 : 0, cursorCompactions.get());
        assertEquals(onCursors ? 0 : 2, iteratorCompactions.get());
    }

    /**
     * The fork's default strategy drops a fully expired sstable in an expiration task of its own, not in a compaction.
     */
    @Test
    public void unifiedStrategyExpiresSSTableOnlyOnceCovered() throws Throwable
    {
        ColumnFamilyStore cfs = createTable("UnifiedCompactionStrategy", true, ", 'expired_sstable_check_frequency_seconds': '1'");
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);
        long deletionTime = Iterables.getOnlyElement(cfs.getLiveSSTables()).getMaxLocalDeletionTime();

        cover(cfs, deletionTime);
        assertEquals(0, runBackgroundCompactions(cfs));
        assertEquals(1, cfs.getLiveSSTables().size());

        // the strategy checks for expired sstables at most once a second
        Thread.sleep(1100);
        cover(cfs, deletionTime + 1);
        Collection<AbstractCompactionTask> tasks = backgroundTasks(cfs);
        assertEquals(1, tasks.size());
        AbstractCompactionTask task = Iterables.getOnlyElement(tasks);
        assertTrue(task instanceof ExpirationTask);
        task.execute();
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void fullyExpiredSSTableNotDroppedWhenUncovered() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        long deletionTime = sstable.getMaxLocalDeletionTime();

        assertEquals(Collections.emptySet(), fullyExpired(cfs, sstable));

        cover(cfs, deletionTime);
        assertEquals(Collections.emptySet(), fullyExpired(cfs, sstable));

        cover(cfs, deletionTime + 1);
        assertEquals(Collections.singleton(sstable), fullyExpired(cfs, sstable));
    }

    @Test
    public void fullyExpiredSSTableAcrossGapDroppedOnceReplicatedPartsCovered() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        LongToken token1 = (LongToken) cfs.decorateKey(Int32Type.instance.decompose(1)).getToken();
        LongToken token2 = (LongToken) cfs.decorateKey(Int32Type.instance.decompose(2)).getToken();
        LongToken first = token1.compareTo(token2) < 0 ? token1 : token2;
        LongToken last = first == token1 ? token2 : token1;
        LongToken middle = new LongToken(first.token / 2 + last.token / 2);

        // this node replicates (last, first] and (middle, last] with its partner; another node replicates the gap
        // (first, middle] with the partner
        ring.tokenMetadata.updateNormalTokens(ImmutableList.of(first, last), FBUtilities.getBroadcastAddressAndPort());
        ring.tokenMetadata.updateNormalTokens(ImmutableList.of(new LongToken(first.token + 1), new LongToken(last.token - 1)), ring.partnerAddress);
        ring.join("127.0.0.2", middle.token);

        execute("DELETE FROM %s WHERE k = 1");
        execute("DELETE FROM %s WHERE k = 2");
        Util.flush(cfs);
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertEquals(first, sstable.getFirst().getToken());
        assertEquals(last, sstable.getLast().getToken());

        assertEquals(Collections.emptySet(), fullyExpired(cfs, sstable));

        cover(cfs, new Range<>(last, first), inTheFuture());
        assertEquals(Collections.emptySet(), fullyExpired(cfs, sstable));

        cover(cfs, new Range<>(middle, last), inTheFuture());
        assertEquals(Collections.singleton(sstable), fullyExpired(cfs, sstable));
        compact(cfs);
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void validationKeepsUncoveredExpiredTombstone() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true);
        execute("DELETE FROM %s WHERE k = 1");
        Util.flush(cfs);
        long deletionTime = partitionsOnDisk(cfs).get(1).localDeletionTime();
        // the tombstone is past its gc grace of zero
        long nowInSec = deletionTime + 10;

        try (CassandraValidationIterator validation = validate(cfs, nowInSec))
        {
            assertEquals(1, partitions(validation));
        }

        // a validation applies the history as it stood when it started
        try (CassandraValidationIterator validation = validate(cfs, nowInSec))
        {
            cover(cfs, deletionTime + 1);
            assertEquals(1, partitions(validation));
        }

        try (CassandraValidationIterator validation = validate(cfs, nowInSec))
        {
            assertEquals(0, partitions(validation));
        }
    }

    @Test
    public void uncoveredSSTableNotPickedForTombstoneCompaction() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true, ", 'tombstone_compaction_interval': '0'");
        execute("DELETE v FROM %s WHERE k = 1 AND c = 1");
        Util.flush(cfs);

        assertEquals(0, runBackgroundCompactions(cfs));
        assertEquals(1, cfs.getLiveSSTables().size());

        cover(cfs, inTheFuture());
        assertEquals(1, runBackgroundCompactions(cfs));
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }

    @Test
    public void sstableCoveredBeforeItsTombstonesNotPickedForTombstoneCompaction() throws Throwable
    {
        ColumnFamilyStore cfs = createTable(true, ", 'tombstone_compaction_interval': '0'");
        execute("DELETE v FROM %s WHERE k = 1 AND c = 1");
        Util.flush(cfs);
        long deletionTime = Iterables.getOnlyElement(cfs.getLiveSSTables()).getMaxLocalDeletionTime();

        cover(cfs, deletionTime - 3600);
        assertEquals(0, runBackgroundCompactions(cfs));
        assertEquals(1, cfs.getLiveSSTables().size());

        cover(cfs, inTheFuture());
        assertEquals(1, runBackgroundCompactions(cfs));
        assertTrue(cfs.getLiveSSTables().isEmpty());
    }
}
