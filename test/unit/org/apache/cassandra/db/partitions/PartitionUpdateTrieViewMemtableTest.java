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


package org.apache.cassandra.db.partitions;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.BasicCursorWalks;
import org.apache.cassandra.db.tries.BasicCursorWalks.Step;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.index.transactions.UpdateTransaction;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Tests that applying partition updates to a trie memtable through [PartitionUpdateTrieView] gives the same result as
/// applying them after converting them to [TriePartitionUpdate].
public class PartitionUpdateTrieViewMemtableTest extends CQLTester
{
    @Test
    public void testBTreeUpdates()
    {
        testUpdates(BTreePartitionUpdate.FACTORY, false);
    }

    @Test
    public void testStage2Updates()
    {
        testUpdates(TriePartitionUpdateStage2.FACTORY, false);
    }

    @Test
    public void testStage2UpdatesDistinctDeletions()
    {
        testUpdates(TriePartitionUpdateStage2.FACTORY, true);
    }

    private void testUpdates(PartitionUpdate.Factory factory, boolean distinctDeletions)
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ")");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, new Random(1), distinctDeletions, true);

        for (int round = 0; round < 20; ++round)
        {
            Memtable converted = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            Memtable viewed = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
            assertTrue(converted instanceof TrieMemtable);
            try
            {
                for (int i = 0; i < 100; ++i)
                {
                    PartitionUpdate update = generator.update();
                    try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                    {
                        converted.put(TriePartitionUpdate.asTrieUpdate(update), UpdateTransaction.NO_OP, opGroup);
                        viewed.put(update, UpdateTransaction.NO_OP, opGroup);
                    }
                }
                compare(metadata, converted, viewed, distinctDeletions);
            }
            finally
            {
                discard(converted);
                discard(viewed);
            }
        }
    }

    /// Deletions in deserialized updates that were made without collecting statistics, merged into a memtable that has
    /// no deletion branch for their partition: one with no data for it, and one with live data written through the
    /// view (as e.g. replaying the commit log does with a logged batch and its removal from the batchlog).
    @Test
    public void testDeserializedUpdatesWithoutCollectedStats() throws IOException
    {
        createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ")");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        for (PartitionUpdate.Factory factory : Arrays.asList(BTreePartitionUpdate.FACTORY, TriePartitionUpdateStage2.FACTORY))
        {
            for (PartitionUpdate update : PartitionUpdateTrieViewTest.updatesWithoutCollectedStats(metadata, factory))
            {
                PartitionUpdate deserialized = PartitionUpdateTrieViewTest.roundTrip(update, factory);
                for (boolean withLiveData : new boolean[]{ false, true })
                {
                    Memtable converted = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
                    Memtable viewed = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
                    try
                    {
                        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                        {
                            if (withLiveData)
                            {
                                PartitionUpdate live = liveDataUpdate(metadata, factory, update.partitionKey());
                                converted.put(TriePartitionUpdate.asTrieUpdate(live), UpdateTransaction.NO_OP, opGroup);
                                viewed.put(live, UpdateTransaction.NO_OP, opGroup);
                            }
                            converted.put(TriePartitionUpdate.asTrieUpdate(deserialized), UpdateTransaction.NO_OP, opGroup);
                            viewed.put(deserialized, UpdateTransaction.NO_OP, opGroup);
                        }
                        compare(metadata, converted, viewed, true);
                    }
                    finally
                    {
                        discard(converted);
                        discard(viewed);
                    }
                }
            }
        }
    }

    /// An update with live cells only, built by the factory with collected statistics.
    private static PartitionUpdate liveDataUpdate(TableMetadata metadata, PartitionUpdate.Factory factory, DecoratedKey key)
    {
        PartitionUpdate.Builder builder = factory.builder(metadata, key, metadata.regularAndStaticColumns(), 2);
        for (int ck = 1; ck <= 3; ++ck)
        {
            Row.Builder rb = BTreeRow.sortedBuilder();
            rb.newRow(metadata.comparator.make(1, ck));
            rb.addPrimaryKeyLivenessInfo(LivenessInfo.create(5, 1_000_000));
            rb.addCell(BufferCell.live(metadata.getColumn(ByteBufferUtil.bytes("r1")), 5, ByteBufferUtil.bytes(ck)));
            builder.add(rb.build());
        }
        return builder.build();
    }

    /// The live data size that the memtable tracks as updates are merged into it must be the size of the data it
    /// holds, whatever the updates replace or delete.
    @Test
    public void testLiveDataSizeMatchesContent()
    {
        for (PartitionUpdate.Factory factory : Arrays.asList(TriePartitionUpdate.FACTORY,
                                                             TriePartitionUpdateStage2.FACTORY,
                                                             BTreePartitionUpdate.FACTORY))
        {
            createTable("CREATE TABLE %s (" + RandomPartitionUpdates.TABLE_COLUMNS + ")");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TableMetadata metadata = cfs.metadata();
            RandomPartitionUpdates generator = new RandomPartitionUpdates(metadata, factory, new Random(2), true, true);
            for (int round = 0; round < 20; ++round)
            {
                Memtable memtable = cfs.createMemtable(new AtomicReference<>(CommitLogPosition.NONE));
                try
                {
                    for (int i = 0; i < 100; ++i)
                    {
                        PartitionUpdate update = generator.update();
                        try (OpOrder.Group opGroup = Keyspace.writeOrder.start())
                        {
                            memtable.put(update, UpdateTransaction.NO_OP, opGroup);
                        }
                        assertEquals("After update " + i + " of round " + round + " with " + factory + ": " + update + "\n" + ((TrieMemtable) memtable).dump(),
                                     contentDataSize(metadata, memtable),
                                     memtable.getLiveDataSize());
                    }
                }
                finally
                {
                    discard(memtable);
                }
            }
        }
    }

    /// The size of the data the memtable holds, counted as the memtable counts it: cells, primary key liveness and one
    /// side of every deletion boundary.
    private static long contentDataSize(TableMetadata metadata, Memtable memtable)
    {
        long size = 0;
        for (Partition partition : partitions(metadata, memtable))
            for (Step step : BasicCursorWalks.walk(((TrieBackedPartition) partition).trie.basicCursor(Direction.FORWARD)))
                size += dataSize(step.content) + dataSize(step.deletion);
        return size;
    }

    private static long dataSize(Object content)
    {
        if (content instanceof CellData)
            return ((CellData<?, ?>) content).dataSizeWithoutPath();
        if (content instanceof LivenessInfo)
            return ((LivenessInfo) content).isEmpty() ? 0 : ((LivenessInfo) content).dataSize();
        if (content instanceof TrieTombstoneMarker)
        {
            TrieTombstoneMarker marker = (TrieTombstoneMarker) content;
            return marker.isBoundary() && marker.rightDeletion() != null ? marker.rightDeletion().dataSize() : 0;
        }
        return 0;
    }

    static void discard(Memtable memtable)
    {
        OpOrder.Barrier barrier = Keyspace.writeOrder.newBarrier();
        barrier.issue();
        memtable.switchOut(barrier, new AtomicReference<>(CommitLogPosition.NONE));
        barrier.await();
        memtable.discard();
    }

    /// Compare the memtable states, including the partitions' statistics (included in the partition markers' string
    /// representation). If `readRows` is true, also compare the rows and markers read from the memtables. (This is not
    /// done when deletions can have the same timestamp, because such updates can produce deletion boundaries that
    /// trie-backed partitions fail to convert to range tombstone markers.)
    static void compare(TableMetadata metadata, Memtable expected, Memtable actual, boolean readRows)
    {
        try
        {
            assertEquals(expected.partitionCount(), actual.partitionCount());
            assertEquals(expected.getLiveDataSize(), actual.getLiveDataSize());

            List<Partition> expectedPartitions = partitions(metadata, expected);
            List<Partition> actualPartitions = partitions(metadata, actual);
            assertEquals(expectedPartitions.size(), actualPartitions.size());
            for (int i = 0; i < expectedPartitions.size(); ++i)
            {
                TrieBackedPartition e = (TrieBackedPartition) expectedPartitions.get(i);
                TrieBackedPartition a = (TrieBackedPartition) actualPartitions.get(i);
                String message = "Partition " + e.partitionKey();
                assertEquals(message, e.partitionKey(), a.partitionKey());
                compareTries(message, e, a);
                if (!readRows)
                    continue;
                assertEquals(message, e.partitionLevelDeletion(), a.partitionLevelDeletion());
                assertEquals(message, e.staticRow(), a.staticRow());
                assertEquals(message, e.rowCount(), a.rowCount());
                assertEquals(message, e.tombstoneCount, a.tombstoneCount);
                assertEquals(message, unfiltereds(e), unfiltereds(a));
            }
        } catch (AssertionError e)
        {
            System.out.println(((TrieMemtable)expected).dump());
            System.out.println(((TrieMemtable)actual).dump());
            throw e;
        }
    }

    private static void compareTries(String message, TrieBackedPartition expected, TrieBackedPartition actual)
    {
        List<Step> e = BasicCursorWalks.walk(expected.trie.basicCursor(Direction.FORWARD));
        List<Step> a = BasicCursorWalks.walk(actual.trie.basicCursor(Direction.FORWARD));
        String details = message + "\nexpected\n" + e + "\nactual\n" + a;
        assertEquals(details, e.size(), a.size());
        for (int i = 0; i < e.size(); ++i)
        {
            Step es = e.get(i);
            Step as = a.get(i);
            assertTrue(details, Arrays.equals(es.path, as.path));
            assertEquals(details, es.onReturnPath, as.onReturnPath);
            assertEquals(details, es.isDeletionBranchRoot, as.isDeletionBranchRoot);
            // Memtable content objects do not implement equals; compare their representations.
            assertEquals(details, String.valueOf(es.content), String.valueOf(as.content));
            assertEquals(details, es.deletion, as.deletion);
        }
    }

    private static List<Partition> partitions(TableMetadata metadata, Memtable memtable)
    {
        List<Partition> partitions = new ArrayList<>();
        try (UnfilteredPartitionIterator iterator = memtable.partitionIterator(ColumnFilter.all(metadata),
                                                                               DataRange.allData(metadata.partitioner),
                                                                               SSTableReadsListener.NOOP_LISTENER))
        {
            while (iterator.hasNext())
            {
                try (UnfilteredRowIterator partition = iterator.next())
                {
                    partitions.add(memtable.getPartition(partition.partitionKey()));
                }
            }
        }
        return partitions;
    }

    private static List<Unfiltered> unfiltereds(Partition partition)
    {
        List<Unfiltered> list = new ArrayList<>();
        try (UnfilteredRowIterator iterator = partition.unfilteredIterator())
        {
            while (iterator.hasNext())
                list.add(iterator.next());
        }
        return list;
    }
}
