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

package org.apache.cassandra.index.sai.memory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeys;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class MemtableKeyRangeIteratorSkipToTest extends SAITester
{
    private static final int NUM_KEYS = 20;
    private static final int NUM_CLUSTERINGS = 3;

    /**
     * Two consecutive skipTo calls, the second one past the last partition of the memtable,
     * must leave the iterator exhausted.
     */
    @Test
    public void testConsecutiveSkipToPastTheEnd() throws IOException
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b int)");
        List<DecoratedKey> keys = sortedKeys();

        // the memtable only has the partition with the lowest token
        execute("INSERT INTO %s (k, a, b) VALUES (?, 0, 0)", Int32Type.instance.compose(keys.get(0).getKey()));

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator,
                                                        Version.current(KEYSPACE).onDiskFormat().indexFeatureSet());
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> all = new Range<>(min, min);

        try (MemtableKeyRangeIterator iterator = new MemtableKeyRangeIterator(memtable, factory, all))
        {
            // what ResultRetriever does before the first key is fetched
            iterator.skipTo(factory.createTokenOnly(cfs.getPartitioner().getMinimumToken()));
            // what KeyRangeIntersectionIterator does when another range is at a higher key
            PrimaryKey target = factory.create(keys.get(1), Clustering.EMPTY);
            iterator.skipTo(target);

            if (iterator.hasNext())
                assertTrue("skipTo(" + target + ") returned a smaller key: " + iterator.peek(),
                           iterator.peek().compareTo(target) >= 0);
            assertFalse(iterator.hasNext());
        }
    }

    /**
     * A skip below the start of the range of the iterator returns the first key of the range.
     */
    @Test
    public void testSkipBelowTheStartOfTheRange() throws IOException
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int k = 0; k < NUM_KEYS; k++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, 0, 0)", k);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator,
                                                        Version.current(KEYSPACE).onDiskFormat().indexFeatureSet());
        List<DecoratedKey> keys = sortedKeys();
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> fromFifth = new Range<>(keys.get(5).getToken().minKeyBound(), min);

        try (MemtableKeyRangeIterator iterator = new MemtableKeyRangeIterator(memtable, factory, fromFifth))
        {
            iterator.skipTo(factory.createTokenOnly(keys.get(2).getToken()));
            assertEquals(keys.get(5), iterator.next().partitionKey());
        }
    }

    /**
     * A skip to the key of the static row of the current partition, which compares equal to every key of the
     * partition, doesn't go back into rows already returned.
     */
    @Test
    public void testSkipToStaticKeyOfCurrentPartition() throws IOException
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 1, 0, 0)");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 2, 0)");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 3, 0)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator,
                                                        Version.current(KEYSPACE).onDiskFormat().indexFeatureSet());
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> all = new Range<>(min, min);

        try (MemtableKeyRangeIterator iterator = new MemtableKeyRangeIterator(memtable, factory, all))
        {
            PrimaryKey first = iterator.next();
            assertEquals(1, clustering(first));
            PrimaryKey staticKey = factory.create(first.partitionKey(), Clustering.STATIC_CLUSTERING);
            iterator.skipTo(staticKey);
            assertEquals(2, clustering(iterator.next()));
            iterator.skipTo(staticKey);
            iterator.skipTo(first);
            assertEquals(3, clustering(iterator.next()));
            iterator.skipTo(staticKey);
            assertFalse(iterator.hasNext());
        }
    }

    /**
     * A skip to the key of the static row of a partition after a skip to one of its rows, with no key read in between,
     * doesn't go back to the start of the partition.
     */
    @Test
    public void testSkipToStaticKeyAfterSkipToRowOfPartition() throws IOException
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, s, v) VALUES (0, 1, 0, 0)");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 2, 0)");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 3, 0)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getTracker().getView().getCurrentMemtable();
        PrimaryKey.Factory factory = PrimaryKey.factory(cfs.metadata().comparator,
                                                        Version.current(KEYSPACE).onDiskFormat().indexFeatureSet());
        PartitionPosition min = cfs.getPartitioner().getMinimumToken().minKeyBound();
        AbstractBounds<PartitionPosition> all = new Range<>(min, min);
        DecoratedKey partition = cfs.metadata().partitioner.decorateKey(Int32Type.instance.decompose(0));

        try (MemtableKeyRangeIterator iterator = new MemtableKeyRangeIterator(memtable, factory, all))
        {
            iterator.skipTo(factory.create(partition, Clustering.make(Int32Type.instance.decompose(2))));
            iterator.skipTo(factory.create(partition, Clustering.STATIC_CLUSTERING));
            assertEquals(2, clustering(iterator.next()));
        }
    }

    private static int clustering(PrimaryKey key)
    {
        return Int32Type.instance.compose(key.clustering().bufferAt(0));
    }

    /**
     * End-to-end: an intersection between an EQ clause matching only flushed rows with high tokens
     * and negated clauses that scan the memtable, which only holds a row with a lower token.
     */
    @Test
    public void testIntersectionWithNegationOverMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, b varint, c varint, s set<int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
        disableQueryOptimization();
        List<DecoratedKey> keys = sortedKeys();

        int first = Int32Type.instance.compose(keys.get(0).getKey());
        int last = Int32Type.instance.compose(keys.get(NUM_KEYS - 1).getKey());

        for (int i = 1; i < NUM_KEYS - 1; i++)
            execute("INSERT INTO %s (k, a, b, c, s) VALUES (?, 1, 1, 1, {1})", Int32Type.instance.compose(keys.get(i).getKey()));
        flush();

        // The memtable has the partitions with the lowest and the highest tokens, and they don't match the EQ clause.
        // The last partition is out of the queried range, it is there to make the memtable overlap the sstable.
        execute("INSERT INTO %s (k, a, b, c, s) VALUES (?, 0, 1, 1, {1})", first);
        execute("INSERT INTO %s (k, a, b, c, s) VALUES (?, 0, 1, 1, {1})", last);

        // only the unflushed case exercises the memtable scan, the flushed one is there for completeness
        beforeAndAfterFlush(() -> {
            assertRowCount(execute("SELECT k FROM %s WHERE a = 1 AND b != 0 AND token(k) < token(?)", last), NUM_KEYS - 2);
            assertRowCount(execute("SELECT k FROM %s WHERE a = 1 AND s NOT CONTAINS 0 AND token(k) < token(?)", last), NUM_KEYS - 2);
            assertRowCount(execute("SELECT k FROM %s WHERE a = 1 AND (b != 0 OR c != 0) AND token(k) < token(?)", last), NUM_KEYS - 2);
        });
    }

    /**
     * An intersection with an index on a static column can skip to a partition's static key after
     * skipping to one of its rows, with no key read in between. The static key sorts before the rows
     * in the set, so the second skip must not move the iterator back, nor fail.
     */
    @Test
    public void testSkipToStaticKeyAfterSkipToRow() throws IOException
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        PrimaryKey.Factory factory = rowAwareFactory();
        DecoratedKey partition = sortedKeys().get(0);

        try (TrieMemoryIndex.SortedSetKeyRangeIterator iterator = rows(factory, partition))
        {
            iterator.skipTo(row(factory, partition, 1));
            iterator.skipTo(factory.create(partition, Clustering.STATIC_CLUSTERING));
            assertEquals(row(factory, partition, 1), iterator.next());
        }
    }

    /**
     * A skip to the token or to the partition of the target of an earlier skip, with no key read in between, doesn't
     * go back to the first row of the partition.
     */
    @Test
    public void testSkipToTokenOrPartitionAfterSkipToRow() throws IOException
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY(pk, ck))");
        PrimaryKey.Factory factory = rowAwareFactory();
        DecoratedKey partition = sortedKeys().get(0);

        for (PrimaryKey target : List.of(factory.createTokenOnly(partition.getToken()),
                                         factory.createPartitionKeyOnly(partition)))
        {
            try (TrieMemoryIndex.SortedSetKeyRangeIterator iterator = rows(factory, partition))
            {
                iterator.skipTo(row(factory, partition, 2));
                iterator.skipTo(target);
                assertEquals(row(factory, partition, 2), iterator.next());
            }
        }
    }

    /**
     * A static key equals the rows of its partition with {@code compareTo}, so a skip to one of them after reading the
     * static key must not be taken for a skip backwards.
     */
    @Test
    public void testSkipToRowAfterReadingStaticKey() throws IOException
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        PrimaryKey.Factory factory = rowAwareFactory();
        DecoratedKey partition = sortedKeys().get(0);
        PrimaryKey staticKey = factory.create(partition, Clustering.STATIC_CLUSTERING);

        PrimaryKeys keys = new PrimaryKeys();
        keys.addAndIncrementFrequency(staticKey);
        for (int ck = 0; ck < 3; ck++)
            keys.addAndIncrementFrequency(row(factory, partition, ck));

        // an index that has the keys of the rows and the static ones, as those on partition key columns do
        try (TrieMemoryIndex.SortedSetKeyRangeIterator iterator = new TrieMemoryIndex.SortedSetKeyRangeIterator(keys.keys(), false))
        {
            PrimaryKey first = iterator.next();
            assertTrue(first.isStaticRow());
            iterator.skipTo(row(factory, partition, 2));
            PrimaryKey second = iterator.next();
            assertFalse(second.isStaticRow());
            assertEquals(row(factory, partition, 2), second);
            assertFalse(iterator.hasNext());
        }
    }

    private PrimaryKey.Factory rowAwareFactory()
    {
        return PrimaryKey.factory(getCurrentColumnFamilyStore().metadata().comparator, Version.LATEST.onDiskFormat().indexFeatureSet());
    }

    private static PrimaryKey row(PrimaryKey.Factory factory, DecoratedKey partition, int ck)
    {
        return factory.create(partition, Clustering.make(Int32Type.instance.decompose(ck)));
    }

    /**
     * @return an iterator on the keys of the rows 0, 1 and 2 of the given partition
     */
    private static TrieMemoryIndex.SortedSetKeyRangeIterator rows(PrimaryKey.Factory factory, DecoratedKey partition)
    {
        PrimaryKeys keys = new PrimaryKeys();
        for (int ck = 0; ck < NUM_CLUSTERINGS; ck++)
            keys.addAndIncrementFrequency(row(factory, partition, ck));
        return new TrieMemoryIndex.SortedSetKeyRangeIterator(keys.keys(), false);
    }

    private List<DecoratedKey> sortedKeys()
    {
        List<DecoratedKey> keys = new ArrayList<>();
        for (int k = 0; k < NUM_KEYS; k++)
            keys.add(getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(k)));
        keys.sort(Comparator.naturalOrder());
        return keys;
    }
}
