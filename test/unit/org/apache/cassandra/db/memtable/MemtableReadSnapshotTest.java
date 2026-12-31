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
package org.apache.cassandra.db.memtable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

/// A memtable read sees the partition as it was when the read started: updates applied while the read is part-way
/// through the partition, behind or ahead of its position, are not visible to it.
@RunWith(Parameterized.class)
public class MemtableReadSnapshotTest extends CQLTester
{
    private static final int ROWS = 10;
    private static final int STEP = 5;
    private static final String LONG_PREFIX = Strings.repeat("x", 150);

    @Parameterized.Parameter()
    public String memtableClass;

    private String prefix;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean skipSharded = mode != null && mode.isBefore(CassandraVersion.CASSANDRA_5_0.major);

        ImmutableList.Builder<Object> params = ImmutableList.builder();
        params.add("skiplist");
        if (!skipSharded)
        {
            params.add("skiplist_sharded");
            params.add("skiplist_sharded_locking");
        }
        params.add("trie", "trie_stage1", "trie_stage2", "trie_stage3", "persistent_memory");
        return params.build();
    }

    @Test
    public void testRowsBehindAndAhead() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(1));
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(8));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 1)", key(8) + 'a');
        });
    }

    @Test
    public void testRowsBehindAndAheadReversed() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, true, () -> {
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(8));
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(1));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 1)", key(1) + 'a');
        });
    }

    @Test
    public void testRowsBehindAndAheadInSlices() throws Throwable
    {
        populate("");
        Slices slices = new Slices.Builder(getCurrentColumnFamilyStore().getComparator())
                        .add(Slice.make(clustering(0), clustering(STEP - 1)))
                        .add(Slice.make(clustering(STEP + 1), clustering(ROWS)))
                        .build();
        assertReadUnchanged(slices, false, () -> {
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(1));
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(8));
        });
    }

    @Test
    public void testLongKeys() throws Throwable
    {
        populate(LONG_PREFIX);
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(1));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 1)", key(8) + 'a');
        });
        assertReadUnchanged(Slices.ALL, true, () -> {
            execute("UPDATE %s SET v = 2 WHERE k = 0 AND c = ?", key(8));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 2)", key(1) + 'a');
        });
    }

    @Test
    public void testColumnsAndElementsBehindAndAhead() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("UPDATE %s SET m[-1] = -1 WHERE k = 0 AND c = ?", key(1));
            execute("UPDATE %s SET st = st + {-1} WHERE k = 0 AND c = ?", key(1));
            execute("UPDATE %s SET w = 1 WHERE k = 0 AND c = ?", key(8));
            execute("UPDATE %s SET m[20] = 20 WHERE k = 0 AND c = ?", key(8));
            execute("UPDATE %s SET st = st + {20} WHERE k = 0 AND c = ?", key(8));
        });
    }

    @Test
    public void testStaticRowAndRowAhead() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("UPDATE %s SET s = 1 WHERE k = 0");
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(8));
        });
    }

    @Test
    public void testDeletionsBehind() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("DELETE FROM %s WHERE k = 0 AND c = ?", key(1));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 1)", key(8) + 'a');
        });

        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("DELETE FROM %s WHERE k = 0 AND c >= ? AND c < ?", key(1), key(3));
            execute("UPDATE %s SET v = 1 WHERE k = 0 AND c = ?", key(8));
        });
    }

    @Test
    public void testDeletionsAhead() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> execute("DELETE FROM %s WHERE k = 0 AND c = ?", key(8)));
        populate("");
        assertReadUnchanged(Slices.ALL, true, () -> execute("DELETE FROM %s WHERE k = 0 AND c = ?", key(1)));
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> execute("DELETE FROM %s WHERE k = 0 AND c >= ? AND c < ?", key(7), key(9)));
        populate("");
        assertReadUnchanged(Slices.ALL, true, () -> execute("DELETE FROM %s WHERE k = 0 AND c >= ? AND c < ?", key(1), key(3)));
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> execute("DELETE FROM %s WHERE k = 0"));
    }

    @Test
    public void testCollectionAndCellDeletionsAhead() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> execute("UPDATE %s SET m = {5: 5}, st = {5} WHERE k = 0 AND c = ?", key(8)));
        populate("");
        assertReadUnchanged(Slices.ALL, true, () -> execute("UPDATE %s SET m = {5: 5}, st = {5} WHERE k = 0 AND c = ?", key(1)));
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            execute("UPDATE %s SET m = null, st = null WHERE k = 0 AND c = ?", key(8));
            execute("DELETE m[0], v FROM %s WHERE k = 0 AND c = ?", key(7));
            execute("UPDATE %s SET st = st - {10} WHERE k = 0 AND c = ?", key(6));
        });
    }

    @Test
    public void testDeletionsAndWritesAheadRepeated() throws Throwable
    {
        populate("");
        assertReadUnchanged(Slices.ALL, false, () -> {
            for (int round = 0; round < 30; ++round)
            {
                execute("DELETE FROM %s WHERE k = 0 AND c = ?", key(8));
                execute("UPDATE %s SET m = {5: 5}, st = {5} WHERE k = 0 AND c = ?", key(7));
                execute("INSERT INTO %s (k, c, v, w, m, st) VALUES (0, ?, ?, 0, {0: 0, 10: 10}, {0, 10})", key(8), round);
                execute("UPDATE %s SET m = {0: 0, 10: 10}, st = {0, 10} WHERE k = 0 AND c = ?", key(7));
                execute("DELETE FROM %s WHERE k = 0 AND c >= ? AND c < ?", key(5), key(7));
                execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", key(6), round);
            }
        });
    }

    @Test
    public void testReusedCells() throws Throwable
    {
        populate("");
        for (int round = 1; round <= 50; ++round)
            updateAllRows(round);

        assertReadUnchanged(Slices.ALL, false, () -> {
            for (int round = 51; round <= 100; ++round)
                updateAllRows(round);
        });
    }

    /// Several walks of one partition object (static row, a row and the rows) see the partition as it was when the
    /// object was created.
    @Test
    public void testPartitionWalkedAgain() throws Throwable
    {
        populate("");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        Assume.assumeTrue("Skip-list partitions are not snapshots, reads use one iterator",
                          memtable instanceof TrieMemtable || memtable instanceof AbstractTrieMemtable);

        try (OpOrder.Group group = cfs.readOrdering.start())
        {
            Partition partition = memtable.getPartition(partitionKey());
            String staticRow = partition.staticRow().toString(cfs.metadata(), true);
            String row = partition.getRow(clustering(STEP)).toString(cfs.metadata(), true);
            List<String> rows = new ArrayList<>();
            read(partition.unfilteredIterator(), rows, Integer.MAX_VALUE);

            List<String> seen = new ArrayList<>();
            Iterator<Unfiltered> iterator = partition.unfilteredIterator();
            read(iterator, seen, STEP);
            execute("UPDATE %s SET s = 1 WHERE k = 0");
            execute("UPDATE %s SET v = 1, m[-1] = -1, st = st + {-1} WHERE k = 0 AND c = ?", key(STEP));
            execute("UPDATE %s SET w = 1, m[20] = 20, st = st + {20} WHERE k = 0 AND c = ?", key(STEP));
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 1)", key(8) + 'a');
            Assert.assertSame(memtable, cfs.getCurrentMemtable());
            read(iterator, seen, Integer.MAX_VALUE);

            Assert.assertEquals(staticRow, partition.staticRow().toString(cfs.metadata(), true));
            Assert.assertEquals(row, partition.getRow(clustering(STEP)).toString(cfs.metadata(), true));
            Assert.assertEquals(rows, seen);
        }
    }

    private void populate(String prefix) throws Throwable
    {
        this.prefix = prefix;
        createTable("CREATE TABLE %s (k int, c text, s int static, v int, w int, m map<int, int>, st set<int>, PRIMARY KEY (k, c))" +
                    " WITH memtable = '" + memtableClass + "'");
        execute("UPDATE %s SET s = 0 WHERE k = 0");
        for (int i = 0; i < ROWS; ++i)
            execute("INSERT INTO %s (k, c, v, w, m, st) VALUES (0, ?, 0, 0, {0: 0, 10: 10}, {0, 10})", key(i));
    }

    private void updateAllRows(int value) throws Throwable
    {
        for (int i = 0; i < ROWS; ++i)
            execute("UPDATE %s SET v = ?, w = ?, m[1] = ? WHERE k = 0 AND c = ?", value, value, value, key(i));
    }

    /// Reads the partition up to the middle, applies `updates`, finishes the read and checks that it returned what a
    /// read before the updates did, and that the updates changed what a new read returns.
    private void assertReadUnchanged(Slices slices, boolean reversed, ThrowingRunnable updates) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        List<String> before = new ArrayList<>();
        List<String> seen = new ArrayList<>();
        try (OpOrder.Group group = cfs.readOrdering.start())
        {
            readAll(memtable, slices, reversed, before);
            try (UnfilteredRowIterator iterator = rowIterator(memtable, slices, reversed))
            {
                seen.add(iterator.partitionLevelDeletion().toString());
                seen.add(iterator.staticRow().toString(cfs.metadata(), true));
                read(iterator, seen, STEP);
                updates.run();
                Assert.assertSame(memtable, cfs.getCurrentMemtable());
                read(iterator, seen, Integer.MAX_VALUE);
            }
        }
        Assert.assertEquals(before, seen);

        List<String> after = new ArrayList<>();
        try (OpOrder.Group group = cfs.readOrdering.start())
        {
            readAll(memtable, slices, reversed, after);
        }
        Assert.assertNotEquals(before, after);
    }

    private void readAll(Memtable memtable, Slices slices, boolean reversed, List<String> into)
    {
        try (UnfilteredRowIterator iterator = rowIterator(memtable, slices, reversed))
        {
            into.add(iterator.partitionLevelDeletion().toString());
            into.add(iterator.staticRow().toString(memtable.metadata(), true));
            read(iterator, into, Integer.MAX_VALUE);
        }
    }

    private UnfilteredRowIterator rowIterator(Memtable memtable, Slices slices, boolean reversed)
    {
        return memtable.rowIterator(partitionKey(), slices, ColumnFilter.all(memtable.metadata()), reversed, SSTableReadsListener.NOOP_LISTENER);
    }

    private void read(Iterator<Unfiltered> iterator, List<String> into, int count)
    {
        for (int i = 0; i < count && iterator.hasNext(); ++i)
            into.add(iterator.next().toString(getCurrentColumnFamilyStore().metadata(), true));
    }

    private DecoratedKey partitionKey()
    {
        return getCurrentColumnFamilyStore().getPartitioner().decorateKey(Int32Type.instance.decompose(0));
    }

    private Clustering<?> clustering(int i)
    {
        return getCurrentColumnFamilyStore().getComparator().make(key(i));
    }

    private String key(int i)
    {
        return prefix + String.format("%02d", i);
    }
}
