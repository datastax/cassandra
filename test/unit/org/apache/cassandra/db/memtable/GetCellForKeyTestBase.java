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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.collect.ImmutableSet;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.Partition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.NativeCell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/// Checks that every memtable's [Memtable#getCellForKey] returns the cell its partition's `getRow` holds, for live,
/// overwritten, expiring, deleted, shadowed (row, range and partition deletions, with older and newer timestamps),
/// static and dropped-column cells, and that the cell it returns is on heap. Subclasses pick the allocation type.
public abstract class GetCellForKeyTestBase extends CQLTester
{
    private static final String[] MEMTABLES = { "skiplist", "skiplist_sharded", "trie_stage1", "trie_stage2", "trie_stage3", "trie" };
    // the memtables whose getRow filters stored cells (the others return them as stored)
    private static final Set<String> FILTERING = ImmutableSet.of("skiplist", "skiplist_sharded", "trie_stage1", "trie_stage2");
    private static final int PARTITIONS = 20;
    private static final int ROWS = 8;
    private static final int OPS = 3000;
    private static final int REPLACEMENTS = 20_000;
    private static final long FUTURE = Long.MAX_VALUE / 2; // after the drop of w below

    @Test
    public void testGetCellForKeyMatchesGetRow()
    {
        for (String memtable : memtables())
            check(memtable);
    }

    /// Each write deletes a partition and inserts a newer value in one update, so a value is always there: a read during
    /// the write must find the one before it or the one after, never the old value under the new deletion.
    @Test
    public void testGetCellForKeyWhilePartitionIsReplaced() throws Exception
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            for (String memtable : memtables())
                checkReplacement(memtable, executor);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    private static List<String> memtables()
    {
        // sharded memtables require Cassandra 5.0+, so they are skipped in compatibility mode
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        List<String> memtables = new ArrayList<>(List.of(MEMTABLES));
        if (mode != null && mode.isBefore(CassandraVersion.CASSANDRA_5_0.major))
            memtables.remove("skiplist_sharded");
        return memtables;
    }

    private void checkReplacement(String memtableName, ExecutorService executor) throws Exception
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtableName + "'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 0) USING TIMESTAMP 1");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Memtable memtable = cfs.getCurrentMemtable();
        ColumnMetadata v = cfs.metadata().getColumn(ByteBufferUtil.bytes("v"));
        DecoratedKey key = cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(0));
        Clustering<?> clustering = cfs.getComparator().make(0);

        AtomicBoolean done = new AtomicBoolean();
        Future<int[]> reads = executor.submit(() -> {
            int found = 0;
            int missing = 0;
            while (!done.get())
            {
                try (OpOrder.Group group = cfs.readOrdering.start())
                {
                    if (memtable.getCellForKey(key, clustering, v) != null)
                        found++;
                    else
                        missing++;
                }
            }
            return new int[]{ found, missing };
        });
        try
        {
            for (int i = 1; i <= REPLACEMENTS; i++)
                execute("BEGIN UNLOGGED BATCH " +
                        "DELETE FROM %1$s USING TIMESTAMP ? WHERE pk = 0; " +
                        "INSERT INTO %1$s (pk, ck, v) VALUES (0, 0, ?) USING TIMESTAMP ?; " +
                        "APPLY BATCH", 2L * i, i, 2L * i + 1);
        }
        finally
        {
            done.set(true);
        }
        int[] counts = reads.get(1, TimeUnit.MINUTES);
        assertSame(memtableName + ": the memtable must not be flushed during the test", memtable, cfs.getCurrentMemtable());
        assertTrue(memtableName + ": cells must be found", counts[0] > 0);
        assertEquals(memtableName + ": reads that found no value, of " + (counts[0] + counts[1]), 0, counts[1]);
    }

    private void check(String memtableName)
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w text, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = '" + memtableName + "'");
        // w's cells written before its drop (all but those at FUTURE) are filtered as dropped
        execute("ALTER TABLE %s DROP w");
        execute("ALTER TABLE %s ADD w text");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();

        Random random = new Random(42);
        for (int i = 0; i < OPS; i++)
        {
            int pk = random.nextInt(PARTITIONS);
            int ck = random.nextInt(ROWS);
            long ts = random.nextInt(20) == 0 ? FUTURE + i : 1 + random.nextInt(1000);
            switch (random.nextInt(10))
            {
                case 0: case 1: case 2:
                    execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, i, "w" + i, ts);
                    break;
                case 3:
                    execute("UPDATE %s USING TTL 100000 AND TIMESTAMP ? SET v = ? WHERE pk = ? AND ck = ?", ts, i, pk, ck);
                    break;
                case 4:
                    execute("DELETE v FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", ts, pk, ck);
                    break;
                case 5:
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", ts, pk, ck);
                    break;
                case 6:
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck >= ? AND ck < ?", ts, pk, ck, ck + 1 + random.nextInt(3));
                    break;
                case 7:
                    if (random.nextInt(4) == 0)
                        execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ?", ts, pk);
                    break;
                case 8:
                    execute("INSERT INTO %s (pk, s) VALUES (?, ?) USING TIMESTAMP ?", pk, i, ts);
                    break;
                default:
                    execute("DELETE s FROM %s USING TIMESTAMP ? WHERE pk = ?", ts, pk);
            }
        }

        compare(memtableName, cfs.getCurrentMemtable(), cfs);
    }

    private void compare(String memtableName, Memtable memtable, ColumnFamilyStore cfs)
    {
        ColumnMetadata s = cfs.metadata().getColumn(ByteBufferUtil.bytes("s"));
        ColumnMetadata v = cfs.metadata().getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata w = cfs.metadata().getColumn(ByteBufferUtil.bytes("w"));
        int live = 0;
        int filtered = 0; // stored, but not returned by getRow
        for (int pk = 0; pk <= PARTITIONS; pk++) // PARTITIONS is never written
        {
            DecoratedKey key = cfs.getPartitioner().decorateKey(Int32Type.instance.decompose(pk));
            for (int ck = -1; ck <= ROWS; ck++) // -1 and ROWS are never written
            {
                Clustering<?> clustering = ck < 0 ? Clustering.STATIC_CLUSTERING : cfs.getComparator().make(ck);
                ColumnMetadata[] columns = ck < 0 ? new ColumnMetadata[]{ s } : new ColumnMetadata[]{ v, w };
                for (ColumnMetadata column : columns)
                {
                    String what = memtableName + " pk " + pk + " ck " + ck + " " + column.name;
                    Cell<?> expected = getRowCell(memtable, key, clustering, column);
                    Cell<?> actual = memtable.getCellForKey(key, clustering, column);
                    assertEquals(what, expected, actual);
                    if (actual != null)
                    {
                        // an empty value (a tombstone's) holds no data, and BufferCell.clone keeps such cells as they are
                        assertFalse(what + " must be on heap", actual instanceof NativeCell
                                                               || (actual.buffer().hasRemaining() && actual.buffer().isDirect()));
                        live++;
                    }
                    else
                    {
                        ByteBuffer stored = memtable.unsafeGetStoredCellValue(key, clustering, column);
                        if (stored != null)
                            filtered++;
                    }
                }
            }
        }
        assertTrue(memtableName + ": cells must be found", live > 0);
        if (FILTERING.contains(memtableName))
            assertTrue(memtableName + ": stored cells must be filtered", filtered > 0);
    }

    /// The cell the generic [AbstractMemtable#getCellForKey] returns: the one in the partition's `getRow`.
    private static Cell<?> getRowCell(Memtable memtable, DecoratedKey key, Clustering<?> clustering, ColumnMetadata column)
    {
        Partition partition = memtable.getPartition(key);
        Row row = partition != null ? partition.getRow(clustering) : null;
        return row != null ? row.getCell(column) : null;
    }
}
