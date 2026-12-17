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
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;

/// Data written to a trie memtable with a timestamp lower than or equal to a deletion in its partition is not kept in
/// the memtable, whether or not the partition's deletions are newer than the data written before.
public class TrieMemtableShadowedDataTest extends CQLTester
{
    @Test
    public void testCollectionElements() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>, v int) WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, m, v) VALUES (1, {'a': 'x'}, 1) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 20 SET m['b'] = 'y' WHERE k = 1");
        execute("UPDATE %s USING TIMESTAMP 5 SET m['c'] = 'z' WHERE k = 1");
        assertEquals(List.of("a", "b"), memtableMapKeys());

        // the overwrite deletes the map at timestamp 29
        execute("UPDATE %s USING TIMESTAMP 30 SET m = {'d': 'w'} WHERE k = 1");
        execute("UPDATE %s USING TIMESTAMP 25 SET m['e'] = 'v' WHERE k = 1");
        execute("UPDATE %s USING TIMESTAMP 29 SET m['f'] = 'u' WHERE k = 1");
        execute("UPDATE %s USING TIMESTAMP 35 SET m['g'] = 't' WHERE k = 1");
        assertEquals(List.of("d", "g"), memtableMapKeys());
        assertRows(execute("SELECT m, v FROM %s WHERE k = 1"), row(map("d", "w", "g", "t"), 1));
    }

    @Test
    public void testPartitionDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, c, s, v) VALUES (1, 1, 1, 1) USING TIMESTAMP 10");
        execute("DELETE FROM %s USING TIMESTAMP 40 WHERE k = 1");
        execute("INSERT INTO %s (k, c, s, v) VALUES (1, 2, 2, 2) USING TIMESTAMP 35");
        execute("UPDATE %s USING TIMESTAMP 40 SET s = 3 WHERE k = 1");
        execute("INSERT INTO %s (k, c) VALUES (1, 4) USING TIMESTAMP 40");
        assertEquals(List.of(), memtableRows());

        execute("UPDATE %s USING TIMESTAMP 45 SET s = 4 WHERE k = 1");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 3, 3) USING TIMESTAMP 45");
        assertEquals(List.of("static", "3"), memtableRows());
        assertRows(execute("SELECT c, s, v FROM %s WHERE k = 1"), row(3, 4, 3));
    }

    @Test
    public void testRowAndRangeDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 0, 0) USING TIMESTAMP 10");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE k = 1 AND c >= 1 AND c <= 3");
        execute("DELETE FROM %s USING TIMESTAMP 30 WHERE k = 1 AND c = 5");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 2, 2) USING TIMESTAMP 15 AND TTL 1000");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 3, 3) USING TIMESTAMP 20");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 4, 4) USING TIMESTAMP 15");
        execute("INSERT INTO %s (k, c, v) VALUES (1, 5, 5) USING TIMESTAMP 30");
        assertEquals(List.of("0", "4"), memtableRows());

        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1) USING TIMESTAMP 31");
        assertEquals(List.of("0", "1", "4"), memtableRows());
        assertRows(execute("SELECT c, v FROM %s WHERE k = 1"), row(0, 0), row(1, 1), row(4, 4));
    }

    @Test
    public void testReceivedUpdateWithStatsAboveItsTimestamps() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        execute("DELETE FROM %s USING TIMESTAMP 60 WHERE k = 1");
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1).timestamp(50);
        builder.row(1).add("v", 1);
        PartitionUpdate update = builder.build();
        // as sent by a node whose withUpdatedTimestamps keeps the update's original stats
        EncodingStats staleStats = new EncodingStats(100, update.stats().minLocalDeletionTime, update.stats().minTTL);
        PartitionUpdate stale;
        try (UnfilteredRowIterator iterator = update.unfilteredIterator())
        {
            stale = currentTableMetadata().partitionUpdateFactory().fromIterator(new WrappingUnfilteredRowIterator()
            {
                public UnfilteredRowIterator wrapped()
                {
                    return iterator;
                }

                public EncodingStats stats()
                {
                    return staleStats;
                }
            });
        }
        int version = MessagingService.current_version;
        new Mutation(PartitionUpdate.fromBytes(PartitionUpdate.toBytes(stale, version), version)).apply();
        assertEquals(List.of(), memtableRows());
        assertEmpty(execute("SELECT * FROM %s WHERE k = 1"));
    }

    @Test
    public void testMergedUpdate() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        long epoch = EncodingStats.TIMESTAMP_EPOCH;
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 1", epoch + 1);
        PartitionUpdate.SimpleBuilder older = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1).timestamp(epoch);
        older.row(1).add("v", 1);
        PartitionUpdate.SimpleBuilder newer = PartitionUpdate.simpleBuilder(currentTableMetadata(), 1).timestamp(epoch + 2);
        newer.row(2).add("v", 2);
        // the merged update's stats leave out the epoch timestamp
        new Mutation(PartitionUpdate.merge(List.of(older.build(), newer.build()))).apply();
        assertEquals(List.of("2"), memtableRows());
        assertRows(execute("SELECT c, v FROM %s WHERE k = 1"), row(2, 2));
    }

    /// The rows with live data in partition 1 in the memtable, with the static row first.
    private List<String> memtableRows()
    {
        List<String> rows = new ArrayList<>();
        long nowInSec = FBUtilities.nowInSeconds();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (UnfilteredRowIterator partition = cfs.getCurrentMemtable().rowIterator(cfs.decorateKey(ByteBufferUtil.bytes(1))))
        {
            if (partition == null)
                return rows;
            if (partition.staticRow().hasLiveData(nowInSec, false))
                rows.add("static");
            while (partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow() && ((Row) unfiltered).hasLiveData(nowInSec, false))
                    rows.add(Int32Type.instance.compose(((Row) unfiltered).clustering().bufferAt(0)).toString());
            }
        }
        return rows;
    }

    private List<String> memtableMapKeys()
    {
        List<String> keys = new ArrayList<>();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (UnfilteredRowIterator partition = cfs.getCurrentMemtable().rowIterator(cfs.decorateKey(ByteBufferUtil.bytes(1))))
        {
            Row row = (Row) partition.next();
            ComplexColumnData map = row.getComplexColumnData(cfs.metadata().getColumn(ByteBufferUtil.bytes("m")));
            if (map != null)
                for (Cell<?> cell : map)
                    keys.add(UTF8Type.instance.compose(cell.path().get(0)));
        }
        return keys;
    }
}
