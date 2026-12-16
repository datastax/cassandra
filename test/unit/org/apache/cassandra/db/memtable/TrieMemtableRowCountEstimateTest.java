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

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link Memtable#estimateRowCount} divides {@link Memtable#getLiveDataSize()} by
 * {@link Memtable#getEstimatedAverageRowSize()}, so both must measure a row the same way. {@link TrieMemtable} does not
 * count keys (clustering, cell paths) in its live data size, so several tables here have long clustering and map keys.
 * The SAI query planner and the EstimatedRowCount table metric use this estimate.
 * <p>
 * The live data size counts 8 bytes for a primary key liveness, 20 bytes plus the value for a cell and 12 bytes for a
 * deletion.
 */
public class TrieMemtableRowCountEstimateTest extends CQLTester
{
    private static final int PARTITIONS = 10;
    private static final int ROWS_PER_PARTITION = 10;
    private static final int ROWS = PARTITIONS * ROWS_PER_PARTITION;

    @Test
    public void testTextClusteringAndCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, s set<int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                // A 64-byte clustering key and 32-byte map keys: neither is counted in the trie's live data size.
                // Setting whole collections also writes a complex deletion for each of them.
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m, s) VALUES (?, ?, ?, ?, ?)",
                        pk, ck, r,
                        map(String.format("%032d", 1), 1, String.format("%032d", 2), 2, String.format("%032d", 3), 3),
                        set(1, 2, 3));
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testCollectionAppends() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        // UPDATEs: no row marker and no complex deletion, only map cells with 32-byte keys
        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("UPDATE %s SET m = m + ? WHERE pk = ? AND ck = ?",
                        map(String.format("%032d", ck), ck, String.format("%032d", ck + 1), ck + 1), pk, ck);

        assertEstimatedRowCount();
    }

    @Test
    public void testOverwrites() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int round = 0; round < 3; round++)
            for (int pk = 0; pk < PARTITIONS; pk++)
                for (int r = 0; r < ROWS_PER_PARTITION; r++)
                    execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                            pk, String.format("%064d", r), round + r,
                            map(String.format("%032d", round), round, String.format("%032d", 9), 9));

        assertEstimatedRowCount();
    }

    @Test
    public void testTtls() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?) USING TTL 100000",
                        pk, String.format("%064d", r), r,
                        map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));

        assertEstimatedRowCount();
    }

    @Test
    public void testDeletesOfRowsWithData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                        pk, ck, r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));
                // all the data of the row is deleted after it was written
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testUpdates() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        // UPDATE does not write a primary key liveness
        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("UPDATE %s SET v = ?, m = ? WHERE pk = ? AND ck = ?",
                        r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2),
                        pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testDeletesOfUpdatedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("UPDATE %s SET v = ?, m = ? WHERE pk = ? AND ck = ?",
                        r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2), pk, ck);
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testBlindRowDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testBlindCollectionDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
                execute("DELETE m FROM %s WHERE pk = ? AND ck = ?", pk, String.format("%064d", r));

        assertEstimatedRowCount();
    }

    @Test
    public void testCollectionDeletesOfRowsWithData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, v int, m map<text, int>, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int r = 0; r < ROWS_PER_PARTITION; r++)
            {
                String ck = String.format("%064d", r);
                execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)",
                        pk, ck, r, map(String.format("%032d", 1), 1, String.format("%032d", 2), 2));
                execute("DELETE m FROM %s WHERE pk = ? AND ck = ?", pk, ck);
            }
        }

        assertEstimatedRowCount();
    }

    @Test
    public void testMixedRowSizes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)",
                        pk, ck, ByteBuffer.allocate((pk * ROWS_PER_PARTITION + ck) * 10));

        // 28 bytes and a value of 0, 10, ..., 990 bytes per row
        assertSizes(28 + 495, ROWS * 28 + 49500);
        assertEstimatedRowCount();
    }

    @Test
    public void testWithoutClustering() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v blob) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < ROWS; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, ByteBuffer.allocate(pk * 10));

        assertSizes(28 + 495, ROWS * 28 + 49500);
        assertEstimatedRowCount();
    }

    @Test
    public void testStaticRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s blob static, v int, PRIMARY KEY (pk, ck))" +
                    " WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            execute("UPDATE %s SET s = ? WHERE pk = ?", ByteBuffer.allocate(1000), pk);
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        }
        // partitions with only a static row
        for (int pk = PARTITIONS; pk < 2 * PARTITIONS; pk++)
            execute("UPDATE %s SET s = ? WHERE pk = ?", ByteBuffer.allocate(1000), pk);

        // static rows are in the live data size, but not in the average row size
        assertSizes(32, ROWS * 32 + 2 * PARTITIONS * 1020);
    }

    @Test
    public void testRangeDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = ? AND ck >= 0 AND ck < ?", pk, ROWS_PER_PARTITION);
            // live rows covered by the older range deletion
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        }
        // partitions with only a range deletion
        for (int pk = PARTITIONS; pk < 2 * PARTITIONS; pk++)
            execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = ? AND ck >= 0 AND ck < ?", pk, ROWS_PER_PARTITION);

        // the range deletions are in the live data size, but are not rows
        assertSizes(32, ROWS * 32 + 2 * PARTITIONS * 12);
    }

    @Test
    public void testPartitionDeletions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = ?", pk);
            // live rows covered by the older partition deletion
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
        }
        // partitions with only a partition deletion
        for (int pk = PARTITIONS; pk < 2 * PARTITIONS; pk++)
            execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = ?", pk);

        // the partition deletions are in the live data size, but are not rows
        assertSizes(32, ROWS * 32 + 2 * PARTITIONS * 12);
    }

    @Test
    public void testWritesAfterRowDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();

        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            {
                execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = ? AND ck = ?", pk, ck);
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, ck);
            }
        }

        // the row deletion, the liveness and the cell of v
        assertSizes(12 + 32, ROWS * (12 + 32));
        assertEstimatedRowCount();
    }

    @Test
    public void testAverageRowSizeFollowsWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        Memtable memtable = currentMemtable();
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(0);

        for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, ByteBuffer.allocate(10));
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(28 + 10);
        assertThat(Memtable.estimateRowCount(memtable)).isEqualTo(ROWS_PER_PARTITION);

        for (int ck = 0; ck < ROWS_PER_PARTITION; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, ByteBuffer.allocate(1000));
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(28 + 1000);
        assertThat(Memtable.estimateRowCount(memtable)).isEqualTo(ROWS_PER_PARTITION);
    }

    private void assertSizes(long expectedRowSize, long expectedLiveDataSize)
    {
        Memtable memtable = currentMemtable();
        assertThat(memtable.getLiveDataSize()).isEqualTo(expectedLiveDataSize);
        assertThat(memtable.getEstimatedAverageRowSize()).isEqualTo(expectedRowSize);
    }

    private void assertEstimatedRowCount()
    {
        // the average is truncated to whole bytes
        assertThat(Memtable.estimateRowCount(currentMemtable()))
        .isBetween((long) (ROWS * 0.99), (long) (ROWS * 1.01));
    }

    private Memtable currentMemtable()
    {
        Memtable memtable = getCurrentColumnFamilyStore().getCurrentMemtable();
        assertThat(memtable).isInstanceOf(TrieMemtable.class);
        return memtable;
    }
}
