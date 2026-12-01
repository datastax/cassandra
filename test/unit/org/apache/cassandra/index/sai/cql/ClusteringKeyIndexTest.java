/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index.sai.cql;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ClusteringKeyIndexTest extends SAITester
{
    @Before
    public void createTableAndIndex()
    {
        createTable("CREATE TABLE %s (pk1 int, pk2 text, val int, val2 int, PRIMARY KEY((pk1), pk2)) WITH CLUSTERING ORDER BY (pk2 DESC)");
        createIndex("CREATE CUSTOM INDEX pk2_idx ON %s(pk2) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX val2_idx ON %s(val2) USING 'StorageAttachedIndex'");

        disableCompaction();
    }

    private void insertData1() throws Throwable
    {
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (1, '1', 1, 1)");
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (2, '2', 2, 2)");
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (3, '3', 3, 3)");
    }

    private void insertData2() throws Throwable
    {
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (4, '4', 4, 4)");
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (5, '5', 5, 5)");
        execute("INSERT INTO %s (pk1, pk2, val, val2) VALUES (6, '6', 6, 6)");
    }

    @Test
    public void queryFromMemtable() throws Throwable
    {
        insertData1();
        insertData2();
        runQueries();
    }

    @Test
    public void queryFromSingleSSTable() throws Throwable
    {
        insertData1();
        insertData2();
        flush();
        runQueries();
    }

    @Test
    public void queryFromMultipleSSTables() throws Throwable
    {
        insertData1();
        flush();
        insertData2();
        flush();
        runQueries();
    }

    @Test
    public void queryFromMemtableAndSSTables() throws Throwable
    {
        insertData1();
        flush();
        insertData2();
        runQueries();
    }

    @Test
    public void queryFromCompactedSSTable() throws Throwable
    {
        insertData1();
        flush();
        insertData2();
        flush();
        compact();
        runQueries();
    }

    @Test
    public void reversedBigintClusteringMultiSegment()
    {
        createTable("CREATE TABLE %s (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        disableCompaction(keyspace());

        for (long ck = 10; ck < 16; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();

        for (long ck = 16; ck < 22; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();

        // Force compaction with a small segment size cap, producing multiple segments.
        SegmentBuilder.updateLastValidSegmentRowId(3);
        compact();
        assertMultipleSegments(indexName);

        for (long ck = 10; ck < 22; ck++)
            assertEquals("Missing row for ck=" + ck, 1, execute("SELECT ck FROM %s WHERE ck = ?", ck).size());
    }

    @Test
    public void reversedBigintClusteringMultiSegmentRange()
    {
        createTable("CREATE TABLE %s (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        disableCompaction(keyspace());

        for (long ck = 10; ck < 16; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        for (long ck = 16; ck < 22; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(3);
        compact();
        assertMultipleSegments(indexName);

        assertEquals(12, execute("SELECT ck FROM %s WHERE ck >= 10").size());
        assertEquals(3, execute("SELECT ck FROM %s WHERE ck > 18").size());
        assertEquals(4, execute("SELECT ck FROM %s WHERE ck < 14").size());
        assertEquals(5, execute("SELECT ck FROM %s WHERE ck >= 13 AND ck <= 17").size());
    }

    @Test
    public void reversedBigintClusteringMultipleSSTablesMultiSegment()
    {
        createTable("CREATE TABLE %s (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        disableCompaction(keyspace());
        SegmentBuilder.updateLastValidSegmentRowId(2);

        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (long ck = sstable * 10; ck < sstable * 10 + 8; ck++)
                execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
            flush();
        }
        assertMultipleSegments(indexName);

        for (int sstable = 0; sstable < 3; sstable++)
            for (long ck = sstable * 10; ck < sstable * 10 + 8; ck++)
                assertEquals("Missing row for ck=" + ck, 1, execute("SELECT ck FROM %s WHERE ck = ?", ck).size());
        assertEquals(24, execute("SELECT ck FROM %s WHERE ck >= 0").size());
        assertEquals(6, execute("SELECT ck FROM %s WHERE ck >= 5 AND ck <= 12").size());
    }

    /**
     * Pins the convention that segment and sstable-wide min/max terms of a reversed ({@code DESC}) clustering column are
     * kept in the column's own, reversed order: {@code minTerm} holds the numerically largest value. Nothing prunes
     * sstables by term range today, so no query result depends on this, but anything that starts using the range must
     * keep writing, combining and reading consistent. See {@code SearchableIndex#minTerm}.
     */
    @Test
    public void reversedBigintClusteringTermRange()
    {
        createTable("CREATE TABLE %s (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        disableCompaction(keyspace());

        for (long ck = 10; ck < 16; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        for (long ck = 16; ck < 22; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(3);
        compact();
        assertMultipleSegments(indexName);

        var indexes = getIndexContext(indexName).getView().getIndexes();
        assertEquals(1, indexes.size());
        var index = indexes.iterator().next();

        // sstable-wide: the range covers all rows, with the largest value first because the column is reversed
        assertEquals(21L, termAsLong(index.minTerm()));
        assertEquals(10L, termAsLong(index.maxTerm()));

        // updateLastValidSegmentRowId(3) gives segments of 4 rows: (21,18), (17,14), (13,10), each also reversed
        for (var segment : index.getSegments())
        {
            long min = termAsLong(segment.metadata.minTerm);
            long max = termAsLong(segment.metadata.maxTerm);
            assertTrue("segment min " + min + " should be >= max " + max, min >= max);
            assertTrue("segment is outside the sstable range", min <= 21L && max >= 10L);
        }
    }

    private static long termAsLong(java.nio.ByteBuffer term)
    {
        return org.apache.cassandra.db.marshal.LongType.instance.compose(term);
    }

    private void assertMultipleSegments(String indexName)
    {
        int segments = getIndexContext(indexName).getView().getIndexes().stream().mapToInt(i -> i.getSegments().size()).sum();
        org.junit.Assert.assertTrue("Expected multiple segments but got " + segments, segments > 1);
    }

    @Test
    public void reversedBigintClusteringMemtableAndSSTables()
    {
        createTable("CREATE TABLE %s (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(ck) USING 'StorageAttachedIndex'");
        disableCompaction(keyspace());

        for (long ck = 10; ck < 16; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        for (long ck = 16; ck < 22; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);
        flush();
        // left in the memtable
        for (long ck = 22; ck < 26; ck++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", 1, ck);

        for (long ck = 10; ck < 26; ck++)
            assertEquals("Missing row for ck=" + ck, 1, execute("SELECT ck FROM %s WHERE ck = ?", ck).size());
        assertEquals(16, execute("SELECT ck FROM %s WHERE ck >= 10").size());
        assertEquals(6, execute("SELECT ck FROM %s WHERE ck >= 14 AND ck <= 19").size());
    }

    private Object[] expectedRow(int index)
    {
        return row(index, Integer.toString(index), index, index);
    }

    private void runQueries() throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 = 2"), expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk2 = '2'"), expectedRow(2));

        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE pk1 = -1 AND pk2 = '2'"));

        assertThatThrownBy(()->execute("SELECT * FROM %s WHERE pk1 = -1 AND val = 2")).hasMessageContaining("use ALLOW FILTERING");

        // Add an assertion that covers searching a non-primary key column
        assertRowsIgnoringOrder(execute("SELECT * FROM %s WHERE val2 = 1"), expectedRow(1));
    }
}
