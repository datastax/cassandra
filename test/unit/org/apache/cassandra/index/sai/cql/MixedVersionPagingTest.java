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

package org.apache.cassandra.index.sai.cql;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.google.common.collect.Sets;

import com.datastax.driver.core.ResultSet;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DataStorageSpec.LongBytesBound;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v9.V9SSTableComponentsWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Tables with SSTables of an older version and of version GA and a memtable of either, with deletions and overwrites
 * across the versions: queries, read by the replica, through the coordinator and in pages, each resuming after the last
 * key of the previous page, return the same rows as filtering a copy of the table without indexes.
 */
@RunWith(Parameterized.class)
public class MixedVersionPagingTest extends SAITester
{
    private static final int[] PAGE_SIZES = { 1, 3, 10 };

    @Parameterized.Parameter
    public Version older;

    @Parameterized.Parameters(name = "older={0}")
    public static List<Version> parameters()
    {
        return List.of(Version.EC, Version.FB);
    }

    private String indexed;
    private String plain;

    @After
    public void reset()
    {
        SAIUtil.resetCurrentVersion();
        V9SSTableComponentsWriter.setPartitionBlockShift(V9SSTableComponentsWriter.DEFAULT_PARTITION_BLOCK_SHIFT);
        V9SSTableComponentsWriter.setClusteringBlockShift(V9SSTableComponentsWriter.DEFAULT_CLUSTERING_BLOCK_SHIFT);
    }

    // Composite partition key, compound clustering with a descending column, static column.
    @Test
    public void testWideRows()
    {
        String columns = "(pk1 int, pk2 text, c1 int, c2 text, s int static, a int, b int, " +
                         "PRIMARY KEY ((pk1, pk2), c1, c2)) WITH CLUSTERING ORDER BY (c1 DESC, c2 ASC)";
        BiConsumer<Random, Integer> writer = (random, round) -> {
            for (int pk1 = 0; pk1 < 10; pk1++)
            {
                for (String pk2 : new String[]{ "x", "y" })
                {
                    if (random.nextInt(8) == 0)
                        both("UPDATE %s SET s = ? WHERE pk1 = ? AND pk2 = ?", random.nextInt(3), pk1, pk2);
                    if (random.nextInt(30) == 0)
                        both("DELETE FROM %s WHERE pk1 = ? AND pk2 = ?", pk1, pk2);
                    if (random.nextInt(15) == 0)
                    {
                        int from = random.nextInt(6);
                        both("DELETE FROM %s WHERE pk1 = ? AND pk2 = ? AND c1 >= ? AND c1 < ?",
                             pk1, pk2, from, from + 2);
                    }
                    for (int c1 = 0; c1 < 6; c1++)
                    {
                        for (String c2 : new String[]{ "a", "b" })
                        {
                            String row = " WHERE pk1 = ? AND pk2 = ? AND c1 = ? AND c2 = ?";
                            int action = random.nextInt(10);
                            if (action < 4)
                                both("INSERT INTO %s (pk1, pk2, c1, c2, a, b) VALUES (?, ?, ?, ?, ?, ?)",
                                     pk1, pk2, c1, c2, random.nextInt(4), random.nextInt(4));
                            else if (action == 4)
                                both("UPDATE %s SET a = ?" + row, random.nextInt(4), pk1, pk2, c1, c2);
                            else if (action == 5)
                                both("UPDATE %s SET b = ?" + row, random.nextInt(4), pk1, pk2, c1, c2);
                            else if (action == 6 && random.nextInt(3) == 0)
                                both("DELETE FROM %s" + row, pk1, pk2, c1, c2);
                        }
                    }
                }
            }
        };

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk1, pk2, c1, c2, s, a, b FROM %s WHERE ";
        for (int a = 0; a < 4; a++)
            queries.add(select + "a = " + a + " AND b = " + (3 - a));
        queries.add(select + "a > 1 AND b < 2");
        queries.add(select + "a = 1 OR b = 2");
        queries.add(select + "(a = 0 OR a = 3) AND b >= 2");
        queries.add(select + "a != 1 AND b = 2");
        queries.add(select + "a >= 1 AND b >= 1 LIMIT 7");
        queries.add(select + "a >= 1 AND b <= 2 PER PARTITION LIMIT 2");
        queries.add(select + "a <= 2 AND b > 0 PER PARTITION LIMIT 1 LIMIT 5");
        for (int s = 0; s < 3; s++)
        {
            queries.add(select + "s = " + s);
            queries.add(select + "s = " + s + " AND a = 1");
            queries.add(select + "s = " + s + " AND (a = 0 OR b = 3)");
        }
        queries.add(select + "s = 1 AND a >= 1 PER PARTITION LIMIT 1");
        queries.add(select + "pk1 = 4 AND pk2 = 'x' AND a >= 1 AND b >= 1");
        queries.add(select + "pk1 = 4 AND pk2 = 'y' AND (a = 1 OR b = 1)");
        queries.add(select + "pk1 = 5 AND pk2 = 'x' AND c1 < 4 AND c1 >= 1 AND a >= 1");
        queries.add(select + "pk1 = 5 AND pk2 = 'y' AND c1 = 2 AND c2 > 'a' AND a >= 0");
        queries.add(select + "token(pk1, pk2) > token(3, 'x') AND a = 1 AND b >= 1");
        queries.add(select + "token(pk1, pk2) >= token(3, 'x') AND token(pk1, pk2) <= token(7, 'y') " +
                    "AND (a = 2 OR b = 0)");
        queries.add(select + "token(pk1, pk2) < token(8, 'y') AND s = 2 AND b >= 1");
        queries.add("SELECT count(*) FROM %s WHERE a >= 1 AND b >= 1");
        queries.add("SELECT pk1, pk2, count(*) FROM %s WHERE a >= 1 AND s = 2 GROUP BY pk1, pk2");

        assertSameRowsAsFiltering(columns, List.of(older, Version.GA, older, Version.GA), 11, writer, queries,
                                  "a", "b", "s");
        // key store blocks of two keys
        V9SSTableComponentsWriter.setPartitionBlockShift(1);
        V9SSTableComponentsWriter.setClusteringBlockShift(1);
        assertSameRowsAsFiltering(columns, List.of(Version.GA, older, Version.GA, older), 12, writer, queries,
                                  "a", "b", "s");
    }

    // Composite partition key, including negative values, whose bytes sort after every token.
    @Test
    public void testSkinnyRows()
    {
        String columns = "(pk1 int, pk2 int, a int, b int, PRIMARY KEY ((pk1, pk2)))";
        BiConsumer<Random, Integer> writer = (random, round) -> {
            for (int pk1 = -10; pk1 < 10; pk1++)
            {
                for (int pk2 = 0; pk2 < 4; pk2++)
                {
                    int action = random.nextInt(10);
                    if (action < 4)
                        both("INSERT INTO %s (pk1, pk2, a, b) VALUES (?, ?, ?, ?)",
                             pk1, pk2, random.nextInt(4), random.nextInt(4));
                    else if (action == 4)
                        both("UPDATE %s SET a = ? WHERE pk1 = ? AND pk2 = ?", random.nextInt(4), pk1, pk2);
                    else if (action == 5)
                        both("UPDATE %s SET b = ? WHERE pk1 = ? AND pk2 = ?", random.nextInt(4), pk1, pk2);
                    else if (action == 6)
                        both("DELETE FROM %s WHERE pk1 = ? AND pk2 = ?", pk1, pk2);
                    else if (action == 7)
                        both("DELETE a FROM %s WHERE pk1 = ? AND pk2 = ?", pk1, pk2);
                }
            }
        };

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk1, pk2, a, b FROM %s WHERE ";
        for (int a = 0; a < 4; a++)
            queries.add(select + "a = " + a + " AND b = " + (a + 1) % 4);
        queries.add(select + "a > 1 AND b < 2");
        queries.add(select + "a = 1 OR b = 2");
        queries.add(select + "(a = 0 OR a = 3) AND b >= 2");
        queries.add(select + "a != 1 AND b = 2");
        queries.add(select + "a >= 1 AND b >= 1 LIMIT 7");
        queries.add(select + "pk1 = -3 AND pk2 = 1 AND a >= 0");
        queries.add(select + "token(pk1, pk2) > token(-2, 0) AND a = 1 AND b >= 1");
        queries.add(select + "token(pk1, pk2) >= token(0, 0) AND token(pk1, pk2) <= token(1, 1) AND (a = 2 OR b = 0)");
        queries.add("SELECT count(*) FROM %s WHERE a >= 1 AND b >= 1");

        assertSameRowsAsFiltering(columns, List.of(older, Version.GA, older, Version.GA), 21, writer, queries,
                                  "a", "b");
        // key store blocks of two keys
        V9SSTableComponentsWriter.setPartitionBlockShift(1);
        V9SSTableComponentsWriter.setClusteringBlockShift(1);
        assertSameRowsAsFiltering(columns, List.of(Version.GA, older, Version.GA, older), 22, writer, queries,
                                  "a", "b");
    }

    // Partition keys that share a token (three groups of six) and keys of other tokens around them, in key stores of
    // blocks of two keys, so that pages end between keys of the same token and tokens and partitions span blocks.
    @Test
    public void testTokenCollisions()
    {
        V9SSTableComponentsWriter.setPartitionBlockShift(1);
        V9SSTableComponentsWriter.setClusteringBlockShift(1);
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        List<DecoratedKey> colliding = new ArrayList<>();
        List<Token> tokens = new ArrayList<>();
        for (String prefix : new String[]{ "group0", "group1", "group2" })
        {
            List<DecoratedKey> group = Util.generateMurmurCollisions(partitioner, prefix, 6);
            colliding.addAll(group);
            tokens.add(group.get(0).getToken());
        }
        tokens.sort(Comparator.naturalOrder());
        tokens.add(0, partitioner.getMinimumToken());
        tokens.add(partitioner.getMaximumToken());
        List<DecoratedKey> keys = new ArrayList<>(colliding);
        for (int i = 1; i < tokens.size(); i++)
            keys.addAll(Util.generateKeysBetweenTokens(partitioner, tokens.get(i - 1), tokens.get(i), 4));
        keys.sort(Comparator.naturalOrder());

        String columns = "(pk blob, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck))";
        BiConsumer<Random, Integer> writer = (random, round) -> {
            for (DecoratedKey key : keys)
            {
                ByteBuffer pk = key.getKey();
                if (random.nextInt(4) == 0)
                    both("UPDATE %s SET s = ? WHERE pk = ?", random.nextInt(3), pk);
                if (random.nextInt(20) == 0)
                    both("DELETE FROM %s WHERE pk = ?", pk);
                for (int ck = 0; ck < 3; ck++)
                {
                    int action = random.nextInt(10);
                    if (action < 5)
                        both("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)",
                             pk, ck, random.nextInt(3), random.nextInt(3));
                    else if (action == 5)
                        both("UPDATE %s SET a = ? WHERE pk = ? AND ck = ?", random.nextInt(3), pk, ck);
                    else if (action == 6 && random.nextInt(2) == 0)
                        both("DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                }
            }
        };

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk, ck, s, a, b FROM %s WHERE ";
        queries.add(select + "a = 0");
        queries.add(select + "a = 1 AND b = 2");
        queries.add(select + "a = 2 OR b = 0");
        queries.add(select + "s = 1 AND b >= 1");
        queries.add(select + "a >= 1 AND b <= 1 PER PARTITION LIMIT 1");
        queries.add(select + "a >= 0 AND b >= 1 LIMIT 11");
        for (int k = 0; k < colliding.size(); k += 5)
        {
            String key = "0x" + ByteBufferUtil.bytesToHex(colliding.get(k).getKey());
            queries.add(select + "token(pk) = token(" + key + ") AND a >= 1");
            queries.add(select + "token(pk) > token(" + key + ") AND a = 1 AND b >= 1");
            queries.add(select + "token(pk) <= token(" + key + ") AND (a = 0 OR b = 0)");
            queries.add(select + "pk = " + key + " AND a >= 0 AND b >= 0");
        }

        assertSameRowsAsFiltering(columns, List.of(older, Version.GA, older, Version.GA), 71, writer, queries,
                                  "a", "b", "s");
        // pages of one row continue across the keys of a token
        String key = "0x" + ByteBufferUtil.bytesToHex(colliding.get(0).getKey());
        String sameToken = select + "token(pk) = token(" + key + ") AND a >= 1";
        Object[][] expected = getRows(executeWithCoordinator(String.format(sameToken, KEYSPACE + '.' + plain) +
                                                             " ALLOW FILTERING"));
        assertThat(Arrays.stream(expected).map(row -> row[0]).distinct().count()).isGreaterThan(1);
        ResultSet result = executeNetWithPaging(String.format(sameToken, KEYSPACE + '.' + indexed), 1);
        assertThat(result.getExecutionInfo().getPagingState()).isNotNull();
        assertThat(result.getAvailableWithoutFetching()).isEqualTo(1);
        assertRowsNet(result, expected);
        assertSameRowsAsFiltering(columns, List.of(Version.GA, older, Version.GA, older), 72, writer, queries,
                                  "a", "b", "s");
    }

    // SSTables of more than 16384 rows (several blocks of the row arrays) and of several index segments, with
    // partitions of up to 300 rows, which span several clustering key blocks, and range deletions of rows of earlier
    // rounds.
    @Test
    public void testLargeWideSSTables()
    {
        String columns = "(pk int, ck int, a int, b int, PRIMARY KEY (pk, ck))";
        BiConsumer<Random, Integer> writer = (random, round) -> {
            int rows = 0;
            for (int pk = 0; rows < 17000; pk++)
            {
                int size = 1 + random.nextInt(300);
                boolean gap = random.nextInt(20) == 0;
                if (gap)
                    both("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", pk, size / 4, size / 2);
                for (int ck = 0; ck < size; ck++)
                {
                    if (gap && ck >= size / 4 && ck < size / 2)
                        continue;
                    both("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)",
                         pk, ck, random.nextInt(20), random.nextInt(20));
                    rows++;
                }
            }
        };

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk, ck, a, b FROM %s WHERE ";
        for (int a = 0; a < 20; a += 7)
            queries.add(select + "a = " + a + " AND b = " + (19 - a));
        queries.add(select + "a > 17 AND b < 1");
        queries.add(select + "a = 1 AND (b = 2 OR b = 3)");
        queries.add(select + "a >= 1 AND b >= 1 LIMIT 13");
        queries.add(select + "a = 5 AND b >= 10 PER PARTITION LIMIT 1");
        queries.add(select + "pk = 30 AND a >= 10 AND b < 5");
        queries.add(select + "pk = 31 AND ck > 100 AND ck < 250 AND a = 3");
        queries.add(select + "token(pk) > token(40) AND token(pk) < token(90) AND a = 2 AND b <= 3");
        queries.add("SELECT count(*) FROM %s WHERE a < 3 AND b < 3");

        assertLargeSameRowsAsFiltering(columns, 31, writer, queries);
    }

    // SSTables of more than 16384 partitions (several blocks of the row arrays and many partition key blocks) and of
    // several index segments, with deletions of partitions of earlier rounds.
    @Test
    public void testLargeSkinnySSTables()
    {
        String columns = "(pk int PRIMARY KEY, a int, b int)";
        BiConsumer<Random, Integer> writer = (random, round) -> {
            for (int i = 0; i < 18000; i++)
            {
                int pk = i + round * 1000;
                if (random.nextInt(20) == 0)
                    both("DELETE FROM %s WHERE pk = ?", pk);
                else
                    both("INSERT INTO %s (pk, a, b) VALUES (?, ?, ?)", pk, random.nextInt(20), random.nextInt(20));
            }
        };

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk, a, b FROM %s WHERE ";
        for (int a = 0; a < 20; a += 7)
            queries.add(select + "a = " + a + " AND b = " + (19 - a));
        queries.add(select + "a > 17 AND b < 1");
        queries.add(select + "a = 1 AND (b = 2 OR b = 3)");
        queries.add(select + "a >= 1 AND b >= 1 LIMIT 13");
        queries.add(select + "pk = 3000 AND a >= 0");
        queries.add(select + "token(pk) > token(40) AND token(pk) < token(90) AND a = 2 AND b <= 3");
        queries.add("SELECT count(*) FROM %s WHERE a < 3 AND b < 3");

        assertLargeSameRowsAsFiltering(columns, 41, writer, queries);
    }

    private void assertLargeSameRowsAsFiltering(String columns, long seed, BiConsumer<Random, Integer> writer,
                                                List<String> queries)
    {
        // FB writes the key store and the postings and terms of these indexes as EC does
        Assume.assumeTrue(older == Version.EC);
        LongBytesBound localReadSizeFailThreshold = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        LongBytesBound coordinatorReadSizeFailThreshold = DatabaseDescriptor.getCoordinatorReadSizeFailThreshold();
        try
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(null);
            DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(null);
            SegmentBuilder.updateLastValidSegmentRowId(5000);
            List<Version> versions = List.of(older, Version.GA, older, Version.GA);
            write(columns, versions, seed, writer, true, "a", "b");

            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, indexed);
            assertThat(cfs.getLiveSSTables()).as("SSTables of more than 16384 rows")
                                             .allMatch(sstable -> sstable.getTotalRows() > 16384);
            for (StorageAttachedIndex index : StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes())
                assertThat(index.getIndexContext().getView().getIndexes()).as("SSTable indexes of several segments")
                                                                          .allMatch(s -> s.getSegments().size() > 1);
            assertSameRowsAsFiltering(versions, seed, queries);
        }
        finally
        {
            DatabaseDescriptor.setLocalReadSizeFailThreshold(localReadSizeFailThreshold);
            DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(coordinatorReadSizeFailThreshold);
        }
    }

    private void assertSameRowsAsFiltering(String columns, List<Version> versions, long seed,
                                           BiConsumer<Random, Integer> writer, List<String> queries,
                                           String... indexedColumns)
    {
        write(columns, versions, seed, writer, false, indexedColumns);
        assertSameRowsAsFiltering(versions, seed, queries);
    }

    /**
     * Creates a table with indexes on the provided columns, created at the last provided version, and one without,
     * and applies the writer to both once per provided version (written by flushes), flushing each round but the
     * last. Each flushed SSTable of the indexed table is compacted alone if {@code rewrite}, which writes its indexes
     * with {@link SegmentBuilder} segments.
     */
    private void write(String columns, List<Version> versions, long seed, BiConsumer<Random, Integer> writer,
                       boolean rewrite, String... indexedColumns)
    {
        plain = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        selectVersion(versions.get(versions.size() - 1));
        indexed = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        for (String column : indexedColumns)
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        waitForTableIndexesQueryable();

        logger.info("Writing versions {} with seed {}", versions, seed);
        Random random = new Random(seed);
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, indexed);
        for (int round = 0; round < versions.size(); round++)
        {
            selectVersion(versions.get(round));
            writer.accept(random, round);
            if (round < versions.size() - 1)
            {
                Set<SSTableReader> before = cfs.getLiveSSTables();
                flush(KEYSPACE, indexed);
                flush(KEYSPACE, plain);
                if (rewrite)
                    Util.compact(cfs, Sets.difference(cfs.getLiveSSTables(), before));
            }
        }

        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(cfs.getLiveSSTables().stream().map(s -> group.descriptorFor(s).perSSTableComponents().version()))
        .containsExactlyInAnyOrderElementsOf(versions.subList(0, versions.size() - 1));
        assertThat(cfs.getTracker().getView().getCurrentMemtable().partitionCount()).isPositive();
        List<Descriptor> live = cfs.getLiveSSTables().stream().map(s -> s.descriptor).collect(Collectors.toList());
        for (StorageAttachedIndex index : group.getIndexes())
            assertThat(index.getIndexContext().getView().getIndexes().stream().map(s -> s.getSSTable().descriptor))
            .as("SSTables of the index on %s", index.getIndexContext().getColumnName())
            .containsExactlyInAnyOrderElementsOf(live);
    }

    /**
     * Checks that the queries on the indexed table, read by the replica, through the coordinator without paging and
     * in pages of several sizes, return the same rows as filtering the table without indexes.
     */
    private void assertSameRowsAsFiltering(List<Version> versions, long seed, List<String> queries)
    {
        for (String query : queries)
        {
            String onIndexed = String.format(query, KEYSPACE + '.' + indexed);
            String description = String.format("%s over versions %s with seed %s", onIndexed, versions, seed);
            Object[][] expected = getRows(executeWithCoordinator(String.format(query, KEYSPACE + '.' + plain) +
                                                                 " ALLOW FILTERING"));
            assertThat(expected).as(description).isNotEmpty();
            for (int level : new int[]{ 1, 0 })
            {
                CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(level);
                String atLevel = description + " at optimization level " + level;
                assertThatCode(() -> assertRows(executeInternal(onIndexed), expected))
                .as("%s, executeInternal", atLevel).doesNotThrowAnyException();
                assertThatCode(() -> assertRowsNet(executeNetWithoutPaging(onIndexed), expected))
                .as(atLevel).doesNotThrowAnyException();
                for (int pageSize : PAGE_SIZES)
                    assertThatCode(() -> assertRowsNet(executeNetWithPaging(onIndexed, pageSize), expected))
                    .as("%s, page size %s", atLevel, pageSize).doesNotThrowAnyException();
            }
        }
    }

    private static void selectVersion(Version version)
    {
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(version, Map.of()));
    }

    private void both(String statement, Object... values)
    {
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + indexed), values);
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + plain), values);
    }
}
