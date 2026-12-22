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

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests SAI indexes on partition key columns, and the indexes built next to them, in tables with static rows.
 */
@RunWith(Parameterized.class)
public class PartitionKeyIndexWithStaticRowsTest extends SAITester
{
    private static final String SAI = "CREATE CUSTOM INDEX ON %%s(%s) USING 'StorageAttachedIndex'";

    @Parameterized.Parameters(name = "version={0}")
    public static List<Object> data()
    {
        return Stream.of(Version.AA, SAIUtil.currentVersion(), Version.LATEST).map(v -> new Object[]{ v }).collect(Collectors.toList());
    }

    @Parameterized.Parameter
    public Version version;

    @Before
    public void setup() throws Throwable
    {
        SAIUtil.setCurrentVersion(version);
    }

    /**
     * A partition with only a static row matches an index on a partition key component after a flush, a compaction and
     * an index build.
     */
    @Test
    public void testIndexOnPartitionKeyComponentWithPartitionWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, a int, PRIMARY KEY((k1, k2), ck))");
        createIndex(String.format(SAI, "k1"));
        createIndex(String.format(SAI, "a"));
        disableCompaction(KEYSPACE);

        execute("INSERT INTO %s (k1, k2, s) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (k1, k2, ck, s, a) VALUES (2, 2, 1, 2, 2)");
        // the rows are gone and the static row stays
        execute("INSERT INTO %s (k1, k2, s) VALUES (3, 3, 3)");
        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (3, 3, 1, 3)");
        execute("DELETE FROM %s WHERE k1 = 3 AND k2 = 3 AND ck = 1");
        // a partition without a static row
        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (4, 4, 1, 4)");

        CheckedFunction assertions = () -> {
            assertRows(execute("SELECT k1, s FROM %s WHERE k1 = 1"), row(1, 1));
            assertRows(execute("SELECT k1, s, a FROM %s WHERE k1 = 2"), row(2, 2, 2));
            assertRows(execute("SELECT k1, s FROM %s WHERE k1 = 3"), row(3, 3));
            assertRows(execute("SELECT k1, a FROM %s WHERE k1 = 4"), row(4, 4));
        };

        assertions.apply();
        flush();
        assertions.apply();
        compact();
        assertions.apply();

        // the index is created after the data
        dropIndex("DROP INDEX %s." + currentTable() + "_k1_idx");
        createIndex(String.format(SAI, "k1"));
        assertions.apply();
    }

    /**
     * An index build on sstables that already have the components of another index must assign the same row ids. Those
     * sstables don't have a row for an empty static row, in a table with static columns.
     */
    @Test
    public void testIndexCreatedOnSSTablesWithEmptyStaticRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, a int, b int, PRIMARY KEY((k1, k2), ck))");
        createIndex(String.format(SAI, "a"));
        disableCompaction(KEYSPACE);

        // partitions without a static row, partitions with only a static row, and partitions with both
        for (int k = 0; k < 30; k++)
        {
            if (k % 3 == 0)
                execute("INSERT INTO %s (k1, k2, ck, a, b) VALUES (?, 0, 1, ?, ?)", k, k, k);
            else if (k % 3 == 1)
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, 0, ?)", k, k);
            else
                execute("INSERT INTO %s (k1, k2, ck, s, a, b) VALUES (?, 0, 1, ?, ?, ?)", k, k, k, k);
        }
        flush();

        createIndex(String.format(SAI, "b"));
        createIndex(String.format(SAI, "k1"));

        for (int k = 0; k < 30; k++)
        {
            Object[] expected = k % 3 == 1 ? row(k, k, null) : row(k, k % 3 == 0 ? null : k, k);
            assertRows(execute("SELECT k1, s, b FROM %s WHERE k1 = ?", k), expected);
            if (k % 3 != 1)
                assertRows(execute("SELECT k1 FROM %s WHERE b = ?", k), row(k));
        }
    }

    /**
     * A rebuild of one index keeps the per-sstable components of an index build of an earlier version, which the other
     * indexes use, including one without values in the last rows of the sstable, which would load without error.
     */
    @Test
    public void testRebuildOfOneIndexOnSSTablesWithComponentsOfAnEarlierIndexBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w int, x int, PRIMARY KEY (pk, ck))");
        disableCompaction(KEYSPACE);

        // most partitions have no static row
        for (int pk = 0; pk < 20; pk++)
        {
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?)", pk, ck, pk * 10 + ck, pk);
            if (pk % 4 == 0)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
        }
        // x only has values in the first partitions of the sstable
        List<Integer> first = execute("SELECT DISTINCT pk FROM %s").stream()
                                                                    .limit(3)
                                                                    .map(r -> r.getInt("pk"))
                                                                    .collect(Collectors.toList());
        for (int pk : first)
            execute("UPDATE %s SET x = ? WHERE pk = ? AND ck = 0", pk, pk);
        flush();

        String v = createIndexesAsEarlierVersion("v", "w", "x");
        rebuildIndexes(v);

        CheckedFunction assertions = () -> {
            for (int pk = 0; pk < 20; pk++)
            {
                assertRows(execute("SELECT pk, ck FROM %s WHERE v = ?", pk * 10 + 1), row(pk, 1));
                assertRows(execute("SELECT pk, ck FROM %s WHERE w = ?", pk), row(pk, 0), row(pk, 1), row(pk, 2));
                if (first.contains(pk))
                    assertRows(execute("SELECT pk, ck FROM %s WHERE x = ?", pk), row(pk, 0));
            }
        };
        assertions.apply();
        simulateNodeRestart();
        assertions.apply();
    }

    /**
     * After dropping a column, the rows whose only cells were in it don't get a row id from an index build. One that
     * reuses per-sstable components written before the drop gives the right rows, or fails, and a rebuild of all the
     * indexes fixes it.
     */
    @Test
    public void testIndexCreatedAfterDroppingAColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w int, d int, PRIMARY KEY (pk, ck))");
        createIndex(String.format(SAI, "v"));
        disableCompaction(KEYSPACE);

        for (int pk = 0; pk < 10; pk++)
        {
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 0, ?, ?)", pk, pk, pk);
            execute("UPDATE %s SET d = 1 WHERE pk = ? AND ck = 1", pk);
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 2, ?, ?)", pk, pk, pk);
        }
        flush();
        alterTable("ALTER TABLE %s DROP d");

        String w = createIndexAsync(String.format(SAI, "w"));
        waitForIndexBuilds(w);
        if (!isIndexQueryable(KEYSPACE, w))
            rebuildTableIndexes();

        for (int pk = 0; pk < 10; pk++)
        {
            assertRows(execute("SELECT pk, ck FROM %s WHERE v = ?", pk), row(pk, 0), row(pk, 2));
            assertRows(execute("SELECT pk, ck FROM %s WHERE w = ?", pk), row(pk, 0), row(pk, 2));
        }
    }

    /**
     * After dropping the static columns, an index build can't number the static rows. One that reuses per-sstable
     * components that numbered them fails.
     */
    @Test
    public void testIndexCreatedAfterDroppingTheStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w int, PRIMARY KEY (pk, ck))");
        disableCompaction(KEYSPACE);

        for (int pk = 0; pk < 10; pk++)
        {
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 0, ?, ?)", pk, pk, pk);
            if (pk % 2 == 0)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
        }
        flush();

        createIndexesAsEarlierVersion("v");
        alterTable("ALTER TABLE %s DROP s");

        String w = createIndexAsync(String.format(SAI, "w"));
        waitForIndexBuilds(w);
        assertThat(isIndexQueryable(KEYSPACE, w)).isFalse();
    }

    /**
     * After dropping the static column, a rebuild of one index can't number the static rows that the per-sstable
     * components number, whether a flush or an index build of an earlier version wrote them: it fails, or gives the
     * right rows, the other index keeps returning its rows, and a rebuild of all the indexes gives them all.
     */
    @Test
    public void testRebuildOfOneIndexAfterDroppingTheStaticColumn() throws Throwable
    {
        for (boolean earlierIndexBuild : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, w int, PRIMARY KEY (pk, ck))");
            disableCompaction(KEYSPACE);
            if (!earlierIndexBuild)
            {
                createIndex(String.format(SAI, "v"));
                createIndex(String.format(SAI, "w"));
            }
            for (int pk = 0; pk < 3; pk++)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 0, ?, ?)", pk, pk, pk);
            execute("UPDATE %s SET s = 1 WHERE pk = 0");
            flush();
            if (earlierIndexBuild)
                createIndexesAsEarlierVersion("v", "w");
            alterTable("ALTER TABLE %s DROP s");

            assertRebuildOfOneIndex(3);
        }
    }

    /**
     * After dropping a column, the rows whose only cells were in it don't get a row id from a rebuild of one index
     * either: it fails, or gives the right rows, the other index keeps returning its rows, and a rebuild of all the
     * indexes gives them all.
     */
    @Test
    public void testRebuildOfOneIndexAfterDroppingAColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, w int, d int, PRIMARY KEY (pk, ck))");
        createIndex(String.format(SAI, "v"));
        createIndex(String.format(SAI, "w"));
        disableCompaction(KEYSPACE);
        for (int pk = 0; pk < 3; pk++)
        {
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 0, ?, ?)", pk, pk, pk);
            execute("UPDATE %s SET d = 1 WHERE pk = ? AND ck = 1", pk);
        }
        flush();
        alterTable("ALTER TABLE %s DROP d");

        assertRebuildOfOneIndex(3);
    }

    /**
     * Rebuilds the index on v alone, then all the indexes, checking the rows of the queryable indexes on v and w, which
     * have the value pk in row 0 of each of the given partitions.
     */
    private void assertRebuildOfOneIndex(int partitions) throws Throwable
    {
        String v = currentTable() + "_v_idx";
        String w = currentTable() + "_w_idx";
        boolean rebuilt = true;
        try
        {
            rebuildIndexes(v);
        }
        catch (Throwable t)
        {
            assertThat(t).hasStackTraceContaining("Rebuild all the indexes of the table");
            rebuilt = false;
        }
        assertThat(isIndexQueryable(KEYSPACE, v)).isEqualTo(rebuilt);
        assertThat(isIndexQueryable(KEYSPACE, w)).isTrue();

        CheckedFunction rows = () -> {
            for (String column : new String[]{ "v", "w" })
            {
                if (!isIndexQueryable(KEYSPACE, currentTable() + '_' + column + "_idx"))
                    continue;
                for (int pk = 0; pk < partitions; pk++)
                    assertRows(execute("SELECT pk, ck FROM %s WHERE " + column + " = ?", pk), row(pk, 0));
            }
        };
        rows.apply();
        // the index on v can fail its build again
        simulateNodeRestart(false);
        waitForIndexBuilds(v);
        waitForIndexBuilds(w);
        assertThat(isIndexQueryable(KEYSPACE, w)).isTrue();
        rows.apply();

        rebuildTableIndexes();
        assertThat(areAllTableIndexesQueryable()).isTrue();
        rows.apply();
    }

    /**
     * Creates the given indexes with index builds that give a row id to the empty static rows, as those of earlier
     * versions did.
     *
     * @return the name of the first index
     */
    private String createIndexesAsEarlierVersion(String... columns) throws Throwable
    {
        Injection earlierIndexBuild = Injections.newCustom("earlier_index_build")
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass(StorageAttachedIndexBuilder.class)
                                                                       .onMethod("indexPartitions"))
                                                .add(ActionBuilder.newActionBuilder().actions().doAction("$numberEmptyStaticRows = true"))
                                                .build();
        Injections.inject(earlierIndexBuild);
        try
        {
            String first = null;
            for (String column : columns)
            {
                String index = createIndex(String.format(SAI, column));
                if (first == null)
                    first = index;
            }
            return first;
        }
        finally
        {
            earlierIndexBuild.disable();
        }
    }

    /**
     * Index builds of earlier versions gave a row id to the empty static rows. An index build on sstables with the
     * per-sstable components that such a build wrote must assign the same row ids.
     */
    @Test
    public void testIndexCreatedOnSSTablesWithComponentsOfAnEarlierIndexBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, a int, b int, PRIMARY KEY((k1, k2), ck))");
        disableCompaction(KEYSPACE);

        // partitions without a static row, partitions with only a static row, and partitions with both
        for (int k = 0; k < 30; k++)
        {
            if (k % 3 == 0)
                execute("INSERT INTO %s (k1, k2, ck, a, b) VALUES (?, 0, 1, ?, ?)", k, k, k);
            else if (k % 3 == 1)
                execute("INSERT INTO %s (k1, k2, s) VALUES (?, 0, ?)", k, k);
            else
                execute("INSERT INTO %s (k1, k2, ck, s, a, b) VALUES (?, 0, 1, ?, ?, ?)", k, k, k, k);
        }
        flush();

        // the first index writes the per-sstable components as an index build of an earlier version
        createIndexesAsEarlierVersion("a");

        createIndex(String.format(SAI, "b"));
        String k1Index = createIndex(String.format(SAI, "k1"));

        // only the 20 rows and the 20 static rows that aren't empty are in the index
        StorageAttachedIndex index = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(k1Index);
        assertThat(index.getIndexContext().getView().getIndexes().stream().mapToLong(SSTableIndex::getRowCount).sum()).isEqualTo(40);

        for (int k = 0; k < 30; k++)
        {
            Object[] expected = k % 3 == 1 ? row(k, k, null) : row(k, k % 3 == 0 ? null : k, k);
            assertRows(execute("SELECT k1, s, b FROM %s WHERE k1 = ?", k), expected);
            if (k % 3 == 1)
                continue;
            assertRows(execute("SELECT k1 FROM %s WHERE a = ?", k), row(k));
            assertRows(execute("SELECT k1 FROM %s WHERE b = ?", k), row(k));
        }
    }

    /**
     * The same term of an index on a key component can be in a partition with a static row and in one without it.
     */
    @Test
    public void testIndexOnPartitionKeyComponentIntersectionWithStaticRows() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, s int static, a int, PRIMARY KEY((k1, k2), ck))");
        createIndex(String.format(SAI, "k1"));
        createIndex(String.format(SAI, "a"));
        disableCompaction(KEYSPACE);

        for (int k2 = 0; k2 < 50; k2++)
        {
            if (k2 % 2 == 0)
                execute("INSERT INTO %s (k1, k2, s) VALUES (1, ?, 1)", k2);
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (k1, k2, ck, a) VALUES (1, ?, ?, ?)", k2, ck, ck);
        }

        Object[][] expected = new Object[50][];
        for (int k2 = 0; k2 < 50; k2++)
            expected[k2] = row(k2, 5);
        CheckedFunction assertions = () -> assertRowsIgnoringOrder(execute("SELECT k2, ck FROM %s WHERE k1 = 1 AND a = 5"), expected);

        assertions.apply();
        flush();
        assertions.apply();
        compact();
        assertions.apply();
    }
}
