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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.After;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Wide tables with SSTables or memtables of versions BA to FB and of version GA, whose primary key maps encode keys and
 * designate static rows differently: intersections that skip between them return the same rows as filtering without
 * indexes.
 */
@RunWith(Parameterized.class)
public class MixedVersionWideRowsTest extends SAITester
{
    // Sorts the filtered rows without the graph, which a flush that changes the version builds from the rows.
    private static final String BRUTE_FORCE = " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";

    @Parameterized.Parameter
    public Version older;

    @Parameterized.Parameters(name = "older={0}")
    public static List<Version> parameters()
    {
        return List.of(Version.BA, Version.CA, Version.EC, Version.FB);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testGaWithOlderVersions() throws Throwable
    {
        assertSameRowsAsFiltering(List.of(Version.GA, older, Version.GA, older), true, false, 0, older.hashCode());
        assertSameRowsAsFiltering(List.of(older, Version.GA, older), true, true, 0, older.hashCode() + 1);
    }

    // Negative partition keys, whose bytes sort after every token.
    @Test
    public void testGaWithOlderVersionsNegativePartitionKeys() throws Throwable
    {
        assertSameRowsAsFiltering(List.of(Version.GA, older, Version.GA, older), true, false, -14, older.hashCode());
    }

    // The rows written at GA stay in the memtable.
    @Test
    public void testGaMemtableWithOlderVersions() throws Throwable
    {
        for (int firstPk : new int[]{ 0, -14 })
            assertSameRowsAsFiltering(List.of(older, older, Version.GA), false, false, firstPk, older.hashCode());
    }

    // An index keeps the version it was created at, and a flush writes the current version: the indexes are created at
    // the first version, rows go to their memtable indexes after the current version changes to the second, and the
    // flush builds the SSTable indexes of the second version from the flushed rows.
    @Test
    public void testVersionChangeWithMemtableIndexesSkinny() throws Throwable
    {
        Assume.assumeTrue(older.onOrAfter(Version.JVECTOR_EARLIEST));

        for (Version[] versions : new Version[][]{ { older, Version.GA }, { Version.GA, older } })
        {
            createTableWithIndexes(versions[0], "CREATE TABLE %s (pk int PRIMARY KEY, v int, vec vector<float, 2>)");
            SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(versions[1], Map.of()));
            List<Object[]> expected = new ArrayList<>();
            for (int pk = 0; pk < 10; pk++)
            {
                execute("INSERT INTO %s (pk, v, vec) VALUES (?, ?, ?)", pk, pk % 2, vector((float) pk + 1, 1f));
                if (pk % 2 == 1)
                    expected.add(row(pk));
            }

            assertRowsBeforeAndAfterFlush(versions[1],
                                          "SELECT pk FROM %s WHERE v = 1", expected,
                                          "SELECT pk FROM %s WHERE v = 1 ORDER BY vec ANN OF [0, 0] LIMIT 3" + BRUTE_FORCE,
                                          row(1), row(3), row(5));
        }
    }

    @Test
    public void testVersionChangeWithMemtableIndexesWide() throws Throwable
    {
        Assume.assumeTrue(older.onOrAfter(Version.JVECTOR_EARLIEST));

        for (Version[] versions : new Version[][]{ { older, Version.GA }, { Version.GA, older } })
        {
            createTableWithIndexes(versions[0], "CREATE TABLE %s (pk int, ck int, s int static, v int, " +
                                                "vec vector<float, 2>, PRIMARY KEY (pk, ck))");
            createIndex("CREATE INDEX ON %s(s) USING 'sai'");
            waitForTableIndexesQueryable();
            SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(versions[1], Map.of()));
            List<Object[]> expected = new ArrayList<>();
            for (int pk = 0; pk < 10; pk++)
            {
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk % 2);
                for (int ck = 0; ck < 2; ck++)
                    execute("INSERT INTO %s (pk, ck, v, vec) VALUES (?, ?, ?, ?)",
                            pk, ck, ck, vector((float) 2 * pk + ck + 1, 1f));
                if (pk % 2 == 1)
                    expected.add(row(pk, 1));
            }

            assertRowsBeforeAndAfterFlush(versions[1],
                                          "SELECT pk, ck FROM %s WHERE v = 1 AND s = 1", expected,
                                          "SELECT pk, ck FROM %s WHERE v = 1 ORDER BY vec ANN OF [0, 0] LIMIT 3" + BRUTE_FORCE,
                                          row(0, 1), row(1, 1), row(2, 1));
        }
    }

    private void createTableWithIndexes(Version version, String table)
    {
        SAIUtil.setCurrentVersion(version);
        createTable(table);
        disableCompaction();
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX ON %s(vec) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        waitForTableIndexesQueryable();
    }

    private void assertRowsBeforeAndAfterFlush(Version flushVersion, String query, List<Object[]> expected,
                                               String annQuery, Object[]... nearest)
    {
        assertRowsIgnoringOrder(execute(query), expected.toArray(new Object[0][]));
        assertRows(execute(annQuery), nearest);
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(cfs.getLiveSSTables()).allMatch(s -> group.descriptorFor(s).perSSTableComponents().version()
                                                             .equals(flushVersion));
        assertRowsIgnoringOrder(execute(query), expected.toArray(new Object[0][]));
        assertRows(execute(annQuery), nearest);
    }

    // Vectors in SSTables of the older version, rows selected by a column rewritten at GA, sorted after filtering.
    @Test
    public void testAnnFilteredByGaRows() throws Throwable
    {
        Assume.assumeTrue(older.onOrAfter(Version.JVECTOR_EARLIEST));

        createTable("CREATE TABLE %s (pk int, ck int, f int, v vector<float, 2>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(f) USING 'sai'");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        waitForTableIndexesQueryable();

        SAIUtil.setCurrentVersion(older);
        for (int pk = 0; pk < 14; pk++)
            for (int ck = 0; ck < 8; ck++)
                execute("INSERT INTO %s (pk, ck, f, v) VALUES (?, ?, 0, ?)", pk, ck, vector((float) pk + 1, (float) ck + 1));
        flush();

        SAIUtil.setCurrentVersion(Version.GA);
        List<Object[]> expected = new ArrayList<>();
        for (int pk = 0; pk < 14; pk++)
        {
            for (int ck = 0; ck < 8; ck++)
            {
                if ((pk + ck) % 5 == 0)
                {
                    execute("UPDATE %s SET f = 1 WHERE pk = ? AND ck = ?", pk, ck);
                    expected.add(row(pk, ck));
                }
            }
        }
        flush();
        SAIUtil.resetCurrentVersion();

        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE f = 1 ORDER BY v ANN OF [1, 1] LIMIT 1000 " +
                                        "WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}"),
                                expected.toArray(new Object[0][]));
    }

    /**
     * Writes the same random rows to a table with indexes on {@code a} and {@code b} (and on the static column
     * {@code st}) and to a table without, once per provided version (current at the time of the writes), flushing each
     * round but possibly the last, then checks intersections on the former return the same rows as filtering the
     * latter.
     */
    private void assertSameRowsAsFiltering(List<Version> versions, boolean flushLast, boolean withStatic, int firstPk, long seed) throws Throwable
    {
        String columns = "(pk int, ck int, a int, b int, " + (withStatic ? "st int static, " : "") + "PRIMARY KEY (pk, ck))";
        String plain = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        String indexed = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");
        createIndex("CREATE INDEX ON %s(b) USING 'sai'");
        if (withStatic)
            createIndex("CREATE INDEX ON %s(st) USING 'sai'");
        waitForTableIndexesQueryable();

        Random random = new Random(seed);
        for (int round = 0; round < versions.size(); round++)
        {
            SAIUtil.setCurrentVersion(versions.get(round));
            for (int pk = firstPk; pk < firstPk + 14; pk++)
            {
                if (withStatic && random.nextInt(4) == 0)
                    both(indexed, plain, "UPDATE %s SET st = ? WHERE pk = ?", random.nextInt(3), pk);
                for (int ck = 0; ck < 8; ck++)
                {
                    int action = random.nextInt(10);
                    if (action < 4)
                        both(indexed, plain, "INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?)", pk, ck, random.nextInt(4), random.nextInt(4));
                    else if (action == 4)
                        both(indexed, plain, "UPDATE %s SET a = ? WHERE pk = ? AND ck = ?", random.nextInt(4), pk, ck);
                    else if (action == 5)
                        both(indexed, plain, "UPDATE %s SET b = ? WHERE pk = ? AND ck = ?", random.nextInt(4), pk, ck);
                    else if (action == 6 && random.nextInt(3) == 0)
                        both(indexed, plain, "DELETE FROM %s WHERE pk = ? AND ck = ?", pk, ck);
                }
            }
            if (flushLast || round < versions.size() - 1)
            {
                flush(KEYSPACE, indexed);
                flush(KEYSPACE, plain);
            }
        }
        SAIUtil.resetCurrentVersion();

        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, indexed);
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(cfs.getLiveSSTables().stream().map(s -> group.descriptorFor(s).perSSTableComponents().version()))
        .containsAll(flushLast ? versions : versions.subList(0, versions.size() - 1));

        List<String> queries = new ArrayList<>();
        String select = "SELECT pk, ck FROM " + KEYSPACE + ".%s WHERE ";
        for (int a = 0; a < 4; a++)
            for (int b = 0; b < 4; b++)
                queries.add(select + "a = " + a + " AND b = " + b);
        queries.add(select + "a > 1 AND b < 2");
        queries.add(select + "a = 1 OR b = 2");
        queries.add(select + "a != 1 AND b = 2");
        queries.add(select + "a > 0 AND b > 0 LIMIT 7");
        queries.add(select + "pk = " + (firstPk + 5) + " AND a = 1 AND b >= 1");
        queries.add(select + "token(pk) > 0 AND a = 1 AND b >= 1");
        queries.add(select + "pk = " + (firstPk + 5) + " AND ck >= 2 AND ck < 6 AND a >= 1 AND b >= 1");
        if (withStatic)
        {
            for (int st = 0; st < 3; st++)
            {
                queries.add(select + "st = " + st + " AND a = 1");
                queries.add(select + "st = " + st + " AND a >= 2 AND b <= 1");
                queries.add(select + "st = " + st + " OR b = 3");
            }
            queries.add("SELECT pk FROM " + KEYSPACE + ".%s WHERE st = 1 AND a = 2 PER PARTITION LIMIT 1");
        }

        for (int level : new int[]{ 1, 0 })
        {
            CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(level);
            for (String query : queries)
            {
                List<String> expected = makeRowStrings(executeFormattedQuery(String.format(query, plain) + " ALLOW FILTERING"));
                List<String> actual = makeRowStrings(executeFormattedQuery(String.format(query, indexed)));
                assertThat(actual).as("%s at optimization level %s over versions %s", query, level, versions).isEqualTo(expected);
            }
        }
    }

    private void both(String indexed, String plain, String statement, Object... values)
    {
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + indexed), values);
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + plain), values);
    }
}
