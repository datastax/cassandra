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

import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.datastax.driver.core.ResultSet;
import org.apache.cassandra.cql3.RandomStaticDisjunctions;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the queries with the OR operator across static and regular columns with SAI indexes. The tests without indexes
 * are in {@link org.apache.cassandra.cql3.validation.operations.SelectDisjunctionWithStaticColumnsTest}.
 */
@RunWith(Parameterized.class)
public class StaticColumnDisjunctionTest extends SAITester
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

    @Test
    public void testStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "v"));

        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 20)");
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 10)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 2, 20)");
        execute("INSERT INTO %s (pk, s) VALUES (3, 3)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (4, 1, 30)");

        beforeAndAfterFlush(() -> {
            // a row can match without a match of its static row, and all the rows of a matching static row match
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s = 1 OR v = 20"), row(1, 1), row(1, 2), row(2, 2));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s = 9 OR v = 30"), row(4, 1));
            // both conditions of a branch must match
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE (s = 1 AND v = 10) OR v = 30"), row(1, 1), row(4, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE (s = 1 AND v = 10) OR (s = 2 AND v = 20)"), row(1, 1), row(2, 2));
            // a partition that only has a static row
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE s = 3 OR v = 30"), row(3, 3), row(4, null));
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE s = 3 OR s = 9"), row(3, 3));
            assertRows(execute("SELECT pk, s FROM %s WHERE s = 9 OR v = 99"));
            // the partition key is checked with the rest of the tree
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 AND (s = 2 OR v = 20)"), row(1, 2));
        });
    }

    /**
     * Compares random trees of AND and OR over indexed columns with a model of the expected results.
     * The same test without indexes is in {@link org.apache.cassandra.cql3.validation.operations.SelectDisjunctionWithStaticColumnsTest}.
     */
    @Test
    public void testRandomTrees() throws Throwable
    {
        createTable(RandomStaticDisjunctions.TABLE);
        for (String target : RandomStaticDisjunctions.INDEX_TARGETS)
            createIndex(String.format(SAI, target));

        RandomStaticDisjunctions disjunctions = new RandomStaticDisjunctions(getRandom(), this::execute, this::executeNetWithPaging);
        disjunctions.write();
        disjunctions.check(50);
        flush();
        disjunctions.check(50);
        // overwrite and delete some of the data in the sstable from the memtable
        disjunctions.write();
        disjunctions.check(50);
        flush();
        disjunctions.check(50);
        compact();
        disjunctions.check(50);
    }

    /**
     * A deleted row still has the clustering that the query looks for. Its partition isn't a match if its static row
     * doesn't match, nor counts for the limit and the paging.
     */
    @Test
    public void testStaticRowWithoutMatchAndDeadRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "ck"));

        for (int pk = 0; pk < 10; pk++)
        {
            execute("INSERT INTO %s (pk, ck, s, v) VALUES (?, 1, 6, 1) USING TIMESTAMP 1", pk);
            execute("DELETE FROM %s USING TIMESTAMP 2 WHERE pk = ? AND ck = 1", pk);
        }
        for (int pk = 10; pk < 15; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 1)", pk);

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE ck = 1 OR s = 5"), row(10), row(11), row(12), row(13), row(14));
            assertThat(execute("SELECT pk FROM %s WHERE ck = 1 OR s = 5 LIMIT 3")).hasSize(3).allMatch(r -> r.getInt("pk") >= 10);
            for (int pageSize : new int[]{ 1, 3, 100 })
                assertThat(executeNetWithPaging("SELECT pk FROM %s WHERE ck = 1 OR s = 5", pageSize).all()).hasSize(5);
        });
    }

    /**
     * An ANN ordering on a static column, with a disjunction of static and regular columns.
     */
    @Test
    public void testOrderByStaticVector() throws Throwable
    {
        Assume.assumeTrue(version.onOrAfter(Version.JVECTOR_EARLIEST));
        createTable("CREATE TABLE %s (pk int, ck int, s int static, sv vector<float, 2> static, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "v"));
        createIndex("CREATE CUSTOM INDEX ON %s(sv) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");

        execute("INSERT INTO %s (pk, ck, s, sv, v) VALUES (1, 1, 1, [1, 0], 1)");
        execute("INSERT INTO %s (pk, ck, s, sv, v) VALUES (2, 1, 2, [1, 1], 3)");
        execute("INSERT INTO %s (pk, ck, s, sv, v) VALUES (3, 1, 2, [1, 2], 1)");

        beforeAndAfterFlush(() -> assertRows(execute("SELECT pk, ck FROM %s WHERE s = 1 OR v = 3 ORDER BY sv ANN OF [1, 0] LIMIT 10"),
                                             row(1, 1), row(2, 1)));
    }

    /**
     * A disjunction with a branch that intersects a static column and a negation on a regular collection, under an
     * intersection, with every plan.
     */
    @Test
    public void testNegationInDisjunctionUnderIntersection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, r set<int>, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "a"));
        createIndex(String.format(SAI, "b"));
        createIndex(String.format(SAI, "r"));

        execute("INSERT INTO %s (pk, ck, s, a, b, r) VALUES (1, 1, 1, 1, 1, {2})");
        execute("INSERT INTO %s (pk, ck, s, a, b, r) VALUES (1, 2, 1, 2, 2, {2})");
        for (int pk = 2; pk <= 19; pk++)
            execute("INSERT INTO %s (pk, ck, s, a, b, r) VALUES (?, 1, 2, 3, 3, {2})", pk);
        execute("INSERT INTO %s (pk, ck, s, a, b, r) VALUES (20, 1, 2, 3, 99, {2})");

        String query = "SELECT pk, ck FROM %s WHERE a = 2 AND ((s = 1 AND r NOT CONTAINS 1) OR b = 99)";
        beforeAndAfterFlush(() -> {
            assertRows(execute(query), row(1, 2));
            assertRows(execute(query + " WITH optimizer_options = {'query_optimization_level': '0'}"), row(1, 2));
        });
    }

    /**
     * The same with an equality on a regular column in place of the negation.
     */
    @Test
    public void testEqualityInDisjunctionUnderIntersection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "a"));
        createIndex(String.format(SAI, "b"));
        createIndex(String.format(SAI, "v"));

        execute("INSERT INTO %s (pk, ck, s, a, b, v) VALUES (1, 1, 1, 1, 1, 7)");
        execute("INSERT INTO %s (pk, ck, s, a, b, v) VALUES (1, 2, 1, 2, 2, 7)");
        for (int pk = 2; pk <= 19; pk++)
            execute("INSERT INTO %s (pk, ck, s, a, b, v) VALUES (?, 1, 2, 3, 3, 7)", pk);
        execute("INSERT INTO %s (pk, ck, s, a, b, v) VALUES (20, 1, 2, 3, 99, 7)");

        String query = "SELECT pk, ck FROM %s WHERE a = 2 AND ((s = 1 AND v = 7) OR b = 99)";
        beforeAndAfterFlush(() -> {
            assertRows(execute(query), row(1, 2));
            assertRows(execute(query + " WITH optimizer_options = {'query_optimization_level': '0'}"), row(1, 2));
        });
    }

    @Test
    public void testLimitWithPartitionsWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "s"));
        createIndex(String.format(SAI, "v"));

        for (int pk = 0; pk < 5; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, 3)", pk);
        for (int pk = 5; pk < 15; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 30)", pk);

        beforeAndAfterFlush(() -> {
            for (int limit : new int[]{ 1, 4, 7, 12, 100 })
            {
                int expected = Math.min(limit, 15);
                assertThat(execute("SELECT pk, s FROM %s WHERE s = 3 OR v = 30 LIMIT " + limit).size()).isEqualTo(expected);
                for (int pageSize : new int[]{ 1, 3, 6, 1000 })
                {
                    ResultSet result = executeNetWithPaging("SELECT pk, s FROM %s WHERE s = 3 OR v = 30 LIMIT " + limit, pageSize);
                    assertThat(result.all()).hasSize(expected);
                }
            }

            for (int pageSize : new int[]{ 1, 3, 6, 1000 })
            {
                ResultSet result = executeNetWithPaging("SELECT pk, s FROM %s WHERE s = 3 OR v = 30 ALLOW FILTERING", pageSize);
                assertThat(result.all()).hasSize(15);
            }
        });
    }
}
