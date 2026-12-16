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
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the queries with partition key columns under the OR operator, and the SAI index on the only partition key column.
 */
@RunWith(Parameterized.class)
public class PartitionKeyDisjunctionTest extends SAITester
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
     * A partition with only a static row matches an index on a partition key column after a flush, a compaction and an
     * index build.
     */
    @Test
    public void testIndexOnPartitionKeyWithPartitionWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));
        disableCompaction(KEYSPACE);

        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        execute("INSERT INTO %s (pk, ck, s, a) VALUES (2, 1, 2, 2)");
        execute("INSERT INTO %s (pk, ck, s, a) VALUES (3, 1, 3, 3)");
        // the rows are gone and the static row stays
        execute("INSERT INTO %s (pk, s) VALUES (4, 4)");
        execute("INSERT INTO %s (pk, ck, a) VALUES (4, 1, 4)");
        execute("DELETE FROM %s WHERE pk = 4 AND ck = 1");
        // a partition without a static row
        execute("INSERT INTO %s (pk, ck, a) VALUES (5, 1, 5)");

        CheckedFunction assertions = () -> {
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE pk = 1 OR a = 3"), row(1, 1), row(3, 3));
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE pk = 4 OR a = 2"), row(4, 4), row(2, 2));
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE pk = 1 OR pk = 2"), row(1, 1), row(2, 2));
            assertRows(execute("SELECT pk, a FROM %s WHERE pk = 5 OR a = -1"), row(5, 5));
        };

        assertions.apply();
        flush();
        assertions.apply();
        compact();
        assertions.apply();

        // the index is created after the data
        dropIndex("DROP INDEX %s." + currentTable() + "_pk_idx");
        createIndex(String.format(SAI, "pk"));
        assertions.apply();
    }

    @Test
    public void testLikeOnOnlyPartitionKeyColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck int, a int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));

        execute("INSERT INTO %s (pk, ck, a) VALUES ('abc', 1, 1)");
        execute("INSERT INTO %s (pk, ck, a) VALUES ('abd', 1, 2)");
        execute("INSERT INTO %s (pk, ck, a) VALUES ('xyz', 1, 3)");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk LIKE 'ab%%'"), row("abc"), row("abd"));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk LIKE 'abc%%' OR a = 3"), row("abc"), row("xyz"));
        });
    }

    /**
     * An index on the partition key doesn't change the queries that don't need it.
     */
    @Test
    public void testIndexOnPartitionKeyDoesNotAffectFullyRestrictedPartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c1 int, c2 int, v int, PRIMARY KEY(pk, c1, c2))");
        createIndex(String.format(SAI, "pk"));

        execute("INSERT INTO %s (pk, c1, c2, v) VALUES (1, 1, 1, 3)");
        execute("INSERT INTO %s (pk, c1, c2, v) VALUES (1, 2, 2, 3)");
        execute("INSERT INTO %s (pk, c1, c2, v) VALUES (2, 1, 1, 3)");
        execute("INSERT INTO %s (pk, c1, c2, v) VALUES (3, 1, 1, 3)");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk, c1 FROM %s WHERE pk IN (1, 2) AND v = 3 ALLOW FILTERING"), row(1, 1), row(1, 2), row(2, 1));
            assertRows(execute("SELECT c1 FROM %s WHERE pk = 1 AND v = 3 ORDER BY c1 DESC ALLOW FILTERING"), row(2), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk, c1 FROM %s WHERE pk IN (1, 2) AND c2 = 1 ALLOW FILTERING"), row(1, 1), row(2, 1));
            assertThatThrownBy(() -> execute("SELECT c1 FROM %s WHERE pk = 1 AND v = 3"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE);
        });
    }

    /**
     * With all the components of a composite partition key restricted, a relation that doesn't select partitions by a
     * key value, such as LIKE or ':', is served by an index instead of building the key.
     */
    @Test
    public void testCompositePartitionKeyWithRelationsNotSelectingByValue() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 text, k3 text, ck int, PRIMARY KEY((k1, k2, k3), ck))");
        createIndex(String.format(SAI, "k2"));
        createIndex("CREATE CUSTOM INDEX ON %s(k3) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        execute("INSERT INTO %s (k1, k2, k3, ck) VALUES (0, 'abc', 'red fox', 1)");
        execute("INSERT INTO %s (k1, k2, k3, ck) VALUES (0, 'abd', 'blue fox', 1)");
        execute("INSERT INTO %s (k1, k2, k3, ck) VALUES (0, 'xyz', 'red fox', 1)");
        execute("INSERT INTO %s (k1, k2, k3, ck) VALUES (1, 'abc', 'red fox', 1)");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k1, k2 FROM %s WHERE k1 = 0 AND k2 LIKE 'ab%%' AND k3 = 'red fox' ALLOW FILTERING"),
                                    row(0, "abc"));
            assertRowsIgnoringOrder(execute("SELECT k1, k2 FROM %s WHERE k1 = 0 AND k2 = 'abd' AND k3 : 'fox' ALLOW FILTERING"),
                                    row(0, "abd"));
        });
    }

    /**
     * An index on a component of the partition key isn't used when the whole partition key is restricted, so the query
     * can have ORDER BY, and CONTAINS on a clustering column needs filtering.
     */
    @Test
    public void testIndexOnPartitionKeyComponentWithWholePartitionKeyRestricted() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, c1 int, c2 int, v int, PRIMARY KEY((k1, k2), c1, c2))");
        createIndex(String.format(SAI, "k1"));

        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (0, 0, 1, 0, 1)");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (0, 0, 2, 1, 1)");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (0, 0, 3, 0, 2)");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (0, 0, 4, 0, 1)");
        execute("INSERT INTO %s (k1, k2, c1, c2, v) VALUES (0, 1, 5, 0, 1)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT c1 FROM %s WHERE k1 = 0 AND k2 = 0 AND v = 1 ORDER BY c1 DESC ALLOW FILTERING"), row(4), row(2), row(1));
            assertRows(execute("SELECT c1 FROM %s WHERE k1 = 0 AND k2 = 0 AND c2 = 0 ORDER BY c1 DESC ALLOW FILTERING"), row(4), row(3), row(1));
        });

        createTable("CREATE TABLE %s (k1 int, k2 int, c frozen<set<int>>, PRIMARY KEY((k1, k2), c))");
        createIndex(String.format(SAI, "k1"));
        assertThatThrownBy(() -> execute("SELECT c FROM %s WHERE k1 = 0 AND k2 = 0 AND c CONTAINS 1"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage("Clustering columns can only be restricted with CONTAINS with a secondary index or filtering");
    }

    @Test
    public void testPartitionKeyOperatorsWithoutIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "a"));
        insertKeyedRows();

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk IN (1, 3) OR a = 3 ALLOW FILTERING"), row(1, 1), row(1, 2), row(2, 1), row(3, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk > 2 OR a = 1 ALLOW FILTERING"), row(1, 1), row(3, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk >= 2 AND a = 3 OR pk = 1 AND a = 1 ALLOW FILTERING"), row(2, 1), row(1, 1));
        });
    }

    @Test
    public void testAggregationsAndDistinct() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));
        insertKeyedRows();

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT count(*) FROM %s WHERE pk = 1 OR a = 3"), row(3L));
            assertRows(execute("SELECT max(a) FROM %s WHERE pk = 1 OR a = 3"), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk, count(*) FROM %s WHERE pk = 1 OR a = 3 GROUP BY pk"), row(1, 2L), row(2, 1L));
            assertRowsIgnoringOrder(execute("SELECT DISTINCT pk FROM %s WHERE pk = 1 OR a = 3"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 3 PER PARTITION LIMIT 1"), row(1, 1), row(2, 1));
        });
    }

    /**
     * A key that is too long for an index isn't indexed, as for any other column. It's still read directly by its key.
     */
    @Test
    public void testIndexOnPartitionKeyWithOversizedKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text PRIMARY KEY, a int)");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));

        String longKey = "k".repeat(10000);
        execute("INSERT INTO %s (pk, a) VALUES (?, 1)", longKey);
        execute("INSERT INTO %s (pk, a) VALUES ('short', 2)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT a FROM %s WHERE pk = ?", longKey), row(1));
            // the index can't find the long key, only its other branch matches
            assertRows(execute("SELECT a FROM %s WHERE pk = ? OR a = 2", longKey), row(2));
            assertRows(execute("SELECT a FROM %s WHERE pk = 'short' OR a = 9"), row(2));
        });
    }

    /**
     * ORDER BY sorts all the rows of a partition that the index on the only partition key column finds by its static row.
     */
    @Test
    public void testOrderByWithPartitionKeyAndStaticRows() throws Throwable
    {
        // BM25 needs a recent version, and AA has no keys of static rows
        Assume.assumeTrue(version.onOrAfter(Version.BM25_EARLIEST));

        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, body text, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));
        createIndex(String.format(SAI, "b"));
        createIndex(String.format(SAI, "v"));
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        execute("INSERT INTO %s (pk, s) VALUES (1, 1)");
        execute("INSERT INTO %s (pk, ck, a, b, body, v) VALUES (1, 1, 1, 100, 'apple', [0, 1])");
        execute("INSERT INTO %s (pk, ck, a, b, body, v) VALUES (1, 2, 1, 30, 'apple apple apple', [0.9, 0.1])");
        execute("INSERT INTO %s (pk, ck, s, a, b, body, v) VALUES (2, 1, 2, 2, 50, 'apple apple', [1, 0])");
        execute("INSERT INTO %s (pk, s) VALUES (3, 3)");
        for (int pk = 10; pk < 60; pk++)
            execute("INSERT INTO %s (pk, ck, s, a, b, body, v) VALUES (?, 1, ?, ?, ?, 'apple', [0.5, 0.5])", pk, pk, pk, pk);

        beforeAndAfterFlush(() -> {
            for (String plan : new String[]{ "", " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}" })
            {
                assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 2 ORDER BY b ASC LIMIT 10" + plan),
                           row(1, 2), row(2, 1), row(1, 1));
                assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 2 ORDER BY b DESC LIMIT 10" + plan),
                           row(1, 1), row(2, 1), row(1, 2));
                assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 2 ORDER BY v ANN OF [1, 0] LIMIT 10" + plan),
                           row(2, 1), row(1, 2), row(1, 1));
                assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 2 ORDER BY body BM25 OF 'apple' LIMIT 10" + plan),
                           row(1, 2), row(2, 1), row(1, 1));
            }
        });
    }

    /**
     * ANN orders the rows of a partition with a static row in an sstable whose ceiling of a key from another source is
     * that static row.
     */
    @Test
    public void testAnnOrderByWithPartitionKeyAndStaticRowAcrossSources()
    {
        // vectors need a recent version, and AA has no keys of static rows
        Assume.assumeTrue(version.onOrAfter(Version.VECTOR_EARLIEST));

        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, v vector<float, 2>, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction(KEYSPACE);

        execute("INSERT INTO %s (pk, ck, a, v) VALUES (5, 1, 9, [1, 9])");
        execute("INSERT INTO %s (pk, s) VALUES (2, 2)");
        for (int ck = 1; ck <= 4; ck++)
            execute("INSERT INTO %s (pk, ck, a, v) VALUES (2, ?, 3, ?)", ck, vector(1f, (float) ck));
        execute("INSERT INTO %s (pk, ck, a, v) VALUES (3, 1, 10, [1, 10])");
        flush();
        execute("INSERT INTO %s (pk, ck, a, v) VALUES (1, 1, 2, [1, 0])");

        String query = "SELECT pk, ck FROM %s WHERE pk = 2 OR a = 2 ORDER BY v ANN OF [1, 0] LIMIT 10 " +
                       "WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}";
        assertRows(execute(query), row(1, 1), row(2, 1), row(2, 2), row(2, 3), row(2, 4));
        flush();
        assertRows(execute(query), row(1, 1), row(2, 1), row(2, 2), row(2, 3), row(2, 4));
    }

    private void insertKeyedRows()
    {
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 1, 1, 5)");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 2, 2, 6)");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 1, 3, 7)");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 2, 4, 8)");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (3, 1, 5, 9)");
    }

    @Test
    public void testPartitionKeyWithoutIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "a"));
        insertKeyedRows();

        beforeAndAfterFlush(() -> {
            assertThatThrownBy(() -> execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 3"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE);

            assertPartitionKeyUnderDisjunction(" ALLOW FILTERING");
        });
    }

    @Test
    public void testOnlyPartitionKeyColumnWithIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));
        createIndex(String.format(SAI, "b"));
        insertKeyedRows();

        beforeAndAfterFlush(() -> {
            assertPartitionKeyUnderDisjunction("");

            // the index also serves relations that aren't nested
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1"), row(1, 1), row(1, 2));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 AND a = 2"), row(1, 2));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk > 2"), row(3, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk != 1"), row(2, 1), row(2, 2), row(3, 1));
        });
    }

    @Test
    public void testOnlyPartitionKeyColumnWithIndexAndNoClustering() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int)");
        createIndex(String.format(SAI, "pk"));
        createIndex(String.format(SAI, "a"));

        execute("INSERT INTO %s (pk, a) VALUES (1, 1)");
        execute("INSERT INTO %s (pk, a) VALUES (2, 2)");
        execute("INSERT INTO %s (pk, a) VALUES (3, 3) USING TTL 1000");
        execute("INSERT INTO %s (pk, a) VALUES (4, 4)");
        execute("DELETE FROM %s WHERE pk = 4");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk = 1 OR a = 2"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk IN (1, 3) OR a = 2"), row(1), row(2), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE pk = 4 OR a = 4"));
            assertRows(execute("SELECT pk FROM %s WHERE pk = 9 OR a = 9"));
        });
    }

    @Test
    public void testPartitionKeyComponents() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, a int, PRIMARY KEY((k1, k2), ck))");
        createIndex(String.format(SAI, "k1"));
        createIndex(String.format(SAI, "a"));

        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (1, 1, 1, 1)");
        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (1, 2, 1, 2)");
        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (2, 1, 1, 3)");
        execute("INSERT INTO %s (k1, k2, ck, a) VALUES (2, 2, 1, 4)");

        beforeAndAfterFlush(() -> {
            // an indexed component doesn't need filtering
            assertRowsIgnoringOrder(execute("SELECT k1, k2 FROM %s WHERE k1 = 1 OR a = 3"), row(1, 1), row(1, 2), row(2, 1));

            // a component that isn't indexed does
            assertThatThrownBy(() -> execute("SELECT k1, k2 FROM %s WHERE k2 = 1 OR a = 4"))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE);
            assertRowsIgnoringOrder(execute("SELECT k1, k2 FROM %s WHERE k2 = 1 OR a = 4 ALLOW FILTERING"), row(1, 1), row(2, 1), row(2, 2));

            // all the components in a branch
            assertRowsIgnoringOrder(execute("SELECT k1, k2 FROM %s WHERE (k1 = 1 AND k2 = 2) OR a = 3 ALLOW FILTERING"), row(1, 2), row(2, 1));
        });
    }

    /**
     * The bind markers of a partition key under a disjunction aren't reported as the partition key that drivers route by.
     */
    @Test
    public void testPartitionKeyBindIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, PRIMARY KEY(pk, ck))");

        assertThat(partitionKeyBindIndexes("SELECT pk FROM %s WHERE pk = ? OR a = ? ALLOW FILTERING")).isNull();
        assertThat(partitionKeyBindIndexes("SELECT pk FROM %s WHERE pk = ? AND (pk = ? OR a = ?) ALLOW FILTERING")).containsExactly((short) 0);
    }

    private short[] partitionKeyBindIndexes(String query)
    {
        return QueryProcessor.prepareInternal(formatQuery(query)).statement.getPartitionKeyBindVariableIndexes();
    }

    /**
     * Only the queries can have a partition key under a disjunction, and it must be a value of the column.
     */
    @Test
    public void testPartitionKeyRestrictionsThatRemainInvalid()
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "a"));

        assertThatThrownBy(() -> execute("SELECT pk FROM %s WHERE token(pk) > 0 OR a = 1 ALLOW FILTERING"))
        .isInstanceOf(InvalidRequestException.class)
        .hasMessage(StatementRestrictions.TOKEN_RESTRICTION_MUST_BE_TOP_LEVEL);
        assertThatThrownBy(() -> execute("CREATE MATERIALIZED VIEW " + KEYSPACE + ".pk_under_or AS SELECT * FROM %s " +
                                         "WHERE (pk = 1 OR a = 1) AND ck IS NOT NULL AND a IS NOT NULL PRIMARY KEY (a, pk, ck)"))
        .hasMessageContaining(String.format(StatementRestrictions.PARTITION_KEY_RESTRICTION_IN_VIEW_MUST_BE_TOP_LEVEL, "pk"));
        assertThatThrownBy(() -> execute("DELETE FROM %s WHERE pk = 1 OR pk = 2"))
        .isInstanceOf(InvalidRequestException.class);
        assertThatThrownBy(() -> execute("UPDATE %s SET a = 1 WHERE (pk = 1 OR pk = 2) AND ck = 1"))
        .isInstanceOf(InvalidRequestException.class);
    }

    private void assertPartitionKeyUnderDisjunction(String filtering) throws Throwable
    {
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR a = 3" + filtering), row(1, 1), row(1, 2), row(2, 1));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 OR pk = 3" + filtering), row(1, 1), row(1, 2), row(3, 1));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE a = 2 OR (pk = 2 AND a = 4)" + filtering), row(1, 2), row(2, 2));
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 9 OR a = 3" + filtering), row(2, 1));
        assertRows(execute("SELECT pk, ck FROM %s WHERE pk = 9 OR a = 99" + filtering));
        // a top level relation selects the partition, and the nested ones filter it
        assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 AND (pk = 2 OR a = 2)" + filtering), row(1, 2));
    }

    /**
     * A partition with only a static row counts for the paging when it matches a partition key under a disjunction.
     */
    @Test
    public void testPagingWithPartitionKeyAndPartitionsWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");
        createIndex(String.format(SAI, "v"));

        for (int pk = 0; pk < 5; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, 3)", pk);
        for (int pk = 5; pk < 15; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 30)", pk);

        beforeAndAfterFlush(() -> {
            for (int pageSize : new int[]{ 1, 3, 6, 1000 })
            {
                ResultSet result = executeNetWithPaging("SELECT pk, s FROM %s WHERE pk = 0 OR v = 30 ALLOW FILTERING", pageSize);
                assertThat(result.all()).hasSize(11);
            }
        });
    }
}
