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

package org.apache.cassandra.cql3.validation.operations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;

import org.junit.Test;

import com.datastax.driver.core.ResultSet;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.service.ClientState;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the queries with the OR operator across static and regular columns without SAI indexes. The tests with SAI
 * indexes are in {@link org.apache.cassandra.index.sai.cql.StaticColumnDisjunctionTest}.
 */
public class SelectDisjunctionWithStaticColumnsTest extends CQLTester
{
    private static final String[] COLUMNS = { "s1", "s2", "v1", "v2" };

    @Test
    public void testStaticColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");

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
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s = 1 OR v = 20 ALLOW FILTERING"), row(1, 1), row(1, 2), row(2, 2));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE s = 9 OR v = 30 ALLOW FILTERING"), row(4, 1));
            // both conditions of a branch must match
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE (s = 1 AND v = 10) OR v = 30 ALLOW FILTERING"), row(1, 1), row(4, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE (s = 1 AND v = 10) OR (s = 2 AND v = 20) ALLOW FILTERING"), row(1, 1), row(2, 2));
            // a partition that only has a static row
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE s = 3 OR v = 30 ALLOW FILTERING"), row(3, 3), row(4, null));
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE s = 3 OR s = 9 ALLOW FILTERING"), row(3, 3));
            assertRows(execute("SELECT pk, s FROM %s WHERE s = 9 OR v = 99 ALLOW FILTERING"));
            // the partition key is checked with the rest of the tree
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE pk = 1 AND (s = 2 OR v = 20) ALLOW FILTERING"), row(1, 2));
        });
    }

    /**
     * Compares random trees of AND and OR over static and regular columns with a model of the expected results.
     */
    @Test
    public void testRandomTrees() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, v1 int, v2 int, PRIMARY KEY(pk, ck))");

        // each partition: the static values, or null if it has no static row, and its rows by clustering
        Map<Integer, Integer[]> statics = new HashMap<>();
        Map<Integer, Map<Integer, Integer[]>> rows = new HashMap<>();
        for (int pk = 0; pk < 40; pk++)
        {
            if (getRandom().nextIntBetween(0, 3) > 0)
            {
                Integer[] values = { randomValue(), randomValue() };
                statics.put(pk, values);
                execute("INSERT INTO %s (pk, s1, s2) VALUES (?, ?, ?)", pk, values[0], values[1]);
            }
            Map<Integer, Integer[]> partition = new HashMap<>();
            for (int ck = 0; ck < getRandom().nextIntBetween(0, 4); ck++)
            {
                Integer[] values = { randomValue(), randomValue() };
                partition.put(ck, values);
                execute("INSERT INTO %s (pk, ck, v1, v2) VALUES (?, ?, ?, ?)", pk, ck, values[0], values[1]);
            }
            if (statics.containsKey(pk) || !partition.isEmpty())
                rows.put(pk, partition);
        }

        beforeAndAfterFlush(() -> {
            for (int i = 0; i < 100; i++)
            {
                Node tree = randomTree(0, getRandom().nextBoolean());
                String where = tree.toCql();

                Set<List<Integer>> expected = new HashSet<>();
                for (Map.Entry<Integer, Map<Integer, Integer[]>> partition : rows.entrySet())
                {
                    Integer[] staticValues = statics.get(partition.getKey());
                    if (partition.getValue().isEmpty())
                    {
                        if (tree.isSatisfiedBy(staticValues, null))
                            expected.add(Arrays.asList(partition.getKey(), null));
                    }
                    for (Map.Entry<Integer, Integer[]> row : partition.getValue().entrySet())
                        if (tree.isSatisfiedBy(staticValues, row.getValue()))
                            expected.add(Arrays.asList(partition.getKey(), row.getKey()));
                }

                int pageSize = getRandom().nextIntBetween(1, 20);
                assertThat(keys(executeNetWithPaging("SELECT pk, ck FROM %s WHERE " + where + " ALLOW FILTERING", pageSize)))
                .as("query %s", where)
                .isEqualTo(expected);
            }
        });
    }

    private static int randomValue()
    {
        return getRandom().nextIntBetween(0, 2);
    }

    private static Set<List<Integer>> keys(ResultSet result)
    {
        Set<List<Integer>> keys = new HashSet<>();
        for (com.datastax.driver.core.Row row : result)
            keys.add(Arrays.asList(row.getInt("pk"), row.isNull("ck") ? null : row.getInt("ck")));
        return keys;
    }

    /**
     * Generates a tree whose levels alternate AND and OR. The leaves of an AND are on distinct columns, since CQL rejects
     * two equalities on the same column in a conjunction.
     */
    private static Node randomTree(int depth, boolean isDisjunction)
    {
        Node node = new Node();
        node.isDisjunction = isDisjunction;
        Set<Integer> leafColumns = new HashSet<>();
        for (int i = 0; i < getRandom().nextIntBetween(2, 3); i++)
        {
            if (depth < 2 && getRandom().nextBoolean())
            {
                node.children.add(randomTree(depth + 1, !isDisjunction));
                continue;
            }

            Node leaf = new Node();
            leaf.column = getRandom().nextIntBetween(0, COLUMNS.length - 1);
            leaf.value = randomValue();
            if (isDisjunction || leafColumns.add(leaf.column))
                node.children.add(leaf);
        }
        return node;
    }

    /**
     * An expression on {@link #COLUMNS} if it has no children, otherwise an AND or an OR of its children.
     */
    private static class Node
    {
        boolean isDisjunction;
        final List<Node> children = new ArrayList<>();
        int column;
        int value;

        String toCql()
        {
            if (children.isEmpty())
                return COLUMNS[column] + " = " + value;

            StringJoiner joiner = new StringJoiner(isDisjunction ? " OR " : " AND ", "(", ")");
            for (Node child : children)
                joiner.add(child.toCql());
            return joiner.toString();
        }

        /**
         * @param staticValues the static values, or {@code null} if the partition has no static row
         * @param rowValues the regular values, or {@code null} for a partition with no rows
         */
        boolean isSatisfiedBy(Integer[] staticValues, Integer[] rowValues)
        {
            if (children.isEmpty())
            {
                Integer[] values = column < 2 ? staticValues : rowValues;
                return values != null && values[column % 2] == value;
            }

            for (Node child : children)
                if (child.isSatisfiedBy(staticValues, rowValues) == isDisjunction)
                    return isDisjunction;
            return !isDisjunction;
        }
    }

    /**
     * A disjunction with only static columns in nested branches doesn't filter rows, so it keeps the partitions without rows.
     */
    @Test
    public void testNestedStaticBranchesWithPartitionWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, PRIMARY KEY(pk, ck))");
        execute("INSERT INTO %s (pk, s1, s2) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (pk, s1, s2) VALUES (2, 2, 2)");

        beforeAndAfterFlush(() -> assertRows(execute("SELECT pk FROM %s WHERE (s1 = 1 AND s2 = 1) OR s1 = 9 ALLOW FILTERING"), row(1)));
    }

    /**
     * A partition with no matching rows doesn't match if all the branches of the disjunction need a matching row.
     */
    @Test
    public void testDisjunctionOfRegularColumnsWithPartitionWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY(pk, ck))");

        for (int pk = 0; pk < 5; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, 1)", pk);
        for (int pk = 5; pk < 10; pk++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (?, 1, 1)", pk);
        // a live static row and a range tombstone
        execute("INSERT INTO %s (pk, s) VALUES (10, 1)");
        execute("DELETE FROM %s WHERE pk = 10 AND ck > 0");

        Object[][] regularRows = { row(5, null), row(6, null), row(7, null), row(8, null), row(9, null) };
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE a = 1 OR b = 1 ALLOW FILTERING"), regularRows);
            assertThat(execute("SELECT pk, s FROM %s WHERE a = 1 OR b = 1 LIMIT 3 ALLOW FILTERING")).hasSize(3)
                                                                                                  .allMatch(r -> r.getInt("pk") >= 5 && r.getInt("pk") < 10);
            assertEmpty(execute("SELECT pk, s FROM %s WHERE (a = 1 AND s = 1) OR (b = 1 AND s = 1) ALLOW FILTERING"));
            // a branch without a row level restriction selects the partitions without rows
            assertRowsIgnoringOrder(execute("SELECT pk, s FROM %s WHERE (a = 1 AND b = 1) OR s = 1 ALLOW FILTERING"),
                                    row(0, 1), row(1, 1), row(2, 1), row(3, 1), row(4, 1), row(10, 1));
        });
    }

    /**
     * Legacy indexes serve the top level conjunction, and they must ignore what is under a disjunction when they select
     * the keys they read.
     */
    @Test
    public void testLegacyIndexWithKeysUnderDisjunction() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, v int, PRIMARY KEY(pk, ck))");
        createIndex("CREATE INDEX ON %s(v)");

        execute("INSERT INTO %s (pk, ck, a, v) VALUES (1, 1, 1, 3)");
        execute("INSERT INTO %s (pk, ck, a, v) VALUES (1, 2, 2, 3)");
        execute("INSERT INTO %s (pk, ck, a, v) VALUES (2, 1, 3, 3)");
        execute("INSERT INTO %s (pk, ck, a, v) VALUES (2, 2, 4, 4)");

        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE v = 3 AND (ck = 1 OR a = 2) ALLOW FILTERING"),
                                    row(1, 1), row(1, 2), row(2, 1));
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE v = 3 AND (pk = 1 OR a = 3) ALLOW FILTERING"),
                                    row(1, 1), row(1, 2), row(2, 1));
        });
    }

    /**
     * The CQL layer and the row filter decide separately whether a partition with no rows can match, and they must agree.
     */
    @Test
    public void testPartitionWithoutRowsDecisionAgreement()
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, a int, b int, PRIMARY KEY(pk, ck))");

        assertAgreement("s1 = 1", true);
        assertAgreement("a = 1", false);
        assertAgreement("s1 = 1 OR a = 1", true);
        assertAgreement("a = 1 OR b = 1", false);
        assertAgreement("ck = 1 OR a = 1", false);
        assertAgreement("s1 = 1 AND (a = 1 OR b = 1)", false);
        assertAgreement("(s1 = 1 AND s2 = 1) OR s1 = 2", true);
        assertAgreement("(s1 = 1 AND a = 1) OR s2 = 1", true);
        assertAgreement("(s1 = 1 AND a = 1) OR (s2 = 1 AND b = 1)", false);
        assertAgreement("(s1 = 1 OR a = 1) AND (s2 = 1 OR b = 1)", true);
        assertAgreement("(s1 = 1 OR a = 1) AND b = 1", false);
        assertAgreement("pk = 1 AND (s1 = 1 OR ck = 1)", true);
        assertAgreement("pk = 1 AND (a = 1 OR ck = 1)", false);
        assertAgreement("pk = 1 OR a = 1", true);
        assertAgreement("(pk = 1 AND a = 1) OR b = 1", false);
        assertAgreement("(pk = 1 AND a = 1) OR s1 = 1", true);
    }

    private void assertAgreement(String where, boolean returnsPartitionsWithoutRows)
    {
        SelectStatement statement = (SelectStatement) parseStatement("SELECT * FROM %s WHERE " + where + " ALLOW FILTERING");
        boolean cqlLayer = statement.getRestrictions().returnStaticContentOnPartitionWithNoRows();
        boolean rowFilter = !statement.getRowFilter(QueryOptions.DEFAULT, ClientState.forInternalCalls()).needsMatchingRow();
        assertThat(cqlLayer).as("CQL layer for %s", where).isEqualTo(returnsPartitionsWithoutRows);
        assertThat(rowFilter).as("row filter for %s", where).isEqualTo(returnsPartitionsWithoutRows);
    }
}
