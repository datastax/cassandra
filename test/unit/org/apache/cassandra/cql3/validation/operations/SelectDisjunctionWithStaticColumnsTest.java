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

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.RandomStaticDisjunctions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.service.ClientState;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the queries with the OR operator across static and regular columns without SAI indexes. The tests with SAI
 * indexes are in {@link org.apache.cassandra.index.sai.cql.StaticColumnDisjunctionTest}.
 */
public class SelectDisjunctionWithStaticColumnsTest extends CQLTester
{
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
        createTable(RandomStaticDisjunctions.TABLE);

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
     * A partition whose static row doesn't match and that only has range tombstones isn't a match, nor counts for the
     * limit and the paging.
     */
    @Test
    public void testStaticRowWithoutMatchAndRangeTombstone() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");

        for (int pk = 0; pk < 10; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, 6)", pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck > 0", pk);
        }
        for (int pk = 10; pk < 15; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 1)", pk);
        // a range tombstone before the row that matches
        execute("INSERT INTO %s (pk, ck, s, v) VALUES (15, 9, 6, 1)");
        execute("DELETE FROM %s WHERE pk = 15 AND ck > 0 AND ck < 9");

        String query = "SELECT pk, s FROM %s WHERE v = 1 OR s = 5";
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(query + " ALLOW FILTERING"),
                                    row(10, null), row(11, null), row(12, null), row(13, null), row(14, null), row(15, 6));
            assertThat(execute(query + " LIMIT 3 ALLOW FILTERING")).hasSize(3).allMatch(r -> r.getInt("pk") >= 10);
            for (int pageSize : new int[]{ 1, 4, 100 })
                assertThat(executeNetWithPaging(query + " ALLOW FILTERING", pageSize).all()).hasSize(6);
        });
    }

    /**
     * The same as above with an IN restriction on the partition key, which reads a group of single partition commands.
     */
    @Test
    public void testPartitionKeyInWithStaticRowWithoutMatch() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY(pk, ck))");

        // static row that matches, without rows
        for (int pk = 0; pk < 3; pk++)
            execute("INSERT INTO %s (pk, s) VALUES (?, 5)", pk);
        // static row that doesn't match, with only a range tombstone
        for (int pk = 3; pk < 5; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, 6)", pk);
            execute("DELETE FROM %s WHERE pk = ? AND ck > 0", pk);
        }
        // static row that doesn't match, with only a dead row that would match
        for (int pk = 5; pk < 7; pk++)
        {
            execute("INSERT INTO %s (pk, ck, s, v) VALUES (?, 1, 6, 1) USING TIMESTAMP 1", pk);
            execute("DELETE FROM %s USING TIMESTAMP 2 WHERE pk = ? AND ck = 1", pk);
        }
        // static row that doesn't match, with a matching row
        for (int pk = 7; pk < 9; pk++)
            execute("INSERT INTO %s (pk, ck, s, v) VALUES (?, 1, 6, 1)", pk);
        // static row that matches, with a row that doesn't
        execute("INSERT INTO %s (pk, ck, s, v) VALUES (9, 1, 5, 2)");
        // static row that doesn't match, with a row that doesn't
        execute("INSERT INTO %s (pk, ck, s, v) VALUES (10, 1, 6, 2)");

        String query = "SELECT pk, ck FROM %s WHERE pk IN (0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10) AND (s = 5 OR v = 1)";
        Object[][] expected = { row(0, null), row(1, null), row(2, null), row(7, 1), row(8, 1), row(9, 1) };
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(query + " ALLOW FILTERING"), expected);
            for (int limit : new int[]{ 1, 3, 5, 6, 100 })
            {
                int count = Math.min(limit, expected.length);
                assertThat(execute(query + " LIMIT " + limit + " ALLOW FILTERING"))
                    .hasSize(count)
                    .allMatch(r -> r.getInt("pk") <= 2 || (r.getInt("pk") >= 7 && r.getInt("pk") <= 9));
                for (int pageSize : new int[]{ 1, 2, 4, 100 })
                    assertThat(executeNetWithPaging(query + " LIMIT " + limit + " ALLOW FILTERING", pageSize).all()).hasSize(count);
            }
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
        createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");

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
        // a partition without rows whose static row matches all the conditions on static columns, and two that don't match
        execute("INSERT INTO %s (pk, s1, s2) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (pk, s1, s2) VALUES (2, 9, 9)");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (3, 9, 9, 9)");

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
        assertAgreement("s1 IN (1, 2)", true);
        assertAgreement("s1 IN (1, 2) OR a IN (1, 2)", true);
        assertAgreement("s1 = 1 AND (s2 = 1 OR a = 1)", true);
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

        // the row counter decides when to stop
        Object[][] expected = returnsPartitionsWithoutRows ? new Object[][]{ row(1) } : new Object[0][];
        assertRows(execute("SELECT pk FROM %s WHERE " + where + " LIMIT 1 ALLOW FILTERING"), expected);
    }
}
