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

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.datastax.driver.core.Row;
import org.apache.cassandra.cql3.CQLTester;

import static org.junit.Assert.assertEquals;

/**
 * Reads that select only some of the static columns.
 */
@RunWith(Parameterized.class)
public class StaticColumnsSelectionTest extends CQLTester
{
    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object> parameters()
    {
        return Arrays.asList("default", "trie", "trie_stage1", "trie_stage2", "trie_stage3", "skiplist");
    }

    /// A page can start past the only clustering that the query selects in a partition. The static row that is read then
    /// must only have the static columns selected, or the response can't be serialized.
    @Test
    public void testPagesWithoutRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = '" + memtable + '\'');
        for (int pk = 0; pk < 5; pk++)
            execute("INSERT INTO %s (pk, ck, s1, s2, v) VALUES (?, 0, 1, 2, 3)", pk);

        beforeAndAfterFlush(() -> {
            assertPaged("SELECT pk, s1 FROM %s WHERE ck = 0 ALLOW FILTERING", "s1", 1);
            assertPaged("SELECT pk, s1 FROM %s WHERE s1 = 1 AND ck = 0 ALLOW FILTERING", "s1", 1);
            // no static column
            assertPaged("SELECT pk, v FROM %s WHERE ck = 0 ALLOW FILTERING", "v", 3);
        });
    }

    /// A query that selects no static column still returns a partition that only has static data.
    @Test
    public void testPartitionWithOnlyStaticData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = '" + memtable + '\'');
        execute("INSERT INTO %s (pk, s) VALUES (0, 1)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT v FROM %s WHERE pk = 0"), row((Integer) null));
            assertRows(execute("SELECT s FROM %s WHERE pk = 0"), row(1));
        });
    }

    /// The values of a static column written before it is dropped aren't returned when it is added again, also before
    /// they are flushed.
    @Test
    public void testDroppedStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = '" + memtable + '\'');
        execute("INSERT INTO %s (pk, ck, s1, s2, v) VALUES (0, 0, 1, 2, 3)");
        execute("ALTER TABLE %s DROP s2");
        execute("ALTER TABLE %s ADD s2 int static");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT s1, s2 FROM %s WHERE pk = 0"), row(1, null));
            assertRows(execute("SELECT s2, v FROM %s WHERE pk = 0 AND ck = 0"), row(null, 3));
            // no row to read: the partition is returned only if its static row has a value
            assertEmpty(execute("SELECT s2, v FROM %s WHERE pk = 0 AND ck = 1"));
        });
    }

    private void assertPaged(String query, String column, int value)
    {
        List<Row> rows = executeNetWithPaging(query, 1).all();
        assertEquals(query, 5, rows.size());
        for (Row row : rows)
            assertEquals(query, value, row.getInt(column));
    }
}
