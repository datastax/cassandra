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

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.utils.ByteBufferUtil.EMPTY_BYTE_BUFFER;
import static org.junit.Assert.assertTrue;

/**
 * Each scenario writes a row and its updates to the same memtable, in a table with indexes and in the same table
 * without. Indexed queries must match {@code ALLOW FILTERING} queries on the unindexed table, before and after flush.
 */
public class EmptyValueUpdateTest extends SAITester
{
    private static final Object EMPTY = EMPTY_BYTE_BUFFER;

    @Test
    public void testText() throws Throwable
    {
        checkScalars("text", "a", "b");
    }

    @Test
    public void testAscii() throws Throwable
    {
        checkScalars("ascii", "a", "b");
    }

    @Test
    public void testBoolean() throws Throwable
    {
        checkScalars("boolean", true, false);
    }

    @Test
    public void testFrozenTuple() throws Throwable
    {
        checkScalars("frozen<tuple<int, text>>", tuple(1, "a"), tuple(2, ""));
    }

    @Test
    public void testFrozenUDT() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (i int, t text)");
        checkScalars("frozen<" + udt + '>', userType("i", 1, "t", "a"), userType("i", 2, "t", ""));
    }

    /**
     * Checks empty values in regular and static columns and in the clustering key.
     */
    private void checkScalars(String type, Object a, Object b) throws Throwable
    {
        String schema = String.format("CREATE TABLE %%s (pk int, c %s, v %s, s %s static, s2 int static, x int, " +
                                      "PRIMARY KEY (pk, c))", type, type, type);
        String indexed = createTable(schema);
        for (String column : new String[]{ "c", "v", "s" })
            createIndex(String.format("CREATE INDEX ON %s.%s(%s) USING 'sai'", KEYSPACE, indexed, column));
        String filtered = createTable(schema);

        for (String table : new String[]{ indexed, filtered })
            writeScalarScenarios(table, a, b);
        waitForExpiry();
        for (String table : new String[]{ indexed, filtered })
            writeScalarScenariosAfterExpiry(table, a);

        List<String> failures = new ArrayList<>();
        String[] restrictions = { "v = ?", "s = ?", "c = ?" };
        checkQueries("memtable", indexed, filtered, restrictions, a, b, failures);
        flush(KEYSPACE, indexed, filtered);
        checkQueries("sstable", indexed, filtered, restrictions, a, b, failures);
        assertTrue(String.format("%d failures for %s:%n%s", failures.size(), type, String.join("\n", failures)),
                   failures.isEmpty());
    }

    private void writeScalarScenarios(String table, Object a, Object b)
    {
        Object c = a; // Keep the clustering key fixed while updating v.

        // Replace a non-empty value with the empty value.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (1, ?, ?)", c, a);
        write(table, "UPDATE %s SET v = ? WHERE pk = 1 AND c = ?", EMPTY, c);
        // Set v to empty on a row where only x was set.
        write(table, "INSERT INTO %s (pk, c, x) VALUES (2, ?, 0)", c);
        write(table, "UPDATE %s SET v = ? WHERE pk = 2 AND c = ?", EMPTY, c);
        // Rewrite empty v after a column deletion.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (3, ?, ?)", c, EMPTY);
        write(table, "DELETE v FROM %s WHERE pk = 3 AND c = ?", c);
        write(table, "UPDATE %s SET v = ? WHERE pk = 3 AND c = ?", EMPTY, c);
        // Reinsert the row with empty v after a row deletion.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (4, ?, ?)", c, EMPTY);
        write(table, "DELETE FROM %s WHERE pk = 4 AND c = ?", c);
        write(table, "INSERT INTO %s (pk, c, v) VALUES (4, ?, ?)", c, EMPTY);
        // Replace empty v with a non-empty value.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (5, ?, ?)", c, EMPTY);
        write(table, "UPDATE %s SET v = ? WHERE pk = 5 AND c = ?", a, c);
        // Delete an empty regular column value.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (6, ?, ?)", c, EMPTY);
        write(table, "DELETE v FROM %s WHERE pk = 6 AND c = ?", c);
        // Write two different non-empty values before setting v to empty.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (7, ?, ?)", c, a);
        write(table, "UPDATE %s SET v = ? WHERE pk = 7 AND c = ?", b, c);
        write(table, "UPDATE %s SET v = ? WHERE pk = 7 AND c = ?", EMPTY, c);
        // The empty value expires before writeScalarScenariosAfterExpiry rewrites it.
        write(table, "INSERT INTO %s (pk, c, v) VALUES (8, ?, ?) USING TTL 1", c, EMPTY);
        // Only v expires. The row survives because x is still live.
        write(table, "INSERT INTO %s (pk, c, v, x) VALUES (9, ?, ?, 0)", c, a);
        write(table, "UPDATE %s USING TTL 1 SET v = ? WHERE pk = 9 AND c = ?", EMPTY, c);

        // Repeat the update cases on the static row.
        write(table, "INSERT INTO %s (pk, s) VALUES (11, ?)", a);
        write(table, "UPDATE %s SET s = ? WHERE pk = 11", EMPTY);
        // Writing s2 first makes the write to s an update of an existing static row.
        write(table, "INSERT INTO %s (pk, s2) VALUES (12, 0)");
        write(table, "UPDATE %s SET s = ? WHERE pk = 12", EMPTY);
        write(table, "INSERT INTO %s (pk, s) VALUES (13, ?)", EMPTY);
        write(table, "DELETE s FROM %s WHERE pk = 13");
        write(table, "UPDATE %s SET s = ? WHERE pk = 13", EMPTY);
        write(table, "INSERT INTO %s (pk, s) VALUES (14, ?)", EMPTY);
        write(table, "DELETE FROM %s WHERE pk = 14");
        write(table, "INSERT INTO %s (pk, s) VALUES (14, ?)", EMPTY);
        write(table, "INSERT INTO %s (pk, s) VALUES (15, ?)", EMPTY);
        write(table, "UPDATE %s SET s = ? WHERE pk = 15", a);
        write(table, "INSERT INTO %s (pk, s) VALUES (16, ?)", EMPTY);
        write(table, "DELETE s FROM %s WHERE pk = 16");
        write(table, "INSERT INTO %s (pk, s, s2) VALUES (17, ?, 0)", a);
        write(table, "UPDATE %s USING TTL 1 SET s = ? WHERE pk = 17", EMPTY);

        // Reinsert a deleted row with the same empty clustering key.
        write(table, "INSERT INTO %s (pk, c, x) VALUES (21, ?, 0)", EMPTY);
        write(table, "DELETE FROM %s WHERE pk = 21 AND c = ?", EMPTY);
        write(table, "INSERT INTO %s (pk, c, x) VALUES (21, ?, 0)", EMPTY);
        // Update only x on a row with an empty clustering key.
        write(table, "INSERT INTO %s (pk, c, x) VALUES (22, ?, 0)", EMPTY);
        write(table, "UPDATE %s SET x = 1 WHERE pk = 22 AND c = ?", EMPTY);
        // Delete a row with an empty clustering key.
        write(table, "INSERT INTO %s (pk, c, x) VALUES (23, ?, 0)", EMPTY);
        write(table, "DELETE FROM %s WHERE pk = 23 AND c = ?", EMPTY);
        // Let the row with the empty clustering key expire.
        write(table, "INSERT INTO %s (pk, c, x) VALUES (24, ?, 0) USING TTL 1", EMPTY);
    }

    /**
     * Rewrites the expired regular column and reinserts the expired row with an empty clustering key.
     */
    private void writeScalarScenariosAfterExpiry(String table, Object a)
    {
        write(table, "UPDATE %s SET v = ? WHERE pk = 8 AND c = ?", EMPTY, a);
        write(table, "INSERT INTO %s (pk, c, x) VALUES (24, ?, 0)", EMPTY);
    }

    @Test
    public void testCollections() throws Throwable
    {
        String schema = "CREATE TABLE %s (pk int PRIMARY KEY, l list<text>, st set<text>, mk map<text, text>, " +
                        "mv map<text, text>, x int)";
        String indexed = createTable(schema);
        for (String target : new String[]{ "l", "st", "KEYS(mk)", "VALUES(mv)" })
            createIndex(String.format("CREATE INDEX ON %s.%s(%s) USING 'sai'", KEYSPACE, indexed, target));
        String filtered = createTable(schema);

        for (String table : new String[]{ indexed, filtered })
        {
            // Whole-collection replacements cover both 'a' to '' and '' to 'a'.
            write(table, "INSERT INTO %s (pk, l, st, mk, mv) VALUES (1, ['a'], {'a'}, {'a': 'x'}, {'k': 'a'})");
            write(table, "UPDATE %s SET l = [''], st = {''}, mk = {'': 'x'}, mv = {'k': ''} WHERE pk = 1");
            write(table, "INSERT INTO %s (pk, l, st, mk, mv) VALUES (2, [''], {''}, {'': 'x'}, {'k': ''})");
            write(table, "UPDATE %s SET l = ['a'], st = {'a'}, mk = {'a': 'x'}, mv = {'k': 'a'} WHERE pk = 2");
            // Add '' to an existing collection and to a row with no collection.
            write(table, "INSERT INTO %s (pk, l, st, mk, mv) VALUES (3, ['a'], {'a'}, {'a': 'x'}, {'k': 'a'})");
            write(table, "UPDATE %s SET l = l + [''], st = st + {''}, mk[''] = 'x', mv['k2'] = '' WHERE pk = 3");
            write(table, "INSERT INTO %s (pk, x) VALUES (4, 0)");
            write(table, "UPDATE %s SET l = l + [''], st = st + {''}, mk[''] = 'x', mv['k'] = '' WHERE pk = 4");
            // Change individual list and map entries from 'a' to '' and vice versa.
            write(table, "INSERT INTO %s (pk, l, mv) VALUES (5, ['a', 'b'], {'k': 'a'})");
            write(table, "UPDATE %s SET l[0] = '', mv['k'] = '' WHERE pk = 5");
            write(table, "INSERT INTO %s (pk, l, mv) VALUES (6, ['', 'b'], {'k': ''})");
            write(table, "UPDATE %s SET l[0] = 'a', mv['k'] = 'a' WHERE pk = 6");
            // Remove '' while keeping the other elements.
            write(table, "INSERT INTO %s (pk, l, st, mk, mv) VALUES (7, ['', 'a'], {'', 'a'}, {'': 'x', 'a': 'x'}, {'k': '', 'k2': 'a'})");
            write(table, "UPDATE %s SET l = l - [''], st = st - {''}, mk = mk - {''}, mv = mv - {'k'} WHERE pk = 7");
            // Only the added entries expire.
            write(table, "INSERT INTO %s (pk, l, st, mk, mv) VALUES (8, ['a'], {'a'}, {'a': 'x'}, {'k': 'a'})");
            write(table, "UPDATE %s USING TTL 1 SET l = l + [''], st = st + {''}, mk[''] = 'x', mv['k2'] = '' WHERE pk = 8");
        }
        waitForExpiry();
        // Add '' again after the first entries expire.
        for (String table : new String[]{ indexed, filtered })
            write(table, "UPDATE %s SET l = l + [''], st = st + {''}, mk[''] = 'x', mv['k3'] = '' WHERE pk = 8");

        List<String> failures = new ArrayList<>();
        String[] restrictions = { "l CONTAINS ?", "st CONTAINS ?", "st NOT CONTAINS ?", "mk CONTAINS KEY ?",
                                  "mv CONTAINS ?" };
        checkQueries("memtable", indexed, filtered, restrictions, "", "a", failures);
        flush(KEYSPACE, indexed, filtered);
        checkQueries("sstable", indexed, filtered, restrictions, "", "a", failures);
        assertTrue(String.format("%d failures:%n%s", failures.size(), String.join("\n", failures)), failures.isEmpty());
    }

    private static void waitForExpiry() throws InterruptedException
    {
        Thread.sleep(2100);
    }

    private void write(String table, String statement, Object... values)
    {
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + table), values);
    }

    /**
     * Compares indexed and filtered results for the empty value and both supplied values.
     */
    private void checkQueries(String source, String indexed, String filtered, String[] restrictions, Object a, Object b,
                              List<String> failures)
    {
        for (String restriction : restrictions)
        {
            for (Object value : new Object[]{ EMPTY, a, b })
            {
                String expected = select(filtered, restriction, value);
                String actual = select(indexed, restriction, value);
                if (!expected.equals(actual))
                    failures.add(String.format("[%s] WHERE %s with %s: expected %s but got %s",
                                               source, restriction, describe(value), expected, actual));
            }
        }
    }

    private String select(String table, String where, Object value)
    {
        String query = String.format("SELECT * FROM %s.%s WHERE %s ALLOW FILTERING", KEYSPACE, table, where);
        UntypedResultSet rows = executeFormattedQuery(query, value);
        List<String> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("pk") + ":" + (row.has("c") ? ByteBufferUtil.bytesToHex(row.getBytes("c")) : "-"));
        keys.sort(String::compareTo);
        return keys.toString();
    }

    private static String describe(Object value)
    {
        return value == EMPTY ? "<empty>" : String.valueOf(value);
    }
}
