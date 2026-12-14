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
import java.util.Collections;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertTrue;

/**
 * A write can reach the memtable after its TTL expires. Check that queries ignore the expired
 * cell and find a later write, even if it repeats the same value.
 */
public class ExpiredOnArrivalTest extends SAITester
{
    private static final String[] MEMTABLES = { "", "skiplist", "trie_stage1", "trie_stage2", "trie_stage3" };

    @Test
    public void testExpiredOnArrival() throws Throwable
    {
        List<String> failures = new ArrayList<>();
        for (String memtable : MEMTABLES)
        {
            String schema = "CREATE TABLE %s (pk int PRIMARY KEY, v text, n int, mv map<text, text>, x int)" +
                            (memtable.isEmpty() ? "" : " WITH memtable = '" + memtable + '\'');
            String indexed = createTable(schema);
            for (String target : new String[]{ "v", "n", "VALUES(mv)" })
                createIndex(String.format("CREATE INDEX ON %s.%s(%s) USING 'sai'", KEYSPACE, indexed, target));
            String filtered = createTable(schema);

            for (String table : new String[]{ indexed, filtered })
                writeScenarios(table);

            String source = memtable.isEmpty() ? "trie" : memtable;
            checkQueries(source + " memtable", indexed, filtered, failures);
            flush(KEYSPACE, indexed, filtered);
            checkQueries(source + " sstable", indexed, filtered, failures);
        }
        assertTrue(String.format("%d failures:%n%s", failures.size(), String.join("\n", failures)), failures.isEmpty());
    }

    private void writeScenarios(String table)
    {
        // Row 1 must match the same values once they are live again.
        writeExpired(table, 1, "v", "a");
        writeExpired(table, 1, "n", 5);
        write(table, "UPDATE %s SET v = 'a', n = 5 WHERE pk = 1");
        // Row 2 must match only the replacement values.
        writeExpired(table, 2, "v", "a");
        writeExpired(table, 2, "n", 5);
        write(table, "UPDATE %s SET v = 'b', n = 6 WHERE pk = 2");
        // Row 3 must match 'a' after rewriting the same map entry.
        writeExpired(table, 3, "mv", Collections.singletonMap("k1", "a"));
        write(table, "UPDATE %s SET mv['k1'] = 'a' WHERE pk = 3");
        // Row 4 must still match 'a' at k2 after the expired entry at k1 is replaced.
        writeExpired(table, 4, "mv", Collections.singletonMap("k1", "a"));
        write(table, "UPDATE %s SET mv['k2'] = 'a' WHERE pk = 4");
        write(table, "UPDATE %s SET mv['k1'] = 'x' WHERE pk = 4");
        // Row 5 has only expired cells and must never match.
        writeExpired(table, 5, "v", "a");
        writeExpired(table, 5, "n", 5);
        // Row 7 must match the empty string after a rewrite.
        writeExpired(table, 7, "v", "");
        write(table, "UPDATE %s SET v = '' WHERE pk = 7");
        // Row 8 repeats the empty-string case for a map entry.
        writeExpired(table, 8, "mv", Collections.singletonMap("k1", ""));
        write(table, "UPDATE %s SET mv['k1'] = '' WHERE pk = 8");
        // Row 6 is the control. None of its cells expire.
        write(table, "INSERT INTO %s (pk, v, n, mv) VALUES (6, 'a', 5, {'k1': 'a'})");
        write(table, "UPDATE %s SET v = 'a', n = 5, mv['k1'] = 'a' WHERE pk = 6");
    }

    /**
     * Writes a cell whose TTL expired 90 seconds ago.
     */
    private static void writeExpired(String table, int pk, String column, Object value)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
        long localDeletionTime = FBUtilities.nowInSeconds() - 100; // with the TTL of 10 s, expired 90 s ago
        new RowUpdateBuilder(cfs.metadata(), localDeletionTime, FBUtilities.timestampMicros() - 1000, 10, pk)
        .add(column, value)
        .build()
        .apply();
    }

    private void write(String table, String statement)
    {
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + table));
    }

    private void checkQueries(String source, String indexed, String filtered, List<String> failures)
    {
        for (String where : new String[]{ "v = 'a'", "v = 'b'", "v = ''", "n = 5", "n = 6", "n != 5", "n != 6", "n > 0",
                                          "mv CONTAINS 'a'", "mv CONTAINS 'x'", "mv CONTAINS ''",
                                          "mv NOT CONTAINS 'a'", "mv NOT CONTAINS 'x'", "mv NOT CONTAINS ''" })
        {
            String expected = select(filtered, where);
            String actual = select(indexed, where);
            if (!expected.equals(actual))
                failures.add(String.format("[%s] WHERE %s: expected %s but got %s", source, where, expected, actual));
        }
    }

    private String select(String table, String where)
    {
        String query = String.format("SELECT pk FROM %s.%s WHERE %s ALLOW FILTERING", KEYSPACE, table, where);
        UntypedResultSet rows = executeFormattedQuery(query);
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("pk"));
        keys.sort(Integer::compareTo);
        return keys.toString();
    }
}
