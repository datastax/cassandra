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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/// Reads from a trie memtable give the same rows as reads from a skip-list memtable after the same random writes, in
/// the memtable and after a flush.
public class TrieMemtableReadEquivalenceTest extends CQLTester
{
    private static final int PARTITIONS = 64;
    private static final int OPERATIONS = 4000;

    @Test
    public void testProfiles() throws Throwable
    {
        String schema = "CREATE TABLE %s (user_id bigint PRIMARY KEY, name text, email text, attributes map<text, text>, " +
                        "tags set<text>, devices set<bigint>, last_seen bigint) WITH memtable = '%s'";
        String trie = createTable(String.format(schema, "%s", "trie"));
        String skipList = createTable(String.format(schema, "%s", "skiplist"));
        Random random = new Random(42);
        for (int i = 0; i < OPERATIONS; ++i)
        {
            String statement = profileWrite(random, i);
            executeFormattedQuery(String.format(statement, KEYSPACE + '.' + trie));
            executeFormattedQuery(String.format(statement, KEYSPACE + '.' + skipList));
        }
        assertSameProfiles(trie, skipList);
        flush(KEYSPACE, trie);
        flush(KEYSPACE, skipList);
        assertSameProfiles(trie, skipList);
    }

    @Test
    public void testCounters() throws Throwable
    {
        String schema = "CREATE TABLE %s (k int, c int, a counter, b counter, PRIMARY KEY (k, c)) WITH memtable = '%s'";
        String trie = createTable(String.format(schema, "%s", "trie"));
        String skipList = createTable(String.format(schema, "%s", "skiplist"));
        Random random = new Random(43);
        for (int i = 0; i < OPERATIONS / 4; ++i)
        {
            String statement = random.nextInt(20) == 0
                               ? String.format("DELETE FROM %%s WHERE k = %d AND c = %d", random.nextInt(PARTITIONS), random.nextInt(4))
                               : String.format("UPDATE %%s SET a = a + %d, b = b - 1 WHERE k = %d AND c = %d",
                                               random.nextInt(1000), random.nextInt(PARTITIONS), random.nextInt(4));
            executeFormattedQuery(String.format(statement, KEYSPACE + '.' + trie));
            executeFormattedQuery(String.format(statement, KEYSPACE + '.' + skipList));
        }
        assertSameRows(trie, skipList, "SELECT * FROM %s WHERE k = %d");
        flush(KEYSPACE, trie);
        flush(KEYSPACE, skipList);
        assertSameRows(trie, skipList, "SELECT * FROM %s WHERE k = %d");
    }

    private static String profileWrite(Random random, int i)
    {
        long pk = random.nextInt(PARTITIONS);
        // Unique timestamps, as ties between expiring cells depend on the time of the write, with some writes older than
        // earlier ones.
        long ts = 1000 + (long) (i - random.nextInt(50)) * OPERATIONS + i;
        String using = random.nextInt(10) == 0 ? " USING TTL 100000 AND TIMESTAMP " + ts : " USING TIMESTAMP " + ts;
        switch (random.nextInt(11))
        {
            case 0:
            case 1:
            case 2:
                return String.format("UPDATE %%s%s SET attributes['attr_%d'] = '%s', last_seen = %d WHERE user_id = %d",
                                     using, random.nextInt(48), value(random), i, pk);
            case 3:
            case 4:
                return String.format("UPDATE %%s%s SET tags = tags + {'tag_%d'} WHERE user_id = %d", using, random.nextInt(400), pk);
            case 5:
                return String.format("UPDATE %%s%s SET tags = tags - {'tag_%d'} WHERE user_id = %d", using, random.nextInt(400), pk);
            case 6:
                StringBuilder attributes = new StringBuilder("{");
                int first = random.nextInt(48);
                for (int j = 0; j < 12; ++j)
                    attributes.append(j == 0 ? "" : ", ").append("'attr_").append((first + j) % 48).append("': '").append(value(random)).append('\'');
                return String.format("UPDATE %%s%s SET attributes = %s} WHERE user_id = %d", using, attributes, pk);
            case 7:
                return String.format("UPDATE %%s%s SET devices = devices + {%d}, name = 'user %d', email = 'user.%d@example.com' WHERE user_id = %d",
                                     using, random.nextLong(), pk, pk, pk);
            case 8:
                return String.format("DELETE %s FROM %%s USING TIMESTAMP %d WHERE user_id = %d",
                                     random.nextBoolean() ? "attributes['attr_" + random.nextInt(48) + "']" : "devices", ts, pk);
            case 9:
                return String.format("INSERT INTO %%s (user_id) VALUES (%d)%s", pk, using);
            default:
                return String.format("INSERT INTO %%s (user_id, name, last_seen) VALUES (%d, '%s', %d)%s", pk, value(random), i, using);
        }
    }

    /// Values of 0 to 40 characters, which are stored in the trie cell or outside it.
    private static String value(Random random)
    {
        StringBuilder value = new StringBuilder();
        for (int length = random.nextInt(41); length > 0; --length)
            value.append((char) ('a' + random.nextInt(26)));
        return value.toString();
    }

    private void assertSameProfiles(String trie, String skipList) throws Throwable
    {
        assertSameRows(trie, skipList, "SELECT user_id, name, writetime(name), email, writetime(email), attributes, writetime(attributes), " +
                                       "tags, writetime(tags), devices, writetime(devices), last_seen, writetime(last_seen) " +
                                       "FROM %s WHERE user_id = %d");
        // The TTLs left can differ by a second between the two writes and a second between the two reads.
        String ttls = "SELECT ttl(name), ttl(email), ttl(attributes), ttl(tags), ttl(devices), ttl(last_seen) FROM %s WHERE user_id = %d";
        for (int pk = 0; pk < PARTITIONS; ++pk)
        {
            List<Integer> expected = ttls(executeFormattedQuery(String.format(ttls, KEYSPACE + '.' + skipList, pk)));
            List<Integer> actual = ttls(executeFormattedQuery(String.format(ttls, KEYSPACE + '.' + trie, pk)));
            assertEquals("Partition " + pk + ": " + expected + " vs " + actual, expected.size(), actual.size());
            for (int i = 0; i < expected.size(); ++i)
            {
                Integer e = expected.get(i), a = actual.get(i);
                assertTrue("Partition " + pk + ": " + expected + " vs " + actual, e == null ? a == null : a != null && Math.abs(e - a) <= 2);
            }
        }
    }

    /// The TTLs of all the cells of the given rows, with null for a cell without TTL.
    private static List<Integer> ttls(UntypedResultSet rows)
    {
        List<Integer> ttls = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
        {
            for (ColumnSpecification column : row.getColumns())
            {
                String name = column.name.toString();
                Object value = row.has(name) ? column.type.compose(row.getBytes(name)) : null;
                if (value instanceof List)
                    for (Object ttl : (List<?>) value)
                        ttls.add((Integer) ttl);
                else
                    ttls.add((Integer) value);
            }
        }
        return ttls;
    }

    private void assertSameRows(String trie, String skipList, String query) throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; ++pk)
        {
            UntypedResultSet expected = executeFormattedQuery(String.format(query, KEYSPACE + '.' + skipList, pk));
            UntypedResultSet actual = executeFormattedQuery(String.format(query, KEYSPACE + '.' + trie, pk));
            assertEquals("Partition " + pk, rowsToString(expected), rowsToString(actual));
        }
    }

    private static String rowsToString(UntypedResultSet rows)
    {
        StringBuilder builder = new StringBuilder();
        for (UntypedResultSet.Row row : rows)
        {
            for (var column : row.getColumns())
                builder.append(column.name).append('=').append(row.has(column.name.toString()) ? ByteBufferUtil.bytesToHex(row.getBytes(column.name.toString())) : null).append(' ');
            builder.append('\n');
        }
        return builder.toString();
    }
}
