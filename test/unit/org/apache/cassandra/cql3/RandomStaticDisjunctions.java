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
package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.ResultSet;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Writes random data to a table with static columns, and compares random trees of AND and OR over its columns with a
 * model of the expected results.
 */
public class RandomStaticDisjunctions
{
    public static final String TABLE = "CREATE TABLE %s (pk int, ck int, s1 int static, s2 int static, v1 int, v2 int, c set<int>, PRIMARY KEY(pk, ck))";
    /** The index targets of the columns that the trees use. */
    public static final List<String> INDEX_TARGETS = List.of("s1", "s2", "v1", "v2", "ck", "values(c)");

    private static final String[] COLUMNS = { "s1", "s2", "v1", "v2", "ck", "c" };
    private static final int STATIC_COLUMNS = 2;
    private static final int PARTITIONS = 40;
    private static final int MAX_ROWS = 4;
    private static final int TTL_SECONDS = 1;

    public interface Writer
    {
        void execute(String query, Object... values) throws Throwable;
    }

    public interface Reader
    {
        ResultSet execute(String query, int pageSize) throws Throwable;
    }

    private final CQLTester.Randomization random;
    private final Writer writer;
    private final Reader reader;
    private long timestamp = 0;

    /** The static values of the partitions that have a static row. */
    private final Map<Integer, Integer[]> statics = new HashMap<>();
    /** The values of v1, v2, ck and c by clustering, by partition key. */
    private final Map<Integer, TreeMap<Integer, Integer[]>> rows = new HashMap<>();

    public RandomStaticDisjunctions(CQLTester.Randomization random, Writer writer, Reader reader)
    {
        this.random = random;
        this.writer = writer;
        this.reader = reader;
    }

    /**
     * Writes and deletes static rows, rows and partitions. Can be called many times, to overwrite what was there.
     * Returns once the data written with a TTL is expired.
     */
    public void write() throws Throwable
    {
        for (int pk = 0; pk < PARTITIONS; pk++)
        {
            TreeMap<Integer, Integer[]> partition = rows.computeIfAbsent(pk, k -> new TreeMap<>());

            if (oneIn(10))
            {
                writer.execute("DELETE FROM %s" + using(false) + " WHERE pk = ?", pk);
                statics.remove(pk);
                partition.clear();
            }

            if (oneIn(4))
            {
                writer.execute("DELETE s1, s2 FROM %s" + using(false) + " WHERE pk = ?", pk);
                statics.remove(pk);
            }
            else if (!oneIn(4))
            {
                boolean expires = oneIn(5);
                Integer[] values = { randomValue(), randomValue() };
                writer.execute("INSERT INTO %s (pk, s1, s2) VALUES (?, ?, ?)" + using(expires), pk, values[0], values[1]);
                if (expires)
                    statics.remove(pk);
                else
                    statics.put(pk, values);
            }

            int written = random.nextIntBetween(0, MAX_ROWS);
            for (int ck = 0; ck < written; ck++)
            {
                boolean expires = oneIn(5);
                Integer[] values = { randomValue(), randomValue(), ck, randomValue() };
                writer.execute("INSERT INTO %s (pk, ck, v1, v2, c) VALUES (?, ?, ?, ?, ?)" + using(expires),
                               pk, ck, values[0], values[1], Set.of(values[3]));
                if (expires)
                    partition.remove(ck);
                else
                    partition.put(ck, values);
            }

            int deleted = random.nextIntBetween(0, MAX_ROWS);
            if (oneIn(5))
            {
                writer.execute("DELETE FROM %s" + using(false) + " WHERE pk = ? AND ck = ?", pk, deleted);
                partition.remove(deleted);
            }
            if (oneIn(5))
            {
                writer.execute("DELETE FROM %s" + using(false) + " WHERE pk = ? AND ck >= ?", pk, deleted);
                partition.tailMap(deleted, true).clear();
            }
        }
        TimeUnit.SECONDS.sleep(TTL_SECONDS + 1);
    }

    /**
     * Runs random queries on the data and compares their results with the model.
     */
    public void check(int queries) throws Throwable
    {
        for (int i = 0; i < queries; i++)
        {
            Node tree = randomTree(0, random.nextBoolean());
            int perPartitionLimit = oneIn(3) ? random.nextIntBetween(1, MAX_ROWS) : Integer.MAX_VALUE;
            String query = "SELECT pk, ck FROM %s WHERE " + tree.toCql() +
                           (perPartitionLimit == Integer.MAX_VALUE ? "" : " PER PARTITION LIMIT " + perPartitionLimit) +
                           " ALLOW FILTERING";
            Set<List<Integer>> expected = expected(tree, perPartitionLimit);
            assertThat(keys(reader.execute(query, random.nextIntBetween(1, 20)))).as("query %s", query)
                                                                                .containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private Set<List<Integer>> expected(Node tree, int perPartitionLimit)
    {
        Set<List<Integer>> expected = new HashSet<>();
        rows.forEach((pk, partition) -> {
            Integer[] staticValues = statics.get(pk);
            if (partition.isEmpty() && staticValues != null && tree.isSatisfiedBy(staticValues, null))
                expected.add(Arrays.asList(pk, null));

            int matched = 0;
            for (Map.Entry<Integer, Integer[]> row : partition.entrySet())
            {
                if (matched < perPartitionLimit && tree.isSatisfiedBy(staticValues, row.getValue()))
                {
                    expected.add(Arrays.asList(pk, row.getKey()));
                    matched++;
                }
            }
        });
        return expected;
    }

    private static List<List<Integer>> keys(ResultSet result)
    {
        List<List<Integer>> keys = new ArrayList<>();
        for (com.datastax.driver.core.Row row : result)
            keys.add(Arrays.asList(row.getInt("pk"), row.isNull("ck") ? null : row.getInt("ck")));
        return keys;
    }

    private boolean oneIn(int n)
    {
        return random.nextIntBetween(1, n) == 1;
    }

    private int randomValue()
    {
        return random.nextIntBetween(0, 2);
    }

    /**
     * The timestamps are explicit because the ones generated have a precision of milliseconds, and a deletion wins over
     * a write with the same timestamp.
     */
    private String using(boolean expires)
    {
        return " USING TIMESTAMP " + ++timestamp + (expires ? " AND TTL " + TTL_SECONDS : "");
    }

    /**
     * Generates a tree whose levels alternate AND and OR. The leaves of an AND are on distinct columns, since CQL rejects
     * two equalities on the same column in a conjunction. The top level has no leaves on the clustering if it's an AND, as
     * reading a page that starts past the only clustering selected fails with the trie memtable if the query doesn't
     * select all the static columns.
     */
    private Node randomTree(int depth, boolean isDisjunction)
    {
        Node node = new Node();
        node.isDisjunction = isDisjunction;
        Set<Integer> leafColumns = new HashSet<>();
        int size = random.nextIntBetween(2, 3);
        for (int i = 0; i < size; i++)
        {
            if (depth < 2 && random.nextBoolean())
            {
                node.children.add(randomTree(depth + 1, !isDisjunction));
                continue;
            }

            Node leaf = new Node();
            leaf.column = random.nextIntBetween(0, COLUMNS.length - 1);
            leaf.value = randomValue();
            if (depth == 0 && !isDisjunction && COLUMNS[leaf.column].equals("ck"))
                leaf.column = 0;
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
                return COLUMNS[column] + (COLUMNS[column].equals("c") ? " CONTAINS " : " = ") + value;

            StringJoiner joiner = new StringJoiner(isDisjunction ? " OR " : " AND ", "(", ")");
            for (Node child : children)
                joiner.add(child.toCql());
            return joiner.toString();
        }

        /**
         * @param staticValues the static values, or {@code null} if the partition has no static row
         * @param rowValues the values of the row, or {@code null} for a partition with no rows
         */
        boolean isSatisfiedBy(Integer[] staticValues, Integer[] rowValues)
        {
            if (children.isEmpty())
                return column < STATIC_COLUMNS ? staticValues != null && staticValues[column] == value
                                               : rowValues != null && rowValues[column - STATIC_COLUMNS] == value;

            for (Node child : children)
                if (child.isSatisfiedBy(staticValues, rowValues) == isDisjunction)
                    return isDisjunction;
            return !isDisjunction;
        }
    }
}
