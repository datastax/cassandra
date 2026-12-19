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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import com.datastax.driver.core.Row;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Range queries on a {@code text} column with an SAI index with few posting lists open at a time, with randomized
 * ranges checked against the values.
 */
public class LiteralRangeFewOpenPostingListsQueryTest extends SAITester.Versioned
{
    /** The seed of the randomized tests, which can be fixed with the {@link CassandraRelevantProperties#TEST_RANDOM_SEED} property. */
    private static final long SEED = CassandraRelevantProperties.TEST_RANDOM_SEED.getLong(System.nanoTime());
    private static final String[] ALPHABET = { "a", "b", "ab", "abc", "z", "A", "B", "Ab", " ", "0", "é", "É", "ß", "日", "😀" };

    private static final int RANDOM_ROWS = 2000;
    private static final int RANDOM_QUERIES = 200;

    private final Random random = new Random(SEED);

    /** Reports the seed with any failure of a test, including unexpected exceptions, not only assertion messages. */
    @Rule
    public final TestRule reportSeed = (base, description) -> new Statement()
    {
        @Override
        public void evaluate() throws Throwable
        {
            try
            {
                base.evaluate();
            }
            catch (Throwable t)
            {
                t.addSuppressed(new RuntimeException("Random seed: -D" + CassandraRelevantProperties.TEST_RANDOM_SEED.getKey() + '=' + SEED));
                throw t;
            }
        }
    };

    /**
     * Above a number of terms in the range only some posting lists of a segment are open, and the query reads the
     * other lists when it goes past them: same results with nearly all the ranges above that number, and the first
     * range of each step over all the values.
     */
    @Test
    public void testRandomizedRangesWithFewOpenPostingLists()
    {
        int maxLazyPostingLists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(64 + random.nextInt(64));
        try
        {
            randomizedRanges();
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(maxLazyPostingLists);
        }
    }

    private void randomizedRanges()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        Map<Integer, String> rows = new HashMap<>();

        // more distinct values than the open posting lists, so that the range over all the values reads past them
        for (int pk = 0; pk < 128; pk++)
        {
            rows.put(pk, "d" + pk);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, "d" + pk);
        }

        // memtable-only
        insertRandomRows(rows, 128, RANDOM_ROWS / 2);
        verifyRandomizedRanges(rows);

        // flushed sstable + memtable
        flush();
        insertRandomRows(rows, RANDOM_ROWS / 2, RANDOM_ROWS);
        verifyRandomizedRanges(rows);

        // two sstables
        flush();
        verifyRandomizedRanges(rows);

        // compacted
        compact();
        verifyRandomizedRanges(rows);
    }

    private void insertRandomRows(Map<Integer, String> rows, int from, int to)
    {
        for (int pk = from; pk < to; pk++)
        {
            String value = randomString();
            rows.put(pk, value);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, value);
        }
    }

    private void verifyRandomizedRanges(Map<Integer, String> rows)
    {
        // all the values, more terms than the open posting lists
        verifyRange(rows, 1, ">=", "", "<=", "");
        List<String> values = new ArrayList<>(rows.values());
        for (int i = 0; i < RANDOM_QUERIES; i++)
        {
            // draw bounds both from the indexed values and from random strings
            String lower = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomString();
            String upper = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomString();
            // ordered bounds: the ranges with a lower bound above the upper one are not specific to these types
            if (ByteBufferUtil.compareUnsigned(UTF8Type.instance.decompose(lower), UTF8Type.instance.decompose(upper)) > 0)
            {
                String swap = lower;
                lower = upper;
                upper = swap;
            }
            // equal bounds are both inclusive: otherwise the range is empty, as with unordered bounds
            boolean equalBounds = lower.equals(upper);
            String lowerOp = equalBounds || random.nextBoolean() ? ">=" : ">";
            String upperOp = equalBounds || random.nextBoolean() ? "<=" : "<";
            verifyRange(rows, random.nextInt(3), lowerOp, lower, upperOp, upper);
        }
    }

    /** Checks a range with both bounds ({@code kind} 0), only the lower one (1) or only the upper one (2). */
    private void verifyRange(Map<Integer, String> rows, int kind, String lowerOp, String lower, String upperOp, String upper)
    {
        List<Integer> expected = new ArrayList<>();
        for (Map.Entry<Integer, String> entry : rows.entrySet())
        {
            ByteBuffer term = UTF8Type.instance.decompose(entry.getValue());
            boolean matches = (kind == 2 || satisfies(term, lowerOp, UTF8Type.instance.decompose(lower)))
                              && (kind == 1 || satisfies(term, upperOp, UTF8Type.instance.decompose(upper)));
            if (matches)
                expected.add(entry.getKey());
        }

        UntypedResultSet result;
        String query;
        if (kind == 0)
            result = execute(query = "SELECT pk FROM %s WHERE v " + lowerOp + " ? AND v " + upperOp + " ?", lower, upper);
        else if (kind == 1)
            result = execute(query = "SELECT pk FROM %s WHERE v " + lowerOp + " ?", lower);
        else
            result = execute(query = "SELECT pk FROM %s WHERE v " + upperOp + " ?", upper);

        expected.sort(Integer::compareTo);
        assertEquals("Seed: " + SEED + ", query: " + query + ", lower: " + lower + ", upper: " + upper, expected, keys(result));
    }

    /**
     * Range check with the same semantics as the index, i.e. on the unsigned bytes of the values.
     */
    private static boolean satisfies(ByteBuffer term, String operator, ByteBuffer bound)
    {
        int cmp = ByteBufferUtil.compareUnsigned(term, bound);
        switch (operator)
        {
            case ">": return cmp > 0;
            case ">=": return cmp >= 0;
            case "<": return cmp < 0;
            case "<=": return cmp <= 0;
            default: throw new AssertionError(operator);
        }
    }

    private String randomString()
    {
        int length = 1 + random.nextInt(6);
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < length; i++)
            sb.append(ALPHABET[random.nextInt(ALPHABET.length)]);
        return sb.toString();
    }

    private static List<Integer> keys(UntypedResultSet result)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("pk"));
        keys.sort(Integer::compareTo);
        return keys;
    }

    /**
     * Reads that start past the first row of a segment, with very few posting lists open: a partition, a token range
     * and the pages of a query, on a regular and a static column.
     */
    @Test
    public void testReadsFromKeysWithFewOpenPostingLists() throws Throwable
    {
        int maxLazyPostingLists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(4);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, s text static, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
            disableCompaction();
            for (int pk = 0; pk < 50; pk++)
            {
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, String.format("s%03d", pk % 20));
                for (int ck = 0; ck < 10; ck++)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, String.format("v%03d", (pk + ck) % 40));
            }

            beforeAndAfterFlush(() -> {
                Set<List<Integer>> all = new HashSet<>();
                for (int pk = 0; pk < 50; pk++)
                {
                    Set<List<Integer>> partition = new HashSet<>();
                    for (int ck = 0; ck < 10; ck++)
                        if ((pk + ck) % 40 >= 10)
                            partition.add(List.of(pk, ck));
                    all.addAll(partition);
                    assertEquals(partition, rows(execute("SELECT pk, ck FROM %s WHERE pk = ? AND v >= 'v010'", pk)));
                    Set<Integer> staticRows = new HashSet<>();
                    for (UntypedResultSet.Row row : execute("SELECT ck FROM %s WHERE pk = ? AND s >= 's005'", pk))
                        assertTrue(staticRows.add(row.getInt("ck")));
                    assertEquals(pk % 20 >= 5 ? 10 : 0, staticRows.size());
                }

                Set<List<Integer>> paged = new HashSet<>();
                for (Row row : executeNetWithPaging("SELECT pk, ck FROM %s WHERE v >= 'v010'", 7))
                    assertTrue(paged.add(List.of(row.getInt("pk"), row.getInt("ck"))));
                assertEquals(all, paged);

                long token = token(17);
                Set<List<Integer>> rangeRows = rows(execute("SELECT pk, ck FROM %s WHERE token(pk) > ? AND v >= 'v010'", token));
                Set<List<Integer>> expectedRangeRows = new HashSet<>();
                for (List<Integer> row : all)
                    if (token(row.get(0)) > token)
                        expectedRangeRows.add(row);
                assertEquals(expectedRangeRows, rangeRows);
            });
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(maxLazyPostingLists);
        }
    }

    private static Set<List<Integer>> rows(UntypedResultSet result)
    {
        Set<List<Integer>> rows = new HashSet<>();
        for (UntypedResultSet.Row row : result)
            assertTrue(rows.add(List.of(row.getInt("pk"), row.getInt("ck"))));
        return rows;
    }

    /**
     * An intersection with another index advances the range past the posting lists that are open, with very few
     * posting lists open.
     */
    @Test
    public void testIntersectionWithFewOpenPostingLists()
    {
        int maxLazyPostingLists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(4);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, n int)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
            disableCompaction();

            List<Integer> expected = new ArrayList<>();
            for (int pk = 0; pk < 2000; pk++)
            {
                boolean matches = pk % 97 == 0;
                execute("INSERT INTO %s (pk, v, n) VALUES (?, ?, ?)", pk, String.format("v%05d", pk), matches ? 1 : 0);
                if (matches && pk >= 100)
                    expected.add(pk);
                if (pk == 999)
                    flush();
            }
            flush();

            // the optimizer would not intersect with an unselective range
            String query = "SELECT pk FROM %s WHERE v >= 'v00100' AND n = 1 WITH optimizer_options = {'query_optimization_level': 0}";
            for (int i = 0; i < 2; i++)
            {
                assertEquals(expected, keys(execute(query)));
                List<Integer> limited = keys(execute(query.replace(" WITH", " LIMIT 5 WITH")));
                assertEquals(5, limited.size());
                assertEquals(5, new HashSet<>(limited).size());
                assertTrue(expected.containsAll(limited));
                compact();
            }
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(maxLazyPostingLists);
        }
    }

    /**
     * Token ranges whose reads go past the open posting lists, with very few posting lists open, return every row up to
     * their right token: inclusive and exclusive bounds, a wide partition at the right token, pages that cross the
     * end of the range, no right token and the largest token, and an SSTable of several segments.
     */
    @Test
    public void testTokenRangesWithFewOpenPostingLists() throws Throwable
    {
        int maxLazyPostingLists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(2);
        try
        {
            createTable("CREATE TABLE %s (pk blob, ck int, v text, PRIMARY KEY (pk, ck))");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            disableCompaction();
            List<ByteBuffer> keys = new ArrayList<>();
            for (int i = 0; i < 100; i++)
                keys.add(ByteBufferUtil.bytes("key" + i));
            keys.sort(Comparator.comparing(LiteralRangeFewOpenPostingListsQueryTest::token));
            ByteBuffer wide = keys.get(60);
            Map<List<Object>, Long> rows = new HashMap<>();
            for (int i = 0; i < keys.size(); i++)
            {
                ByteBuffer pk = keys.get(i);
                for (int ck = 0; ck < (pk.equals(wide) ? 50 : 3); ck++)
                {
                    String v = String.format("v%03d", (i * 7 + ck) % 50);
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, v);
                    rows.put(List.of(pk, ck), token(pk).getLongValue());
                }
            }

            beforeAndAfterFlush(() -> assertTokenRanges(keys, rows));

            // segments of 50 rows
            SegmentBuilder.updateLastValidSegmentRowId(49);
            compact();
            assertTokenRanges(keys, rows);
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(maxLazyPostingLists);
        }
    }

    // the optimizer would filter the rows of an unselective range instead of reading the index
    private static final String INDEX_ONLY = " WITH optimizer_options = {'query_optimization_level': 0}";

    private void assertTokenRanges(List<ByteBuffer> keys, Map<List<Object>, Long> rows) throws Throwable
    {
        long left = token(keys.get(0)).getLongValue();
        // the right token is the one of an ordinary partition and of the wide partition
        for (int right : new int[]{ 40, 60 })
        {
            long last = token(keys.get(right)).getLongValue();
            assertTokenRange(rows, "token(pk) >= ? AND token(pk) <= ?", left, true, last, true);
            assertTokenRange(rows, "token(pk) > ? AND token(pk) <= ?", left, false, last, true);
            assertTokenRange(rows, "token(pk) >= ? AND token(pk) < ?", left, true, last, false);

            Set<List<Object>> paged = new HashSet<>();
            String query = "SELECT pk, ck FROM %s WHERE token(pk) >= ? AND token(pk) <= ? AND v >= 'v000'" + INDEX_ONLY;
            for (Row row : executeNetWithPaging(query, 7, left, last))
                assertTrue(paged.add(List.of(row.getBytes("pk"), row.getInt("ck"))));
            assertEquals(expectedRows(rows, left, true, last, true), paged);
        }

        long middle = token(keys.get(55)).getLongValue();
        assertTokenRange(rows, "token(pk) > ? AND token(pk) <= ?", middle, false, Long.MAX_VALUE, true);
        Set<List<Object>> actual = new HashSet<>();
        for (UntypedResultSet.Row row : execute("SELECT pk, ck FROM %s WHERE token(pk) > ? AND v >= 'v000'" + INDEX_ONLY, middle))
            assertTrue(actual.add(List.of(row.getBytes("pk"), row.getInt("ck"))));
        assertEquals(expectedRows(rows, middle, false, Long.MAX_VALUE, true), actual);
    }

    private void assertTokenRange(Map<List<Object>, Long> rows,
                                  String restriction,
                                  long left,
                                  boolean leftInclusive,
                                  long right,
                                  boolean rightInclusive)
    {
        String query = "SELECT pk, ck FROM %s WHERE " + restriction + " AND v >= 'v000'" + INDEX_ONLY;
        UntypedResultSet result = execute(query, left, right);
        Set<List<Object>> actual = new HashSet<>();
        for (UntypedResultSet.Row row : result)
            assertTrue(restriction, actual.add(List.of(row.getBytes("pk"), row.getInt("ck"))));
        assertEquals(restriction, expectedRows(rows, left, leftInclusive, right, rightInclusive), actual);
    }

    private static Set<List<Object>> expectedRows(Map<List<Object>, Long> rows,
                                                  long left,
                                                  boolean leftInclusive,
                                                  long right,
                                                  boolean rightInclusive)
    {
        Set<List<Object>> expected = new HashSet<>();
        for (Map.Entry<List<Object>, Long> row : rows.entrySet())
        {
            long token = row.getValue();
            if ((leftInclusive ? token >= left : token > left) && (rightInclusive ? token <= right : token < right))
                expected.add(row.getKey());
        }
        return expected;
    }

    private static Token token(ByteBuffer key)
    {
        return DatabaseDescriptor.getPartitioner().getToken(key);
    }

    private static long token(int key)
    {
        return DatabaseDescriptor.getPartitioner().getToken(Int32Type.instance.decompose(key)).getLongValue();
    }
}
