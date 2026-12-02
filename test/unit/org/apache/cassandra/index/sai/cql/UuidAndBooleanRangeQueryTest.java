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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.utils.TimeUUID;

import static org.junit.Assert.assertEquals;

/**
 * Tests range ({@code <}, {@code <=}, {@code >}, {@code >=}) queries on {@code uuid} and {@code boolean} columns
 * with an SAI index, across the memtable-only / flushed / compacted matrix. The order is the CQL order of the
 * types: {@link UUIDType} sorts by version first, then by timestamp for time-based UUIDs, and {@code false} sorts
 * before {@code true}.
 */
public class UuidAndBooleanRangeQueryTest extends SAITester.Versioned
{
    /** The seed of the randomized tests, which can be fixed with the {@link CassandraRelevantProperties#TEST_RANDOM_SEED} property. */
    private static final long SEED = CassandraRelevantProperties.TEST_RANDOM_SEED.getLong(System.nanoTime());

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
     * An empty boolean value sorts before false, for the index as for the filtering of the values.
     */
    @Test
    public void testEmptyBooleanValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, b boolean)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b) VALUES (?, ?)", 1, false);
        execute("INSERT INTO %s (pk, b) VALUES (?, ?)", 2, true);
        execute("INSERT INTO %s (pk, b) VALUES (3, blobAsBoolean(0x))");

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(3), keys(execute("SELECT pk FROM %s WHERE b < false")));
            assertEquals(List.of(1, 3), keys(execute("SELECT pk FROM %s WHERE b < true")));
            assertEquals(List.of(1, 2, 3), keys(execute("SELECT pk FROM %s WHERE b <= true")));
            assertEquals(List.of(1, 2), keys(execute("SELECT pk FROM %s WHERE b >= false")));
            assertEquals(List.of(2), keys(execute("SELECT pk FROM %s WHERE b > false")));
            assertEquals(List.of(2, 3), keys(execute("SELECT pk FROM %s WHERE b != false")));
            assertEquals(List.of(1, 3), keys(execute("SELECT pk FROM %s WHERE b != true")));
            assertEquals(List.of(3), keys(execute("SELECT pk FROM %s WHERE b NOT IN (true, false)")));
        });
    }

    /**
     * A boolean is true for any non-zero byte: the index finds the non-canonical true values as the filtering does.
     */
    @Test
    public void testNonCanonicalBooleanValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, b boolean)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b) VALUES (?, ?)", 1, false);
        execute("INSERT INTO %s (pk, b) VALUES (?, ?)", 2, true);
        execute("INSERT INTO %s (pk, b) VALUES (3, blobAsBoolean(0x02))");
        execute("INSERT INTO %s (pk, b) VALUES (4, blobAsBoolean(0xff))");

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b = true")));
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b = false")));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b <= true")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b >= true")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b > false")));
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b < true")));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b > true")));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b >= false AND b <= true")));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b >= false")));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b < false")));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b > false AND b < true")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b >= true AND b <= true")));
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b != true")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b != false")));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b NOT IN (true, false)")));
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b NOT IN (true)")));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b IN (true, false)")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b = blobAsBoolean(0xff)")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b >= blobAsBoolean(0x02)")));
            assertEquals(List.of(2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b IN (blobAsBoolean(0x02))")));
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b < blobAsBoolean(0x02)")));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b > blobAsBoolean(0x02)")));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE b <= blobAsBoolean(0x02)")));
        });
    }

    /** Non-canonical true query values on a DESC clustering column find the stored true values, whatever their bytes. */
    @Test
    public void testNonCanonicalBooleanClusteringValues() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, b boolean, v int, PRIMARY KEY (pk, b)) WITH CLUSTERING ORDER BY (b DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, b, v) VALUES (?, ?, ?)", 1, false, 1);
        execute("INSERT INTO %s (pk, b, v) VALUES (?, ?, ?)", 1, true, 2);
        execute("INSERT INTO %s (pk, b, v) VALUES (2, blobAsBoolean(0x05), 3)");

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(2, 3), values(execute("SELECT v FROM %s WHERE b = blobAsBoolean(0x05)")));
            assertEquals(List.of(2, 3), values(execute("SELECT v FROM %s WHERE b >= blobAsBoolean(0x05)")));
            assertEquals(List.of(1), values(execute("SELECT v FROM %s WHERE b < blobAsBoolean(0x05)")));
            assertEquals(List.of(1, 2, 3), values(execute("SELECT v FROM %s WHERE b <= blobAsBoolean(0x02)")));
            assertEquals(List.of(), values(execute("SELECT v FROM %s WHERE b > blobAsBoolean(0x02)")));
        });
    }

    /** b > true, and the upper half of b != true, read none of the true values, whatever their bytes. */
    @Test
    public void testNoTrueValueAboveTrue() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, b boolean)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, b) VALUES (?, ?)", 1, false);
        execute("INSERT INTO %s (pk, b) VALUES (2, blobAsBoolean(0x02))");
        execute("INSERT INTO %s (pk, b) VALUES (3, blobAsBoolean(0xff))");

        runThenFlushThenCompact(() -> {
            long keysFetched = keysFetched();
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE b > true" + INDEX_ONLY)));
            assertEquals(keysFetched, keysFetched());
            assertEquals(List.of(1), keys(execute("SELECT pk FROM %s WHERE b != true" + INDEX_ONLY)));
            assertEquals(keysFetched + 1, keysFetched());
        });
    }

    /** CONTAINS and CONTAINS KEY of any true value find the stored true elements and keys, whatever their bytes. */
    @Test
    public void testNonCanonicalBooleanElements() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, l list<boolean>, k map<boolean, int>, v map<int, boolean>)");
        createIndex("CREATE CUSTOM INDEX ON %s(l) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(k)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(VALUES(v)) USING 'StorageAttachedIndex'");

        execute("INSERT INTO %s (pk, l, k, v) VALUES (1, [blobAsBoolean(0x05)], {blobAsBoolean(0x05): 1}, {1: blobAsBoolean(0x05)})");
        execute("INSERT INTO %s (pk, l, k, v) VALUES (2, [true], {true: 1}, {1: true})");
        execute("INSERT INTO %s (pk, l, k, v) VALUES (3, [false], {false: 1}, {1: false})");

        runThenFlushThenCompact(() -> {
            for (String value : new String[]{ "true", "blobAsBoolean(0x05)", "blobAsBoolean(0xff)" })
            {
                assertEquals(value, List.of(1, 2), keys(execute("SELECT pk FROM %s WHERE l CONTAINS " + value)));
                assertEquals(value, List.of(1, 2), keys(execute("SELECT pk FROM %s WHERE k CONTAINS KEY " + value)));
                assertEquals(value, List.of(1, 2), keys(execute("SELECT pk FROM %s WHERE v CONTAINS " + value)));
            }
            assertEquals(List.of(3), keys(execute("SELECT pk FROM %s WHERE l CONTAINS false")));
            assertEquals(List.of(3), keys(execute("SELECT pk FROM %s WHERE l NOT CONTAINS true")));
        });
    }

    // the optimizer could read the rows instead of the index
    private static final String INDEX_ONLY = " WITH optimizer_options = {'query_optimization_level': 0}";

    private long keysFetched()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)
                                        .totalKeysFetched.getCount();
    }

    @Test
    public void testRangeWithExclusionsBoolean() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v boolean)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 1, true);
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 2, false);
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", 3, true);

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(1, 3), keys(execute("SELECT pk FROM %s WHERE v >= false AND v != false")));
            assertEquals(List.of(2), keys(execute("SELECT pk FROM %s WHERE v <= true AND v != true")));
        });
    }

    /**
     * The terms of a DESC clustering column: the raw bytes for a boolean, the reversed order for a uuid.
     */
    @Test
    public void testReversedClusteringColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, b boolean, v int, PRIMARY KEY (pk, b)) WITH CLUSTERING ORDER BY (b DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, b, v) VALUES (?, ?, ?)", 1, false, 1);
        execute("INSERT INTO %s (pk, b, v) VALUES (?, ?, ?)", 1, true, 2);
        execute("INSERT INTO %s (pk, b, v) VALUES (?, ?, ?)", 2, true, 3);
        execute("INSERT INTO %s (pk, b, v) VALUES (2, blobAsBoolean(0x), 4)");

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(2, 3), values(execute("SELECT v FROM %s WHERE b > false")));
            assertEquals(List.of(1, 4), values(execute("SELECT v FROM %s WHERE b < true")));
            assertEquals(List.of(1, 2, 3), values(execute("SELECT v FROM %s WHERE b >= false AND b <= true")));
            assertEquals(List.of(1, 4), values(execute("SELECT v FROM %s WHERE b != true")));
            assertEquals(List.of(4), values(execute("SELECT v FROM %s WHERE b < false")));
            assertEquals(List.of(4), values(execute("SELECT v FROM %s WHERE b = blobAsBoolean(0x)")));
        });

        UUID u1 = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID u2 = UUID.fromString("00000000-0000-4000-8000-000000000002");
        UUID u3 = UUID.fromString("10000000-0000-4000-8000-000000000000");
        createTable("CREATE TABLE %s (pk int, u uuid, v int, PRIMARY KEY (pk, u)) WITH CLUSTERING ORDER BY (u DESC)");
        createIndex("CREATE CUSTOM INDEX ON %s(u) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, u, v) VALUES (?, ?, ?)", 1, u1, 1);
        execute("INSERT INTO %s (pk, u, v) VALUES (?, ?, ?)", 1, u2, 2);
        execute("INSERT INTO %s (pk, u, v) VALUES (?, ?, ?)", 2, u3, 3);

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(2, 3), values(execute("SELECT v FROM %s WHERE u > ?", u1)));
            assertEquals(List.of(1, 2), values(execute("SELECT v FROM %s WHERE u <= ?", u2)));
            assertEquals(List.of(2), values(execute("SELECT v FROM %s WHERE u > ? AND u < ?", u1, u3)));
            assertEquals(List.of(1, 3), values(execute("SELECT v FROM %s WHERE u != ?", u2)));
        });
    }

    @Test
    public void testFixedUuidRanges() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, u uuid)");
        createIndex("CREATE CUSTOM INDEX ON %s(u) USING 'StorageAttachedIndex'");

        UUID u1 = UUID.fromString("00000000-0000-4000-8000-000000000001");
        UUID u2 = UUID.fromString("00000000-0000-4000-8000-000000000002");
        UUID u3 = UUID.fromString("10000000-0000-4000-8000-000000000000");
        UUID u4 = UUID.fromString("ffffffff-ffff-4fff-bfff-ffffffffffff");
        execute("INSERT INTO %s (pk, u) VALUES (?, ?)", 1, u1);
        execute("INSERT INTO %s (pk, u) VALUES (?, ?)", 2, u2);
        execute("INSERT INTO %s (pk, u) VALUES (?, ?)", 3, u3);
        execute("INSERT INTO %s (pk, u) VALUES (?, ?)", 4, u4);

        runThenFlushThenCompact(() -> {
            assertEquals(List.of(2, 3), keys(execute("SELECT pk FROM %s WHERE u > ? AND u < ?", u1, u4)));
            assertEquals(List.of(1, 2, 3, 4), keys(execute("SELECT pk FROM %s WHERE u >= ? AND u <= ?", u1, u4)));
            assertEquals(List.of(3, 4), keys(execute("SELECT pk FROM %s WHERE u > ?", u2)));
            assertEquals(List.of(1, 2), keys(execute("SELECT pk FROM %s WHERE u <= ?", u2)));
            assertEquals(List.of(), keys(execute("SELECT pk FROM %s WHERE u > ?", u4)));
        });
    }

    @Test
    public void testUuidInequalities() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, u uuid)");
        createIndex("CREATE CUSTOM INDEX ON %s(u) USING 'StorageAttachedIndex'");
        // a time-based (version 1) uuid, then random (version 4) ones
        UUID[] uuids = new UUID[4];
        for (int i = 0; i < uuids.length; i++)
        {
            uuids[i] = UUID.fromString(String.format("%08x-0000-%d000-8000-000000000000", i + 1, i == 0 ? 1 : 4));
            execute("INSERT INTO %s (pk, u) VALUES (?, ?)", i + 1, uuids[i]);
        }

        runThenFlushThenCompact(() -> {
            assertSelected(List.of(1, 3, 4), "u != " + uuids[1]);
            assertSelected(List.of(1, 2, 3, 4), "u != " + UUID.fromString("00000009-0000-4000-8000-000000000000"));
            assertSelected(List.of(2, 3), "u NOT IN (" + uuids[0] + ", " + uuids[3] + ')');
        });
    }

    /**
     * A uuid range and {@code !=} on the same column are a single expression of the index, the range with the
     * excluded values, with the same results as without the index.
     */
    @Test
    public void testRangeWithExclusionsUuid() throws Throwable
    {
        UUID[] uuids = new UUID[6];
        for (int i = 0; i < uuids.length; i++)
            uuids[i] = UUID.fromString(String.format("%08x-0000-4000-8000-000000000000", i + 1));

        String raw = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v uuid)");
        for (int pk = 1; pk <= uuids.length; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, uuids[pk - 1]);

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v uuid)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int pk = 1; pk <= uuids.length; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, uuids[pk - 1]);

        runThenFlushThenCompact(() -> {
            assertSelected(List.of(3, 5, 6), "v > " + uuids[1] + " AND v != " + uuids[3]);
            assertSelected(List.of(2, 5), "v >= " + uuids[1] + " AND v < " + uuids[5] + " AND v NOT IN (" + uuids[2] + ", " + uuids[3] + ')');
            assertRawRows(List.of(3, 5, 6), raw, "v > " + uuids[1] + " AND v != " + uuids[3]);
            assertRawRows(List.of(2, 5), raw, "v >= " + uuids[1] + " AND v < " + uuids[5] + " AND v NOT IN (" + uuids[2] + ", " + uuids[3] + ')');
        });
    }

    @Test
    public void testRandomizedUuidRanges()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, u uuid)");
        createIndex("CREATE CUSTOM INDEX ON %s(u) USING 'StorageAttachedIndex'");

        Map<Integer, UUID> rows = new HashMap<>();

        // memtable-only
        insertRandomRows(rows, 0, 1000);
        verifyRandomizedRanges(rows);

        // flushed sstable + memtable
        flush();
        insertRandomRows(rows, 1000, 2000);
        verifyRandomizedRanges(rows);

        // two sstables
        flush();
        verifyRandomizedRanges(rows);

        // compacted
        compact();
        verifyRandomizedRanges(rows);
    }

    private void insertRandomRows(Map<Integer, UUID> rows, int from, int to)
    {
        for (int pk = from; pk < to; pk++)
        {
            UUID value = randomUuid();
            rows.put(pk, value);
            execute("INSERT INTO %s (pk, u) VALUES (?, ?)", pk, value);
        }
    }

    private void verifyRandomizedRanges(Map<Integer, UUID> rows)
    {
        List<UUID> values = new ArrayList<>(rows.values());
        for (int i = 0; i < 50; i++)
        {
            UUID lower = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomUuid();
            UUID upper = random.nextBoolean() ? values.get(random.nextInt(values.size())) : randomUuid();
            // ordered bounds: the ranges with a lower bound above the upper one are not specific to these types
            if (UUIDType.instance.compare(UUIDType.instance.decompose(lower), UUIDType.instance.decompose(upper)) > 0)
            {
                UUID swap = lower;
                lower = upper;
                upper = swap;
            }
            // equal bounds are both inclusive: otherwise the range is empty, as with unordered bounds
            boolean equalBounds = lower.equals(upper);
            String lowerOp = equalBounds || random.nextBoolean() ? ">=" : ">";
            String upperOp = equalBounds || random.nextBoolean() ? "<=" : "<";
            int kind = random.nextInt(3);

            List<Integer> expected = new ArrayList<>();
            for (Map.Entry<Integer, UUID> entry : rows.entrySet())
            {
                UUID value = entry.getValue();
                boolean matches = (kind == 2 || satisfies(value, lowerOp, lower))
                                  && (kind == 1 || satisfies(value, upperOp, upper));
                if (matches)
                    expected.add(entry.getKey());
            }

            UntypedResultSet result;
            String query;
            if (kind == 0)
                result = execute(query = "SELECT pk FROM %s WHERE u " + lowerOp + " ? AND u " + upperOp + " ?", lower, upper);
            else if (kind == 1)
                result = execute(query = "SELECT pk FROM %s WHERE u " + lowerOp + " ?", lower);
            else
                result = execute(query = "SELECT pk FROM %s WHERE u " + upperOp + " ?", upper);

            expected.sort(Integer::compareTo);
            assertEquals("Seed: " + SEED + ", query: " + query + ", lower: " + lower + ", upper: " + upper, expected, keys(result));
        }
    }

    /**
     * Range check in the CQL order of {@link UUIDType}.
     */
    private static boolean satisfies(UUID value, String operator, UUID bound)
    {
        int cmp = UUIDType.instance.compare(UUIDType.instance.decompose(value), UUIDType.instance.decompose(bound));
        switch (operator)
        {
            case ">": return cmp > 0;
            case ">=": return cmp >= 0;
            case "<": return cmp < 0;
            case "<=": return cmp <= 0;
            default: throw new AssertionError(operator);
        }
    }

    /**
     * Returns a random time-based (version 1) or random (version 4) UUID, so that the version-first order of
     * {@link UUIDType} is exercised.
     */
    private UUID randomUuid()
    {
        if (random.nextBoolean())
            return TimeUUID.Generator.atUnixMillis(random.nextInt(1_000_000), random.nextInt(10)).asUUID();
        return new UUID(random.nextLong() & 0xffffffffffff0fffL | 0x0000000000004000L,
                        random.nextLong() & 0x3fffffffffffffffL | 0x8000000000000000L);
    }

    private void assertRawRows(List<Integer> expected, String table, String where)
    {
        String query = "SELECT pk FROM " + KEYSPACE + '.' + table + " WHERE " + where + " ALLOW FILTERING";
        assertEquals(query, expected, keys(executeFormattedQuery(query)));
    }

    /**
     * Asserts the keys of the rows selected by the given restrictions, also paging the results with small pages.
     */
    private void assertSelected(List<Integer> expected, String where)
    {
        String query = "SELECT pk FROM %s WHERE " + where;
        assertEquals(where, expected, keys(execute(query)));
        for (int pageSize = 1; pageSize <= 2; pageSize++)
        {
            List<Integer> keys = new ArrayList<>();
            for (com.datastax.driver.core.Row row : executeNetWithPaging(query, pageSize))
                keys.add(row.getInt("pk"));
            keys.sort(Integer::compareTo);
            assertEquals(where + ", page size " + pageSize, expected, keys);
        }
    }

    private static List<Integer> values(UntypedResultSet result)
    {
        List<Integer> values = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            values.add(row.getInt("v"));
        values.sort(Integer::compareTo);
        return values;
    }

    private static List<Integer> keys(UntypedResultSet result)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            keys.add(row.getInt("pk"));
        keys.sort(Integer::compareTo);
        return keys;
    }
}
