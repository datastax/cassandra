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
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import com.google.common.collect.Maps;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tables with SSTables of an older version and of version GA and a memtable of either, with overwritten vectors and
 * values, vectors shared by several rows, and deletions across the versions: ANN queries, alone or with partition,
 * token range or index restrictions in both hybrid orders, by graph search and as the cost model decides, return
 * live matching rows sorted by score, nearly all of those an exact search returns, and ORDER BY queries on an indexed
 * column return the rows a sort of the rows matched by filtering a copy of the table without indexes puts first.
 */
@RunWith(Parameterized.class)
public class MixedVersionOrderingTest extends VectorTester
{
    private static final int DIMENSIONS = 4;
    private static final float[][] SHARED_VECTORS = { { 0.5f, 0.5f, 0.5f, 0.5f },
                                                      { 0.1f, 0.9f, 0.2f, 0.8f },
                                                      { 0.9f, 0.1f, 0.7f, 0.3f } };
    private static final String[] HYBRID_OPTIONS = {
        "",
        " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}",
        " WITH optimizer_options = {'hybrid_sort_order': 'sort_then_filter'}"
    };

    @Parameterized.Parameter
    public Version older;

    @Parameterized.Parameters(name = "older={0}")
    public static List<Version> parameters()
    {
        return List.of(Version.EC, Version.FB);
    }

    private String indexed;
    private String plain;
    private String keyColumns;
    private Map<String, long[]> recall;

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testWideRows()
    {
        testOrdering(true, false, List.of(older, Version.GA, older, Version.GA), 51);
        testOrdering(true, false, List.of(Version.GA, older, Version.GA, older), 52);
    }

    @Test
    public void testWideRowsWithRangeDeletions()
    {
        testOrdering(true, true, List.of(older, Version.GA, older, Version.GA), 53);
        testOrdering(true, true, List.of(Version.GA, older, Version.GA, older), 54);
    }

    @Test
    public void testSkinnyRows()
    {
        testOrdering(false, false, List.of(older, Version.GA, older, Version.GA), 61);
        testOrdering(false, false, List.of(Version.GA, older, Version.GA, older), 62);
    }

    /**
     * Writes random rows, vectors and deletions to a table with indexes on {@code f}, {@code n} and {@code vec},
     * created at the last provided version, and to a table without, once per provided version (written by flushes),
     * flushing each round but the last, then checks the ordered queries.
     */
    private void testOrdering(boolean wide, boolean rangeDeletions, List<Version> versions, long seed)
    {
        String vectorType = "vector<float, " + DIMENSIONS + '>';
        String columns = wide ? "(pk int, ck int, f int, n int, vec " + vectorType + ", PRIMARY KEY (pk, ck))"
                              : "(pk int PRIMARY KEY, f int, n int, vec " + vectorType + ')';
        plain = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        selectVersion(versions.get(versions.size() - 1));
        indexed = createTable("CREATE TABLE %s " + columns);
        disableCompaction();
        createIndex("CREATE INDEX ON %s(f) USING 'sai'");
        createIndex("CREATE INDEX ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX ON %s(vec) USING 'sai' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        waitForTableIndexesQueryable();
        keyColumns = wide ? "pk, ck" : "pk";
        String rowKey = wide ? "pk = ? AND ck = ?" : "pk = ?";
        String insert = "INSERT INTO %s (" + keyColumns + ", f, n, vec) VALUES (" +
                        (wide ? "?, ?" : "?") + ", ?, ?, ?)";

        logger.info("Writing versions {} with seed {}", versions, seed);
        Random random = new Random(seed);
        int partitions = wide ? 12 : 60;
        int rowsPerPartition = wide ? 6 : 1;
        for (int round = 0; round < versions.size(); round++)
        {
            selectVersion(versions.get(round));
            for (int pk = 0; pk < partitions; pk++)
            {
                if (random.nextInt(30) == 0)
                    both("DELETE FROM %s WHERE pk = ?", pk);
                if (rangeDeletions && random.nextInt(5) == 0)
                    both("DELETE FROM %s WHERE pk = ? AND ck >= ? AND ck < ?", pk, 2, 4);
                for (int ck = 0; ck < rowsPerPartition; ck++)
                {
                    Object[] key = wide ? new Object[]{ pk, ck } : new Object[]{ pk };
                    int action = random.nextInt(10);
                    if (action < 2)
                        both(insert, concat(key, random.nextInt(3), random.nextInt(50), vector(random)));
                    else if (action < 4)
                        both("UPDATE %s SET f = ?, n = ?, vec = ? WHERE " + rowKey,
                             concat(new Object[]{ random.nextInt(3), random.nextInt(50), vector(random) }, key));
                    else if (action == 4)
                        both("UPDATE %s SET vec = ? WHERE " + rowKey, concat(new Object[]{ vector(random) }, key));
                    else if (action == 5)
                        both("UPDATE %s SET f = ?, n = ? WHERE " + rowKey,
                             concat(new Object[]{ random.nextInt(3), random.nextInt(50) }, key));
                    else if (action == 6 && random.nextInt(2) == 0)
                        both("DELETE FROM %s WHERE " + rowKey, key);
                    else if (action == 7 && random.nextInt(2) == 0)
                        both("DELETE vec FROM %s WHERE " + rowKey, key);
                }
            }
            if (round < versions.size() - 1)
            {
                flush(KEYSPACE, indexed);
                flush(KEYSPACE, plain);
            }
        }

        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, indexed);
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(cfs.getLiveSSTables().stream().map(s -> group.descriptorFor(s).perSSTableComponents().version()))
        .containsExactlyInAnyOrderElementsOf(versions.subList(0, versions.size() - 1));
        assertThat(cfs.getTracker().getView().getCurrentMemtable().partitionCount()).isPositive();

        List<String> restrictions = new ArrayList<>();
        restrictions.add("");
        restrictions.add("pk = 3");
        restrictions.add("pk = 7");
        restrictions.add("token(pk) > token(2) AND token(pk) <= token(9)");
        restrictions.add("token(pk) < token(4)");
        for (String restriction : restrictions)
        {
            String where = restriction.isEmpty() ? "" : " WHERE " + restriction + " ALLOW FILTERING";
            assertThat(execute("SELECT * FROM " + KEYSPACE + '.' + plain + where)).as(restriction).isNotEmpty();
        }
        List<String> indexRestrictions = List.of("f = 1", "f = 0 AND n > 20", "f = 2 OR n < 10");
        String context = String.format(" over versions %s with seed %s", versions, seed);

        recall = new TreeMap<>();
        boolean singlePartitionHybridMatches = false;
        for (int i = 0; i < 3; i++)
        {
            String vector = Arrays.toString(vectorArray(random));
            String annOrder = " ORDER BY vec ANN OF " + vector;
            String score = "similarity_euclidean(vec, " + vector + ")";
            for (String restriction : restrictions)
            {
                List<String> wheres = new ArrayList<>();
                wheres.add(restriction);
                for (String indexRestriction : indexRestrictions)
                    wheres.add(restriction.isEmpty() ? indexRestriction
                                                     : restriction + " AND (" + indexRestriction + ')');
                for (String where : wheres)
                {
                    boolean hybrid = !where.equals(restriction);
                    // the highest similarity sorts first
                    Map<String, Double> sortValues = Maps.transformValues(sortValues(where, score), value -> -value);
                    if (hybrid && restriction.startsWith("pk =") && !sortValues.isEmpty())
                        singlePartitionHybridMatches = true;
                    // graph search only, then as the cost model decides
                    for (int bruteForceRows : new int[]{ 0, Integer.MAX_VALUE })
                    {
                        setMaxBruteForceRows(bruteForceRows);
                        for (int level : new int[]{ 1, 0 })
                        {
                            CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(level);
                            String path = String.format("with brute force rows %s at optimization level %s",
                                                        bruteForceRows, level);
                            if (!hybrid && restriction.startsWith("token"))
                                path += " for token ranges";
                            for (int limit : new int[]{ 1, 5, 1000 })
                            {
                                for (String options : hybrid ? HYBRID_OPTIONS : new String[]{ "" })
                                    assertOrdered(where, annOrder, sortValues, limit, options, path, context);
                            }
                        }
                    }
                }
            }
        }
        assertThat(singlePartitionHybridMatches).as("single partition hybrid ANN query matching rows" + context)
                                                .isTrue();
        recall.forEach((path, counts) -> {
            double value = (double) counts[1] / counts[0];
            logger.info("ANN recall {} ({} of {}) {}{}", value, counts[1], counts[0], path, context);
            assertThat(value).as("ANN recall %s%s", path, context).isGreaterThanOrEqualTo(0.9);
        });

        for (String restriction : restrictions)
        {
            List<String> wheres = new ArrayList<>();
            wheres.add(restriction);
            // left out: ORDER BY with another predicate fails over rows covered by a range deletion (fork issue #206)
            if (!rangeDeletions)
                wheres.add(restriction.isEmpty() ? "f = 1" : restriction + " AND f = 1");
            for (String where : wheres)
            {
                Map<String, Double> ascending = sortValues(where, "n");
                Map<String, Double> descending = Maps.transformValues(ascending, value -> -value);
                for (int level : new int[]{ 1, 0 })
                {
                    CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(level);
                    String atLevel = " at optimization level " + level + context;
                    for (int limit : new int[]{ 1, 7, 1000 })
                    {
                        assertOrdered(where, " ORDER BY n ASC", ascending, limit, "", null, atLevel);
                        assertOrdered(where, " ORDER BY n DESC", descending, limit, "", null, atLevel);
                    }
                }
            }
        }
    }

    /**
     * Returns the value of the sort expression of each row of the table without indexes that matches the restrictions
     * and has one.
     */
    private Map<String, Double> sortValues(String where, String sortExpression)
    {
        Map<String, Double> sortValues = new HashMap<>();
        boolean ann = !sortExpression.equals("n");
        UntypedResultSet matching = execute("SELECT " + keyColumns + ", " + sortExpression + " AS sort FROM " +
                                            KEYSPACE + '.' + plain + (where.isEmpty() ? "" : " WHERE " + where +
                                                                                             " ALLOW FILTERING"));
        for (UntypedResultSet.Row row : matching)
        {
            if (row.has("sort"))
            {
                double value = ann ? row.getFloat("sort") : row.getInt("sort");
                sortValues.put(key(row), value);
            }
        }
        return sortValues;
    }

    /**
     * Checks that the ordered query returns, executed in the coordinator and in the replica, live rows matching the
     * restrictions without repetition, as many as the limit allows, sorted by the provided sort values. ORDER BY on a
     * column leaves out no row that sorts first. ANN queries, which are approximate, count towards the recall of the
     * provided path in the coordinator and in the replica.
     */
    private void assertOrdered(String where, String order, Map<String, Double> sortValues, int limit, String options,
                               String annPath, String context)
    {
        String query = "SELECT " + keyColumns + " FROM " + KEYSPACE + '.' + indexed +
                       (where.isEmpty() ? "" : " WHERE " + where) + order + " LIMIT " + limit + options;
        String description = query + (annPath == null ? "" : ' ' + annPath) + context;
        boolean ann = annPath != null;

        List<String> rows = keys(execute(query));
        assertOrdered(description + ", execute", rows, sortValues, limit, true, !ann);
        List<String> replicaRows = keys(executeInternal(query));
        // the replica returns the rows of a single partition in clustering order
        assertOrdered(description + ", executeInternal", replicaRows, sortValues, limit, !where.startsWith("pk ="),
                      !ann);

        if (ann && limit < sortValues.size())
        {
            countRecall(annPath + ", execute", rows, sortValues, limit);
            countRecall(annPath + ", executeInternal", replicaRows, sortValues, limit);
        }
    }

    /**
     * Counts the returned rows that are among the first rows of an exact sort. Rows tied with the last of those count
     * only for the places left by the rows that sort strictly before it.
     */
    private void countRecall(String path, List<String> actual, Map<String, Double> sortValues, int limit)
    {
        double last = sortValues.values().stream().sorted().skip(limit - 1).findFirst().get();
        long before = sortValues.values().stream().filter(value -> value < last).count();
        long foundBefore = actual.stream().filter(key -> sortValues.get(key) < last).count();
        long foundTied = actual.stream().filter(key -> sortValues.get(key) == last).count();
        long[] counts = recall.computeIfAbsent(path, p -> new long[2]);
        counts[0] += limit;
        counts[1] += foundBefore + Math.min(foundTied, limit - before);
    }

    private static void assertOrdered(String description, List<String> actual, Map<String, Double> sortValues,
                                      int limit, boolean sorted, boolean exact)
    {
        assertThat(actual).as(description).doesNotHaveDuplicates();
        assertThat(sortValues.keySet()).as(description).containsAll(actual);
        assertThat(actual).as(description).hasSize(Math.min(limit, sortValues.size()));
        List<Double> values = actual.stream().map(sortValues::get).collect(Collectors.toList());
        if (sorted)
            assertThat(values).as("%s: order of %s", description, actual).isSorted();
        if (exact && !actual.isEmpty())
        {
            double last = values.stream().max(Double::compare).get();
            sortValues.forEach((key, value) -> {
                if (!actual.contains(key))
                    assertThat(value).as("%s: %s left out of %s", description, key, actual)
                                     .isGreaterThanOrEqualTo(last);
            });
        }
    }

    private static void selectVersion(Version version)
    {
        SAIUtil.setVersionSelector(new SAIUtil.CustomVersionSelector(version, Map.of()));
    }

    private static List<String> keys(UntypedResultSet result)
    {
        List<String> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            keys.add(key(row));
        return keys;
    }

    private static String key(UntypedResultSet.Row row)
    {
        return row.getInt("pk") + ":" + (row.has("ck") ? row.getInt("ck") : 0);
    }

    private static float[] vectorArray(Random random)
    {
        float[] vector = new float[DIMENSIONS];
        for (int i = 0; i < DIMENSIONS; i++)
            vector[i] = random.nextFloat();
        return vector;
    }

    private Object vector(Random random)
    {
        if (random.nextInt(4) == 0)
            return vector(SHARED_VECTORS[random.nextInt(SHARED_VECTORS.length)]);
        return vector(vectorArray(random));
    }

    private static Object[] concat(Object[] first, Object... second)
    {
        Object[] all = Arrays.copyOf(first, first.length + second.length);
        System.arraycopy(second, 0, all, first.length, second.length);
        return all;
    }

    private void both(String statement, Object... values)
    {
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + indexed), values);
        executeFormattedQuery(String.format(statement, KEYSPACE + '.' + plain), values);
    }
}
