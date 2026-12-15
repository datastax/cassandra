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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;

import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Memtable flushes write NVQ vectors only when NVQ is enabled both overall and for flushes
 * ({@code cassandra.sai.vector.flush.enable_nvq}), centered on the mean of the vectors they write.
 */
public class VectorFlushNvqTest extends VectorTester
{
    private static final int DIMENSION = 16;

    private final Random random = new Random(42);
    /** The model: each live row's vector, by primary key. */
    private final Map<Key, float[]> rows = new HashMap<>();
    /** A shared offset, so vectors are far from zero and the NVQ mean matters. */
    private final float[] offset = new float[DIMENSION];

    private boolean previousEnableNvq;
    private boolean previousFlushEnableNvq;

    private static final class Key
    {
        final int pk, ck;

        Key(int pk, int ck)
        {
            this.pk = pk;
            this.ck = ck;
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof Key && ((Key) o).pk == pk && ((Key) o).ck == ck;
        }

        @Override
        public int hashCode()
        {
            return 31 * pk + ck;
        }

        @Override
        public String toString()
        {
            return pk + ":" + ck;
        }
    }

    @Before
    public void setUpFlushNvq()
    {
        previousEnableNvq = CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ.getBoolean();
        previousFlushEnableNvq = CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENABLE_NVQ.getBoolean();
        // search the graph, never brute force
        setMaxBruteForceRows(0);
        for (int d = 0; d < DIMENSION; d++)
            offset[d] = 3 * (float) random.nextGaussian();
    }

    @After
    public void restoreFlushNvq()
    {
        SAIUtil.setEnableNVQ(previousEnableNvq);
        SAIUtil.setEnableFlushNVQ(previousFlushEnableNvq);
    }

    private void createVectorTable(String similarity)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, s int, PRIMARY KEY(pk, ck))");
        createVectorIndex("%s", "v", Map.of("similarity_function", similarity), false);
    }

    private float[] randomVector()
    {
        float[] v = new float[DIMENSION];
        for (int d = 0; d < DIMENSION; d++)
            v[d] = offset[d] + (float) random.nextGaussian();
        return v;
    }

    private void write(int pk, int ck, float[] v)
    {
        execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, vector(v));
        rows.put(new Key(pk, ck), v);
    }

    private void load(int partitions, int rowsPerPartition)
    {
        for (int pk = 0; pk < partitions; pk++)
            for (int ck = 0; ck < rowsPerPartition; ck++)
                write(pk, ck, randomVector());
    }

    private static double similarity(String similarity, float[] a, float[] b)
    {
        double dot = 0, aa = 0, bb = 0, dist = 0;
        for (int d = 0; d < a.length; d++)
        {
            dot += a[d] * b[d];
            aa += a[d] * a[d];
            bb += b[d] * b[d];
            dist += (a[d] - b[d]) * (a[d] - b[d]);
        }
        switch (similarity)
        {
            case "dot_product": return dot;
            case "euclidean": return -dist;
            default: return dot / Math.sqrt(aa * bb);
        }
    }

    /** The exact {@code k} nearest of {@code candidates} to {@code query}. */
    private static Set<Key> expected(Map<Key, float[]> candidates, String similarity, float[] query, int k)
    {
        return candidates.entrySet().stream()
                   .sorted((x, y) -> Double.compare(similarity(similarity, query, y.getValue()), similarity(similarity, query, x.getValue())))
                   .limit(k)
                   .map(Map.Entry::getKey)
                   .collect(Collectors.toSet());
    }

    private Set<Key> search(float[] query, int k)
    {
        int rerankK = Math.max(k, Math.min(1000, Math.max(rows.size(), 1)));
        UntypedResultSet result = execute("SELECT pk, ck FROM %s ORDER BY v ANN OF ? LIMIT " + k +
                                          " WITH ann_options = {'rerank_k': " + rerankK + "}", vector(query));
        Set<Key> found = new HashSet<>();
        for (var row : result)
            found.add(new Key(row.getInt("pk"), row.getInt("ck")));
        return found;
    }

    /**
     * Searches return live rows only, and the nearest of all live rows, for queries near rows and random ones. A node
     * no other node links to yet (concurrent inserts can leave one until flush cleans the graph up) may be missed, so
     * up to 2% of the expected rows may be.
     */
    private void assertExact(String similarity, int queries)
    {
        List<float[]> live = new ArrayList<>(rows.values());
        int expectedRows = 0, missed = 0;
        for (int q = 0; q < queries; q++)
        {
            float[] query = q % 2 == 0 && !live.isEmpty() ? live.get(random.nextInt(live.size())).clone() : randomVector();
            for (int d = 0; d < DIMENSION; d++)
                query[d] += 0.01f * (float) random.nextGaussian();
            int k = Math.min(10, Math.max(1, rows.size()));
            Set<Key> expected = expected(rows, similarity, query, k);
            Set<Key> found = search(query, k);
            assertTrue(similarity + " query " + q + " returned rows that aren't live: " + found,
                       rows.keySet().containsAll(found));
            expectedRows += expected.size();
            for (Key key : expected)
                if (!found.contains(key))
                    missed++;
        }
        assertTrue(similarity + " missed " + missed + " of " + expectedRows + " nearest rows",
                   missed <= Math.max(1, expectedRows / 50));
    }

    /**
     * A memtable flushes to an older version than it was created for: one without NVQ, which then writes full
     * precision whatever the NVQ flags, and without V5 postings, whose writer looks each node's postings up by its vector.
     */
    @Test
    public void testFlushToOlderVersion()
    {
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        createVectorTable("cosine");
        load(10, 10);
        Version current = SAIUtil.currentVersion();
        SAIUtil.setCurrentVersion(Version.DB);
        try
        {
            flush();
        }
        finally
        {
            SAIUtil.setCurrentVersion(current);
        }
        assertExact("cosine", 10);
    }

    /**
     * A flush writes NVQ vectors centered on the mean of the memtable's raw vectors, also for COSINE.
     */
    @Test
    public void testFlushedNvqCentersOnMeanOfVectors()
    {
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        createVectorTable("cosine");
        load(10, 10);
        float[] expected = meanOfRows();
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var indexes = sai.getIndexContext().getView().getIndexes();
        assertEquals(1, indexes.size());
        var segments = indexes.iterator().next().getSegments();
        assertEquals(1, segments.size());
        var searcher = (V2VectorIndexSearcher) segments.get(0).getIndexSearcher();
        assertTrue(searcher.graph.usesNVQ());
        assertMean(expected, searcher.graph.nvqMean());
        assertExact("cosine", 10);
    }

    /**
     * A flush centers NVQ on the mean of the vectors it writes, also after row deletes, overwrites and a partition
     * delete took vectors out: none removed, one, a mix, one fewer removed than kept, as many removed as kept, a mix
     * removing most, and all but one. These flushes keep few enough vectors for the exact mean.
     */
    @Test
    public void testFlushedNvqCentersOnWrittenVectors()
    {
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        assertFlushedNvqMean(100, 0, 0, 0);
        assertFlushedNvqMean(100, 1, 0, 0);
        assertFlushedNvqMean(100, 10, 10, 10);
        assertFlushedNvqMean(99, 49, 0, 0);
        assertFlushedNvqMean(100, 50, 0, 0);
        assertFlushedNvqMean(100, 30, 30, 30);
        assertFlushedNvqMean(100, 99, 0, 0);
    }

    /**
     * A flush that keeps more vectors than the NVQ mean samples centers NVQ on a sampled mean of the vectors it writes,
     * within five standard errors of their exact mean (σ = 1 per dimension, 10 samples per dimension).
     */
    @Test
    public void testFlushedNvqSampledMean()
    {
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        // the deleted rows sit 100 away in every dimension, so a sample that counted any of them would miss the mean
        assertFlushedNvqMean(2000, 500, 0, 0, 5 / (float) Math.sqrt(10 * DIMENSION), 100);
    }

    /**
     * A flush writes full-precision vectors unless NVQ is enabled both overall and for
     * flushes: enabled only overall (the flush setting's default), and enabled only for flushes.
     */
    @Test
    public void testFlushedWithoutNvqUnlessEnabledForFlush()
    {
        assertFlushWritesNoNvq(true, false);
        assertFlushWritesNoNvq(false, true);
    }

    private void assertFlushWritesNoNvq(boolean enableNvq, boolean flushEnableNvq)
    {
        SAIUtil.setEnableNVQ(enableNvq);
        SAIUtil.setEnableFlushNVQ(flushEnableNvq);
        rows.clear();
        createVectorTable("cosine");
        load(10, 10);
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var searcher = (V2VectorIndexSearcher) sai.getIndexContext().getView().getIndexes().iterator().next()
                                                  .getSegments().get(0).getIndexSearcher();
        assertFalse(searcher.graph.usesNVQ());
        assertExact("cosine", 10);
    }

    /**
     * Writes {@code count} rows with distinct vectors to a new table, the last {@code partitionRows} in a partition of
     * their own, then deletes {@code deletes} rows, overwrites {@code overwrites} more and deletes that partition,
     * flushes, and checks the segment's NVQ mean against the rows written.
     */
    private void assertFlushedNvqMean(int count, int deletes, int overwrites, int partitionRows)
    {
        assertFlushedNvqMean(count, deletes, overwrites, partitionRows, 1e-4f, 0);
    }

    /** As above, within {@code tolerance}, with {@code deletedOffset} added to every dimension of the rows deleted. */
    private void assertFlushedNvqMean(int count, int deletes, int overwrites, int partitionRows, float tolerance,
                                      float deletedOffset)
    {
        rows.clear();
        createVectorTable("cosine");
        for (int ck = 0; ck < count; ck++)
        {
            float[] v = randomVector();
            if (ck < deletes)
                for (int d = 0; d < DIMENSION; d++)
                    v[d] += deletedOffset;
            write(ck < count - partitionRows ? 0 : 1, ck, v);
        }
        for (int ck = 0; ck < deletes; ck++)
        {
            execute("DELETE FROM %s WHERE pk = 0 AND ck = ?", ck);
            rows.remove(new Key(0, ck));
        }
        for (int ck = deletes; ck < deletes + overwrites; ck++)
            write(0, ck, randomVector());
        if (partitionRows > 0)
        {
            execute("DELETE FROM %s WHERE pk = 1");
            rows.keySet().removeIf(k -> k.pk == 1);
        }
        float[] expected = meanOfRows();
        flush();
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var searcher = (V2VectorIndexSearcher) sai.getIndexContext().getView().getIndexes().iterator().next()
                                                  .getSegments().get(0).getIndexSearcher();
        assertTrue(searcher.graph.usesNVQ());
        assertMean(expected, searcher.graph.nvqMean(), tolerance);
    }

    private float[] meanOfRows()
    {
        float[] mean = new float[DIMENSION];
        for (float[] v : rows.values())
            for (int d = 0; d < DIMENSION; d++)
                mean[d] += v[d] / rows.size();
        return mean;
    }

    private static void assertMean(float[] expected, VectorFloat<?> actual)
    {
        assertMean(expected, actual, 1e-4f);
    }

    private static void assertMean(float[] expected, VectorFloat<?> actual, float tolerance)
    {
        assertNotNull(actual);
        for (int d = 0; d < expected.length; d++)
            assertEquals(expected[d], actual.get(d), tolerance);
    }
}
