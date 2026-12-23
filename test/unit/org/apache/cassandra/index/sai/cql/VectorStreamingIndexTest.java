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

import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.StreamingAffineInt8Index;
import io.github.jbellis.jvector.graph.StreamingIndex;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.lucene.util.SloppyMath;
import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.MemtableVectorValues;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.ObjectSizes;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Memtable vector indexes return the right rows through every change a memtable allows: inserts, upserts, every
 * kind of delete, vectors shared by several rows and deleted then added back, flushes (including of a memtable whose
 * index is still cold, or whose rows are all deleted) and truncation, with searches running while memtables flush and
 * are discarded. The cases cover each {@link org.apache.cassandra.index.sai.disk.vector.MemtableVectorType}.
 * <p>
 * Every search asks for the whole live graph ({@code rerank_k} at least the number of distinct vectors, brute force
 * off), so its results must be the exact nearest rows of a model of the table, nearest first.
 */
@RunWith(Parameterized.class)
public class VectorStreamingIndexTest extends VectorTester
{
    private static final int DIMENSION = 16;
    private static final int SHARED_VECTOR_DIMENSION = 4096;

    @Parameterized.Parameter
    public String streamingIndex;
    /** The memtable_index.vector_type setting. */
    @Parameterized.Parameter(1)
    public String vectorType;
    @Parameterized.Parameter(2)
    public int coldStartVectors;
    @Parameterized.Parameter(3)
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ "fp32_copy-trie", "fp32_copy", 1024, "trie" },
                       new Object[]{ "fp32-trie", "fp32", 1024, "trie" },
                       new Object[]{ "fp32-skiplist", "fp32", 1024, "skiplist" },
                       new Object[]{ "aint8-trie", "aint8", 16, "trie" },
                       new Object[]{ "aint8_rerank_fp32-trie", "aint8_rerank_fp32", 16, "trie" },
                       new Object[]{ "aint8_rerank_fp32-cold-trie", "aint8_rerank_fp32", 100_000, "trie" },
                       new Object[]{ "aint8_rerank_fp32-skiplist", "aint8_rerank_fp32", 16, "skiplist" },
                       new Object[]{ "aint8_rerank_fp32-trie_stage2", "aint8_rerank_fp32", 16, "trie_stage2" },
                       new Object[]{ "aint8_rerank_fp32-trie_stage3", "aint8_rerank_fp32", 16, "trie_stage3" },
                       new Object[]{ "aint8_rerank_fp32-trie_stage1", "aint8_rerank_fp32", 16, "trie_stage1" });
    }

    private final Random random = new Random(42);
    /** The model: each live row's vector, by primary key. */
    private final Map<Key, float[]> rows = new HashMap<>();
    /** A shared offset, so vectors are far from zero and AINT8's centering matters. */
    private final float[] offset = new float[DIMENSION];

    private String previousVectorType;
    private int previousColdStart;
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
    public void setUpStreamingIndex()
    {
        previousVectorType = CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.getString();
        previousColdStart = CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.getInt();
        previousEnableNvq = CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ.getBoolean();
        previousFlushEnableNvq = CassandraRelevantProperties.SAI_VECTOR_FLUSH_ENABLE_NVQ.getBoolean();
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(vectorType);
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.setInt(coldStartVectors);
        // search the graph, never brute force, so the streaming index's codes and reranking are what is tested
        setMaxBruteForceRows(0);
        for (int d = 0; d < DIMENSION; d++)
            offset[d] = 3 * (float) random.nextGaussian();
    }

    @After
    public void restoreStreamingIndex()
    {
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString(previousVectorType);
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.setInt(previousColdStart);
        SAIUtil.setEnableNVQ(previousEnableNvq);
        SAIUtil.setEnableFlushNVQ(previousFlushEnableNvq);
    }

    private void createVectorTable(String similarity)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, s int, PRIMARY KEY(pk, ck)) " +
                    "WITH memtable = '" + memtable + "'");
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

    /** The rows a search returns, in the order it returns them. */
    private Set<Key> search(float[] query, int k)
    {
        int rerankK = Math.max(k, Math.min(1000, Math.max(rows.size(), 1)));
        UntypedResultSet result = execute("SELECT pk, ck FROM %s ORDER BY v ANN OF ? LIMIT " + k +
                                          " WITH ann_options = {'rerank_k': " + rerankK + "}", vector(query));
        Set<Key> found = new LinkedHashSet<>();
        for (var row : result)
            found.add(new Key(row.getInt("pk"), row.getInt("ck")));
        return found;
    }

    /**
     * Searches return live rows only, nearest first, and the nearest of all live rows, for queries near rows and random
     * ones. A node no other node links to yet (concurrent inserts can leave one until flush cleans the graph up) may be
     * missed, so up to 2% of the expected rows may be, or 10% where the index chooses rows by approximate
     * scores, which can swap near ties.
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
            assertTrue(streamingIndex + " " + similarity + " query " + q + " returned rows that aren't live: " + found,
                       rows.keySet().containsAll(found));
            // also where the index's scores are approximate: rows are ordered by their exact scores (which only SAI
            // versions from ed on, as in test-latest, take from the index)
            double previous = Double.POSITIVE_INFINITY;
            for (Key key : found)
            {
                double score = similarity(similarity, query, rows.get(key));
                assertTrue(streamingIndex + " " + similarity + " query " + q + " returned " + key + " (" + score + ") after a row scored " + previous,
                           score <= previous + 1e-5 * Math.max(1, Math.abs(score)));
                previous = score;
            }
            expectedRows += expected.size();
            for (Key key : expected)
                if (!found.contains(key))
                    missed++;
        }
        assertTrue(streamingIndex + " " + similarity + " missed " + missed + " of " + expectedRows + " nearest rows",
                   missed <= Math.max(1, expectedRows / (vectorType.equals("aint8") ? 10 : 50)));
    }

    private VectorMemtableIndex memtableIndex()
    {
        return memtableIndexes().get(0);
    }

    /** The current memtable's index for each of the table's vector indexes. */
    private List<VectorMemtableIndex> memtableIndexes()
    {
        return memtableIndexes(getCurrentColumnFamilyStore());
    }

    private static List<VectorMemtableIndex> memtableIndexes(ColumnFamilyStore cfs)
    {
        List<VectorMemtableIndex> indexes = new ArrayList<>();
        for (var index : cfs.indexManager.listIndexes())
            indexes.add((VectorMemtableIndex) ((StorageAttachedIndex) index).getIndexContext().getLiveMemtables().get(cfs.getCurrentMemtable()));
        return indexes;
    }

    /**
     * An index that reads the memtable's stored vectors does so once each write completes, cold or not, and keeps no
     * copies of its own; an fp32_copy index keeps one per distinct vector.
     */
    private void assertCopies()
    {
        var index = memtableIndex();
        if (index == null)
            return;
        assertEquals(streamingIndex, readsMemtableVectors(), index.hasStreamingIndex());
        if (readsMemtableVectors())
            assertEquals(streamingIndex, 0, index.vectorsHoldingCopies());
        else
            assertEquals(streamingIndex, index.getRowCount(), index.vectorsHoldingCopies());
    }

    /** Whether this case's memtable indexes read the memtable's vectors: fp32 does where it can score them in place. */
    private boolean readsMemtableVectors()
    {
        if (vectorType.equals("fp32"))
            return VectorUtil.supportsInPlaceScoring()
                   && DatabaseDescriptor.getMemtableAllocationType().toBufferType() == BufferType.OFF_HEAP;
        return isAint8();
    }

    private boolean isAint8()
    {
        return vectorType.startsWith("aint8");
    }

    /** Reading a stored vector in native memory after its memtable was discarded fails, instead of reading freed memory. */
    @Test
    public void testReadAfterDiscardFails() throws Exception
    {
        // only native memory is freed at discard; a heap array stays valid
        Assume.assumeTrue(DatabaseDescriptor.getMemtableAllocationType() == Config.MemtableAllocationType.offheap_objects);
        Assume.assumeTrue(readsMemtableVectors());
        createVectorTable("cosine");
        write(0, 0, randomVector());
        Memtable discarded = getCurrentColumnFamilyStore().getCurrentMemtable();
        var vectors = (MemtableVectorValues) field(field(memtableIndex(), "graph"), "vectorValues");
        assertEquals(streamingIndex, 0, vectors.vectorsHoldingCopies());
        flush();
        Util.spinAssertEquals(streamingIndex, true, discarded::isDiscarded, 10, TimeUnit.SECONDS);
        assertThrows(IllegalStateException.class, () -> vectors.getVector(0));
    }

    /**
     * A memtable of an older version, without NVQ or V5 postings: its index keeps its own vector copies whatever the
     * vector type, and flushes full precision whatever the NVQ flags.
     */
    @Test
    public void testFlushToOlderVersion()
    {
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        Version current = SAIUtil.currentVersion();
        SAIUtil.setCurrentVersion(Version.DB);
        try
        {
            createVectorTable("cosine");
            load(10, 10);
            VectorMemtableIndex index = memtableIndex();
            assertEquals(Version.DB, index.version());
            assertFalse(streamingIndex, index.hasStreamingIndex());
            assertEquals(streamingIndex, index.getRowCount(), index.vectorsHoldingCopies());
            flush();
        }
        finally
        {
            SAIUtil.setCurrentVersion(current);
        }
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var searcher = (V2VectorIndexSearcher) sai.getIndexContext().getView().getIndexes().iterator().next()
                                                  .getSegments().get(0).getIndexSearcher();
        assertFalse(searcher.graph.usesNVQ());
        assertExact("cosine", 10);
    }

    /**
     * The SAI version changes while a memtable takes writes: its index goes on as it was created, reading the vectors
     * written before and after the change, and the flush, in the new version, loses no row.
     */
    @Test
    public void testVersionChangeDuringWrites()
    {
        createVectorTable("cosine");
        load(10, 10);
        VectorMemtableIndex index = memtableIndex();
        Version current = SAIUtil.currentVersion();
        SAIUtil.setCurrentVersion(Version.DB);
        try
        {
            for (int pk = 5; pk < 15; pk++)
                write(pk, 0, randomVector());
            assertSame(index, memtableIndex());
            assertCopies();
            assertExact("cosine", 10);
            flush();
            assertExact("cosine", 10);
            write(15, 0, randomVector());
            assertEquals(Version.DB, memtableIndex().version());
            assertExact("cosine", 10);
        }
        finally
        {
            SAIUtil.setCurrentVersion(current);
        }
    }

    /** Vectors in a static column, and in a table without clustering columns, are read in place too. */
    @Test
    public void testStaticAndUnclusteredVectors()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + "> static, " +
                    "PRIMARY KEY(pk, ck)) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        for (int pk = 0; pk < 50; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, ?)", pk, vector(randomVector()));
        assertCopies();

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">) " +
                    "WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        for (int pk = 0; pk < 50; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(randomVector()));
        assertCopies();
    }

    /** One write to a table with two vector indexes leaves each reading its own column's stored vectors. */
    @Test
    public void testTwoVectorIndexes()
    {
        Assume.assumeTrue(readsMemtableVectors());
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, " +
                    "w vector<float, " + DIMENSION + ">, PRIMARY KEY(pk, ck)) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        createVectorIndex("%s", "w", Map.of("similarity_function", "cosine"), false);
        for (int pk = 0; pk < 50; pk++)
            execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, 0, ?, ?)", pk, vector(randomVector()), vector(randomVector()));
        // the second index only
        execute("INSERT INTO %s (pk, ck, w) VALUES (0, 0, ?)", vector(randomVector()));

        var indexes = memtableIndexes();
        assertEquals(2, indexes.size());
        for (var index : indexes)
            assertEquals(streamingIndex, 0, index.vectorsHoldingCopies());
    }

    /**
     * A write that fails after it is indexed, so that the memtable never stores its cells, leaves its vector's copy in
     * place, and later writes read their stored vectors as usual.
     */
    @Test
    public void testWriteNotStored()
    {
        Assume.assumeTrue(readsMemtableVectors());
        createVectorTable("cosine");
        write(0, 0, randomVector());

        var cfs = getCurrentColumnFamilyStore();
        float[] v = randomVector();
        var update = new RowUpdateBuilder(cfs.metadata(), 0, 1).clustering(0).add("v", vector(v)).buildUpdate();
        try (var ctx = cfs.keyspace.getWriteHandler().createContextForIndexing())
        {
            var indexer = cfs.indexManager.newUpdateTransaction(update, ctx, FBUtilities.nowInSeconds(), cfs.getCurrentMemtable());
            indexer.start();
            indexer.onInserted(update.rows().iterator().next());
            indexer.commit();
        }
        assertEquals(streamingIndex, 1, memtableIndex().vectorsHoldingCopies());

        write(2, 0, randomVector());
        assertEquals(streamingIndex, 1, memtableIndex().vectorsHoldingCopies());

        write(1, 0, v);
        assertCopies();
        assertExact("cosine", 5);
    }

    /**
     * A trie memtable keeps values of 15 bytes or less inside the trie, where they move, so a vector that small keeps
     * its own copy, and searches still find it.
     */
    @Test
    public void testSmallVectorsKeepCopiesOnTrie()
    {
        Assume.assumeTrue(readsMemtableVectors());
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 3>) WITH memtable = 'trie'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
        for (int pk = 0; pk < 50; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(new float[]{ pk, pk + 1, pk + 2 }));
        assertEquals(50, memtableIndex().vectorsHoldingCopies());
        assertRows(execute("SELECT pk FROM %s ORDER BY v ANN OF [7, 8, 9] LIMIT 1"), row(7));
    }

    /** A vector type that doesn't exist, which the startup check refuses, doesn't fail writes: the default is used. */
    @Test
    public void testUnknownVectorType()
    {
        Assume.assumeTrue(vectorType.equals("fp32_copy"));
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_VECTOR_TYPE.setString("ain8");
        createVectorTable("cosine");
        load(5, 10);
        assertCopies();
        assertExact("cosine", 10);
    }

    // ---------------------------------------------------------------------------------------------
    // Inserts, upserts and deletes in one memtable, and after its flush

    @Test
    public void testInserts()
    {
        for (String similarity : List.of("cosine", "dot_product", "euclidean"))
        {
            rows.clear();
            createVectorTable(similarity);
            load(30, 10);
            assertExact(similarity, 20);
            assertCopies();
            flush();
            assertExact(similarity, 20);
        }
    }

    /** Overwriting a row's vector returns only the new vector, before and after flush. */
    @Test
    public void testUpserts()
    {
        createVectorTable("cosine");
        load(20, 10);
        for (int i = 0; i < 100; i++)
            write(random.nextInt(20), random.nextInt(10), randomVector());
        assertExact("cosine", 20);
        assertCopies();
        flush();
        assertExact("cosine", 20);
    }

    /** Row, cell, range and partition deletes are never returned, before and after flush. */
    @Test
    public void testDeletes()
    {
        createVectorTable("cosine");
        load(20, 10);
        for (int ck = 0; ck < 10; ck += 3)
        {
            execute("DELETE FROM %s WHERE pk = 0 AND ck = ?", ck);
            rows.remove(new Key(0, ck));
        }
        execute("UPDATE %s SET v = null WHERE pk = 1 AND ck = 4");
        rows.remove(new Key(1, 4));
        execute("DELETE FROM %s WHERE pk = 2 AND ck >= 2 AND ck < 7");
        for (int ck = 2; ck < 7; ck++)
            rows.remove(new Key(2, ck));
        execute("DELETE FROM %s WHERE pk = 3");
        for (int ck = 0; ck < 10; ck++)
            rows.remove(new Key(3, ck));
        assertExact("cosine", 20);
        flush();
        assertExact("cosine", 20);
    }

    /** Rows past their TTL are not returned. */
    @Test
    public void testTtlExpiry() throws InterruptedException
    {
        createVectorTable("cosine");
        load(10, 10);
        for (int ck = 0; ck < 10; ck++)
        {
            execute("INSERT INTO %s (pk, ck, v) VALUES (100, ?, ?) USING TTL 1", ck, vector(randomVector()));
        }
        TimeUnit.MILLISECONDS.sleep(2_100);
        assertExact("cosine", 20);
        flush();
        assertExact("cosine", 20);
    }

    /**
     * A vector shared by several rows stays searchable through every row that still holds it, after the row that added
     * it first is overwritten or deleted.
     */
    @Test
    public void testSharedVectors()
    {
        createVectorTable("cosine");
        load(10, 10);
        float[] shared = randomVector();
        for (int ck = 0; ck < 5; ck++)
            write(50, ck, shared);
        write(50, 0, randomVector()); // the first row holding the shared vector now holds another
        execute("DELETE FROM %s WHERE pk = 50 AND ck = 1");
        rows.remove(new Key(50, 1));
        assertEquals(Set.of(new Key(50, 2), new Key(50, 3), new Key(50, 4)), search(shared, 3));
        assertExact("cosine", 20);
        flush();
        assertEquals(Set.of(new Key(50, 2), new Key(50, 3), new Key(50, 4)), search(shared, 3));
    }

    /** A vector deleted from every row and then added back, by the same row and by another, is found again. */
    @Test
    public void testUndelete()
    {
        createVectorTable("cosine");
        load(10, 10);
        float[] v = rows.get(new Key(4, 4));
        execute("DELETE FROM %s WHERE pk = 4 AND ck = 4");
        rows.remove(new Key(4, 4));
        assertTrue(!search(v, 1).contains(new Key(4, 4)));
        write(4, 4, v);
        write(60, 0, v.clone());
        assertEquals(Set.of(new Key(4, 4), new Key(60, 0)), search(v, 2));
        assertExact("cosine", 20);
        flush();
        assertEquals(Set.of(new Key(4, 4), new Key(60, 0)), search(v, 2));
    }

    // ---------------------------------------------------------------------------------------------
    // Flush and the streaming index's lifecycle

    /** A flush with many deleted vectors writes only the live rows. */
    @Test
    public void testFlushWithManyDeletes()
    {
        createVectorTable("cosine");
        load(40, 10);
        for (int pk = 0; pk < 40; pk += 2)
        {
            execute("DELETE FROM %s WHERE pk = ?", pk);
            for (int ck = 0; ck < 10; ck++)
                rows.remove(new Key(pk, ck));
        }
        flush();
        assertExact("cosine", 30);
    }

    /** A memtable whose index is still cold (fewer vectors than its cold start) flushes, deletes included. */
    @Test
    public void testFlushOfColdIndex()
    {
        createVectorTable("cosine");
        load(1, 8);
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 3");
        rows.remove(new Key(0, 3));
        assertExact("cosine", 5);
        flush();
        assertExact("cosine", 5);
    }

    /**
     * The next memtable's Affine INT8 index starts from the model of the memtable flushed before it, whose mean is
     * the mean of that memtable's vectors (EUCLIDEAN centers the vectors themselves).
     */
    @Test
    public void testModelCarriesAcrossMemtables()
    {
        Assume.assumeTrue(isAint8() && coldStartVectors < 100);
        createVectorTable("euclidean");
        load(10, 10);
        float[] expected = meanOfRows();
        flush();
        write(10, 0, randomVector());
        var model = (StreamingAffineInt8Index.Model) memtableIndex().streamingIndexStartModel();
        assertNotNull(model);
        assertEquals(100, model.count());
        assertMean(expected, model.mean());
        assertExact("euclidean", 10);
    }

    /** memtable_index.finish_model_at_flush fixes a cold streaming index's model at flush, and the next index starts from it. */
    @Test
    public void testFinishModelAtFlush()
    {
        Assume.assumeTrue(isAint8());
        // an index that never reaches its training count stays cold, and fixes its model at flush only when asked
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_TRAINING_VECTORS.setInt(100_000);
        CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_FINISH_MODEL_AT_FLUSH.setBoolean(true);
        try
        {
            createVectorTable("euclidean");
            load(30, 10);
            flush();
            write(30, 0, randomVector());
            assertNotNull(memtableIndex().streamingIndexStartModel());
            assertExact("euclidean", 10);
        }
        finally
        {
            CassandraRelevantProperties.SAI_VECTOR_MEMTABLE_INDEX_FINISH_MODEL_AT_FLUSH.setBoolean(false);
        }
    }

    /**
     * A flush writes NVQ vectors centered on the mean of the memtable's raw vectors, whatever the vector type, also
     * for COSINE, whose Affine INT8 model centers unit-length vectors instead.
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
     * A flush writes full-precision vectors, whatever the vector type, unless NVQ is enabled both overall and for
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

    /** A memtable whose rows are all deleted flushes no index segment, and the table stays searchable. */
    @Test
    public void testFlushWithEveryRowDeleted()
    {
        createVectorTable("cosine");
        load(5, 10);
        for (int pk = 0; pk < 5; pk++)
            execute("DELETE FROM %s WHERE pk = ?", pk);
        rows.clear();
        flush();
        assertExact("cosine", 3);
        load(5, 10);
        assertExact("cosine", 10);
    }

    /** Rows in several memtables and flushed segments are all searched, each memtable's graph with its own vectors. */
    @Test
    public void testSeveralMemtables()
    {
        createVectorTable("cosine");
        load(10, 10);
        flush();
        for (int pk = 10; pk < 20; pk++)
            for (int ck = 0; ck < 10; ck++)
                write(pk, ck, randomVector());
        // overwrite rows of the flushed segment from the new memtable
        for (int i = 0; i < 20; i++)
            write(random.nextInt(10), random.nextInt(10), randomVector());
        assertExact("cosine", 20);
        assertCopies();
        flush();
        assertExact("cosine", 20);
    }

    @Test
    public void testTruncate()
    {
        createVectorTable("cosine");
        load(10, 10);
        execute("TRUNCATE %s");
        rows.clear();
        load(5, 10);
        assertExact("cosine", 20);
        assertCopies();
    }

    /**
     * A column added while the memtable holds rows (one that sorts before the vector column) leaves searches exact,
     * whether or not later vectors find their stored cells.
     */
    @Test
    public void testAddColumn()
    {
        createVectorTable("cosine");
        load(10, 10);
        execute("ALTER TABLE %s ADD a int");
        for (int pk = 10; pk < 20; pk++)
            for (int ck = 0; ck < 10; ck++)
            {
                float[] v = randomVector();
                execute("INSERT INTO %s (pk, ck, a, v) VALUES (?, ?, ?, ?)", pk, ck, pk, vector(v));
                rows.put(new Key(pk, ck), v);
            }
        for (int i = 0; i < 20; i++)
            write(random.nextInt(20), random.nextInt(10), randomVector());
        assertExact("cosine", 20);
        flush();
        assertExact("cosine", 20);
    }

    /** Two vector indexes on one table each rerank from their own column. */
    @Test
    public void testTwoVectorColumns()
    {
        Assume.assumeFalse("does not rerank", vectorType.equals("aint8"));
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, w vector<float, " + DIMENSION + ">, " +
                    "PRIMARY KEY(pk, ck)) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        createVectorIndex("%s", "w", Map.of("similarity_function", "cosine"), false);
        Map<Key, float[]> w = new HashMap<>();
        for (int pk = 0; pk < 20; pk++)
            for (int ck = 0; ck < 10; ck++)
            {
                float[] a = randomVector(), b = randomVector();
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (?, ?, ?, ?)", pk, ck, vector(a), vector(b));
                rows.put(new Key(pk, ck), a);
                w.put(new Key(pk, ck), b);
            }
        assertExact("cosine", 10);
        float[] query = randomVector();
        var expectedW = w.entrySet().stream()
                         .sorted((x, y) -> Double.compare(similarity("cosine", query, y.getValue()), similarity("cosine", query, x.getValue())))
                         .limit(10).map(Map.Entry::getKey).collect(Collectors.toSet());
        var result = execute("SELECT pk, ck FROM %s ORDER BY w ANN OF ? LIMIT 10 WITH ann_options = {'rerank_k': 200}", vector(query));
        Set<Key> found = new HashSet<>();
        for (var row : result)
            found.add(new Key(row.getInt("pk"), row.getInt("ck")));
        assertEquals(expectedW, found);
    }

    // ---------------------------------------------------------------------------------------------
    // Concurrency with flush and discard

    /**
     * Searches running while memtables are written, flushed and discarded never fail and only return rows that exist,
     * and once writes stop the results are exact.
     */
    @Test
    public void testSearchesDuringFlushAndDiscard() throws Exception
    {
        createVectorTable("cosine");
        load(10, 10);
        AtomicBoolean done = new AtomicBoolean();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        ExecutorService searchers = Executors.newFixedThreadPool(4);
        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < 4; t++)
        {
            futures.add(searchers.submit(() -> {
                Random r = new Random();
                while (!done.get())
                {
                    try
                    {
                        float[] query = new float[DIMENSION];
                        for (int d = 0; d < DIMENSION; d++)
                            query[d] = offset[d] + (float) r.nextGaussian();
                        var result = execute("SELECT pk, ck FROM %s ORDER BY v ANN OF ? LIMIT 10", vector(query));
                        assertTrue(result.size() <= 10);
                    }
                    catch (Throwable t2)
                    {
                        failure.compareAndSet(null, t2);
                    }
                }
            }));
        }
        try
        {
            for (int round = 0; round < 5; round++)
            {
                for (int pk = 0; pk < 10; pk++)
                    for (int ck = 0; ck < 10; ck++)
                        write(100 + round * 10 + pk, ck, randomVector());
                flush();
            }
        }
        finally
        {
            done.set(true);
            for (Future<?> f : futures)
                f.get(1, TimeUnit.MINUTES);
            searchers.shutdownNow();
        }
        assertNull(failure.get());
        assertExact("cosine", 20);
    }

    /**
     * A memtable index's flush that finishes after a newer memtable index's flush (concurrent flushes) keeps the newer
     * index's model for the next memtable index; a newer flush still replaces it, and of many flushes recording at
     * once, the newest index's model is kept.
     */
    @Test
    public void testOlderFlushKeepsNewerModel() throws Exception
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        createVectorTable("cosine");
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        IndexContext context = sai.getIndexContext();
        long older = context.nextStreamingIndexSequence();
        long newer = context.nextStreamingIndexSequence();
        Object olderModel = new Object(), newerModel = new Object(), newestModel = new Object();
        context.setStreamingIndexModel(newerModel, newer);
        context.setStreamingIndexModel(olderModel, older);
        assertSame(newerModel, context.getStreamingIndexModel());
        context.setStreamingIndexModel(newestModel, context.nextStreamingIndexSequence());
        assertSame(newestModel, context.getStreamingIndexModel());

        int flushes = 1000;
        long[] sequences = new long[flushes];
        Object[] models = new Object[flushes];
        for (int i = 0; i < flushes; i++)
        {
            sequences[i] = context.nextStreamingIndexSequence();
            models[i] = new Object();
        }
        ExecutorService flushers = Executors.newFixedThreadPool(4);
        try
        {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < 4; t++)
            {
                int first = t;
                // each thread records every fourth model, newest first, so older models arrive after newer ones
                futures.add(flushers.submit(() -> {
                    for (int i = flushes - 1 - first; i >= 0; i -= 4)
                        context.setStreamingIndexModel(models[i], sequences[i]);
                }));
            }
            for (Future<?> f : futures)
                f.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            flushers.shutdownNow();
        }
        assertSame(models[flushes - 1], context.getStreamingIndexModel());
    }

    /**
     * A write that started before a truncation and indexes its row after the truncation renewed the memtable indexes
     * leaves no index over the truncated memtable: searches don't return the row.
     */
    @Test
    public void testTruncateRacingWrite() throws Throwable
    {
        // without durable writes or snapshots, truncation drops the memtable instead of flushing it
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1} " +
                                         "AND durable_writes = false");
        String table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, " +
                                                              "PRIMARY KEY(pk, ck)) WITH memtable = '" + memtable + "'");
        createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");

        Injections.Barrier indexing = Injections.newBarrier("pause_indexing", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("index").atEntry())
                                                .build();
        Injections.Counter renewed = Injections.newCounter("memtable_renewed")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("renewMemtable").atExit())
                                               .build();
        Injections.inject(indexing, renewed);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            Future<?> write = executor.submit(() -> execute("INSERT INTO " + table + " (pk, ck, v) VALUES (0, 0, ?)", vector(randomVector())));
            waitForAssert(() -> assertEquals(1, indexing.getCount()));
            Future<?> truncate = executor.submit(() -> execute("TRUNCATE " + table));
            waitForAssert(() -> assertEquals(1, renewed.get()));
            indexing.countDown();
            write.get(1, TimeUnit.MINUTES);
            truncate.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            indexing.countDown();
            executor.shutdownNow();
        }
        assertEquals(0, execute("SELECT pk FROM " + table + " ORDER BY v ANN OF ? LIMIT 10", vector(randomVector())).size());
    }

    /**
     * Dropping an index stops its memtable index's queued training, which would otherwise read the memtable's vectors
     * after they are freed.
     */
    @Test
    public void testDropIndexStopsTraining() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        // the first table's training takes JVector's training thread and waits, so the second table's training queues
        Injections.Barrier training = Injections.newBarrier("pause_training", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass("io.github.jbellis.jvector.graph.AbstractTrainedStreamingIndex")
                                                                       .onMethod("trainOnSample")
                                                                       .atEntry())
                                                .build();
        Injections.inject(training);
        try
        {
            createVectorTable("cosine");
            load(4, 8);
            waitForAssert(() -> assertEquals(1, training.getCount()));

            createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, PRIMARY KEY(pk, ck)) WITH memtable = 'trie'");
            String index = createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
            load(4, 8);
            VectorMemtableIndex queued = memtableIndex();
            assertTrue(queued.isStreamingIndexTraining());

            dropIndex("DROP INDEX %s." + index);
            flush();
            assertFalse(queued.isStreamingIndexTraining());
        }
        finally
        {
            training.countDown();
        }
    }

    /**
     * A truncation that drops the memtable without flushing it stops its index's queued training, which would otherwise
     * read the memtable's vectors after they are freed.
     */
    @Test
    public void testTruncateStopsTraining() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        // the first table's training takes JVector's training thread and waits, so the second table's training queues
        Injections.Barrier training = Injections.newBarrier("pause_training_before_truncate", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass("io.github.jbellis.jvector.graph.AbstractTrainedStreamingIndex")
                                                                       .onMethod("trainOnSample")
                                                                       .atEntry())
                                                .build();
        Injections.inject(training);
        try
        {
            createVectorTable("cosine");
            load(4, 8);
            waitForAssert(() -> assertEquals(1, training.getCount()));

            // without durable writes or snapshots, truncation drops the memtable instead of flushing it
            String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1} " +
                                             "AND durable_writes = false");
            String name = createTable(keyspace, "CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">) WITH memtable = 'trie'");
            createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
            for (int pk = 0; pk < 32; pk++)
                execute("INSERT INTO " + keyspace + '.' + name + " (pk, v) VALUES (?, ?)", pk, vector(randomVector()));
            VectorMemtableIndex queued = memtableIndexes(getColumnFamilyStore(keyspace, name)).get(0);
            assertTrue(queued.isStreamingIndexTraining());

            execute("TRUNCATE " + keyspace + '.' + name);
            assertFalse(queued.isStreamingIndexTraining());
        }
        finally
        {
            training.countDown();
        }
    }

    /**
     * When one of a table's indexes fails to let go of a flushed memtable, the others still do: the memtable's memory
     * is freed even so, and they must not read it.
     */
    @Test
    public void testFailedDiscardOfOneIndex() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">, " +
                    "w vector<float, " + DIMENSION + ">) WITH memtable = 'trie'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        createVectorIndex("%s", "w", Map.of("similarity_function", "cosine"), false);
        for (int pk = 0; pk < 20; pk++)
            execute("INSERT INTO %s (pk, v, w) VALUES (?, ?, ?)", pk, vector(randomVector()), vector(randomVector()));
        var cfs = getCurrentColumnFamilyStore();
        Memtable flushed = cfs.getCurrentMemtable();
        // in the order they are told
        List<IndexContext> indexes = StorageAttachedIndexGroup.getIndexGroup(cfs).getIndexes().stream()
                                                              .map(StorageAttachedIndex::getIndexContext)
                                                              .collect(Collectors.toList());
        assertEquals(2, indexes.size());
        for (IndexContext index : indexes)
            assertTrue(index.getLiveMemtables().containsKey(flushed));

        ActionBuilder failFirst = ActionBuilder.newActionBuilder();
        failFirst.conditions().when(Expression.expr(Expression.THIS).method("getIndexName").args()
                                              .method("equals").args(Expression.quote(indexes.get(0).getIndexName())));
        failFirst.actions().doThrow(IllegalStateException.class, Expression.quote("Injected discard failure"));
        Injections.inject(Injections.newCustom("fail_first_discard")
                                    .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("discardMemtable").atEntry())
                                    .add(failFirst)
                                    .build());
        Throwable failure = assertThrows(Throwable.class, this::flush);
        assertEquals("Injected discard failure", Throwables.getRootCause(failure).getMessage());
        assertFalse(indexes.get(1).getLiveMemtables().containsKey(flushed));
    }

    /**
     * A write racing a drop can register a memtable index after the drop closed the others; that index's streaming
     * index is closed too.
     */
    @Test
    public void testDropIndexRacingWrite() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, PRIMARY KEY(pk, ck)) WITH memtable = 'trie'");
        String index = createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        Injections.Barrier indexing = Injections.newBarrier("pause_indexing", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("index").atEntry())
                                                .build();
        Injections.Counter invalidated = Injections.newCounter("index_invalidated")
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(IndexContext.class).onMethod("invalidate").atExit())
                                                   .build();
        Injections.Counter closed = Injections.newCounter("streaming_index_closed")
                                              .add(InvokePointBuilder.newInvokePoint().onClass(VectorMemtableIndex.class).onMethod("closeStreamingIndex").atEntry())
                                              .build();
        Injections.inject(indexing, invalidated, closed);
        float[] v = randomVector();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            // the write pauses before registering its memtable index, and resumes once the drop has closed the others
            Future<?> write = executor.submit(() -> execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, ?)", vector(v)));
            waitForAssert(() -> assertEquals(1, indexing.getCount()));
            Future<?> drop = executor.submit(() -> dropIndex("DROP INDEX %s." + index));
            waitForAssert(() -> assertEquals(1, invalidated.get()));
            long closedByDrop = closed.get();
            indexing.countDown();
            write.get(1, TimeUnit.MINUTES);
            drop.get(1, TimeUnit.MINUTES);
            assertEquals(closedByDrop + 1, closed.get());
        }
        finally
        {
            indexing.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * A memtable flushed while its index is dropped is not discarded before the index's training has ended, and an index
     * created again under the same name has the row written meanwhile.
     */
    @Test
    public void testFlushRacingDropIndexWaitsForTraining() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-trie"));
        Injections.Barrier training = Injections.newBarrier("pause_training", 2, false)
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass("io.github.jbellis.jvector.graph.AbstractTrainedStreamingIndex")
                                                                       .onMethod("trainOnSample")
                                                                       .atEntry())
                                                .build();
        Injections.Counter closing = Injections.newCounter("streaming_index_closing")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(VectorMemtableIndex.class).onMethod("closeStreamingIndex").atEntry())
                                               .build();
        Injections.inject(training, closing);
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, PRIMARY KEY(pk, ck)) WITH memtable = 'trie'");
        String index = createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        Memtable discarded = getCurrentColumnFamilyStore().getCurrentMemtable();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            load(4, 8);
            waitForAssert(() -> assertEquals(1, training.getCount()));
            Future<?> drop = executor.submit(() -> dropIndex("DROP INDEX %s." + index));
            waitForAssert(() -> assertEquals(1, closing.get()));
            float[] added = randomVector();
            execute("INSERT INTO %s (pk, ck, v) VALUES (100, 0, ?)", vector(added));
            Future<?> flush = executor.submit(() -> flush());
            assertThrows(TimeoutException.class, () -> flush.get(5, TimeUnit.SECONDS));
            assertFalse(discarded.isDiscarded());
            assertEquals(1, training.getCount());
            training.countDown();
            drop.get(1, TimeUnit.MINUTES);
            flush.get(1, TimeUnit.MINUTES);
            Util.spinAssertEquals(true, discarded::isDiscarded, 10);

            createIndex("CREATE CUSTOM INDEX " + index + " ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'cosine'}");
            assertRows(execute("SELECT pk FROM %s ORDER BY v ANN OF ? LIMIT 1", vector(added)), row(100));
        }
        finally
        {
            training.countDown();
            executor.shutdownNow();
        }
    }

    /**
     * A cold index is a graph searched with exact scores: a search visits part of it, and radius searches find their
     * rows.
     */
    @Test
    public void testColdIndexSearch()
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-cold-trie"));
        createVectorTable("cosine");
        load(100, 20);
        var sai = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.listIndexes().iterator().next();
        var metrics = (ColumnQueryMetrics.VectorIndexMetrics) sai.getIndexContext().getColumnQueryMetrics();
        long searches = metrics.annGraphSearches.getCount();
        long visited = metrics.annNodesVisited.getCount();
        assertEquals(5, execute("SELECT pk FROM %s ORDER BY v ANN OF ? LIMIT 5", vector(randomVector())).size());
        assertEquals(1, metrics.annGraphSearches.getCount() - searches);
        long nodes = metrics.annNodesVisited.getCount() - visited;
        assertTrue("visited " + nodes, nodes > 0 && nodes < rows.size());
        assertExact("cosine", 10);

        // radius searches on a cold index
        createPointTable();
        assertRadiusSearches(writePoints(2000));
    }

    /** Radius searches of the graph find their rows once the index scores with AINT8 codes, reranked or not. */
    @Test
    public void testRadiusSearchWithTrainedModel() throws Throwable
    {
        Assume.assumeTrue(streamingIndex.equals("aint8-trie") || streamingIndex.equals("aint8_rerank_fp32-trie"));
        createPointTable();
        writePoints(200);
        waitForAssert(() -> assertFalse(memtableIndex().isStreamingIndexTraining()));
        flush();
        // the next memtable's index starts from the flushed one's model, so it scores every vector with codes; it holds
        // every row, as these writes replace the flushed ones
        List<float[]> points = writePoints(2000);
        assertNotNull(memtableIndex().streamingIndexStartModel());
        assertRadiusSearches(points);
    }

    private void createPointTable()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 2>) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
    }

    /** Writes {@code count} random points within two degrees, the point at each position under that primary key. */
    private List<float[]> writePoints(int count)
    {
        List<float[]> points = new ArrayList<>();
        for (int pk = 0; pk < count; pk++)
        {
            points.add(new float[]{ 39 + 2 * random.nextFloat(), -75 + 2 * random.nextFloat() });
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(points.get(pk)));
        }
        return points;
    }

    /**
     * Radius searches of the graph return no row outside the radius, by the distance SAI filters with, and reach
     * GeoDistanceAccuracyTest's recall.
     */
    private void assertRadiusSearches(List<float[]> points)
    {
        var metrics = vectorMetrics();
        long searches = metrics.annGraphSearches.getCount();
        int queries = 100;
        double recall = 0;
        for (int q = 0; q < queries; q++)
        {
            float[] center = { 39 + 2 * random.nextFloat(), -75 + 2 * random.nextFloat() };
            int meters = 20_000 + random.nextInt(30_000);
            Set<Integer> expected = new HashSet<>();
            for (int pk = 0; pk < points.size(); pk++)
                if (SloppyMath.haversinMeters(points.get(pk)[0], points.get(pk)[1], center[0], center[1]) < meters)
                    expected.add(pk);
            Set<Integer> found = new HashSet<>();
            for (var row : execute("SELECT pk FROM %s WHERE GEO_DISTANCE(v, ?) < " + meters, vector(center)))
                found.add(row.getInt("pk"));
            assertTrue("query " + q + " returned rows outside the radius", expected.containsAll(found));
            recall += expected.isEmpty() ? 1 : found.size() / (double) expected.size();
        }
        assertTrue(metrics.annGraphSearches.getCount() - searches >= queries);
        assertTrue(streamingIndex + " recall " + recall / queries, recall / queries > 0.85);
    }

    /**
     * Searching a cold index over cells on the heap, which can't be scored in place, doesn't copy each vector it scores
     * to a new one.
     */
    @Test
    public void testColdSearchOfHeapCellsAllocatesNoVectors()
    {
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-cold-trie"));
        Assume.assumeTrue(DatabaseDescriptor.getMemtableAllocationType().toBufferType() == BufferType.ON_HEAP);
        int dimension = 4096;
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + dimension + ">) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        float[] v = new float[dimension];
        for (int pk = 0; pk < 500; pk++)
        {
            for (int d = 0; d < dimension; d++)
                v[d] = (float) random.nextGaussian();
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(v));
        }
        var metrics = vectorMetrics();
        // executeInternal searches on this thread
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        Assume.assumeTrue(threads.isThreadAllocatedMemorySupported() && threads.isThreadAllocatedMemoryEnabled());
        long visited = 0, allocated = 0;
        for (int q = 0; q < 10; q++)
        {
            visited = metrics.annNodesVisited.getCount();
            allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId());
            assertEquals(1, executeInternal("SELECT pk FROM %s ORDER BY v ANN OF ? LIMIT 1", vector(v)).size());
            allocated = threads.getThreadAllocatedBytes(Thread.currentThread().getId()) - allocated;
            visited = metrics.annNodesVisited.getCount() - visited;
        }
        assertTrue("visited " + visited, visited > 50);
        assertTrue("allocated " + allocated + " bytes for " + visited + " nodes", allocated < visited * dimension * Float.BYTES / 2);
    }

    /**
     * Radius searches of a warm index over points around the world return exactly the rows inside the radius, also for
     * radii much smaller than the steps of the index's codes.
     */
    @Test
    public void testRadiusSearchOfDistantPoints()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 2>) WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
        List<float[]> points = new ArrayList<>();
        points.add(new float[]{ 51.5f, -0.1278f });
        for (int i = 0; i < 100; i++)
        {
            // a point, and others up to about 2 km from it
            float[] center = { -60 + 120 * random.nextFloat(), -170 + 340 * random.nextFloat() };
            points.add(center);
            for (int j = 0; j < 9; j++)
                points.add(new float[]{ center[0] + 0.02f * random.nextFloat(), center[1] + 0.02f * random.nextFloat() });
        }
        for (int pk = 0; pk < points.size(); pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(points.get(pk)));
        if (isAint8() && coldStartVectors < points.size())
            waitForAssert(() -> assertFalse(memtableIndex().isStreamingIndexTraining()));

        for (int meters : new int[]{ 100, 1000, 5000 })
        {
            for (int q = 0; q < points.size(); q += 10)
            {
                float[] center = points.get(q);
                Set<Integer> expected = new HashSet<>();
                for (int pk = 0; pk < points.size(); pk++)
                    if (SloppyMath.haversinMeters(points.get(pk)[0], points.get(pk)[1], center[0], center[1]) < meters)
                        expected.add(pk);
                Set<Integer> found = new HashSet<>();
                for (var row : execute("SELECT pk FROM %s WHERE GEO_DISTANCE(v, ?) < " + meters, vector(center)))
                    found.add(row.getInt("pk"));
                assertEquals(streamingIndex + " within " + meters + " m of point " + q, expected, found);
            }
        }
    }

    /**
     * Brute-force searches score every candidate exactly: of one partition, of the rows a filter selects, and radius
     * searches of one partition.
     */
    @Test
    public void testBruteForceSearch()
    {
        setMaxBruteForceRows(Integer.MAX_VALUE);
        for (String similarity : List.of("cosine", "dot_product", "euclidean"))
        {
            createVectorTable(similarity);
            createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex'");
            rows.clear();
            Map<Key, Integer> filtered = new HashMap<>();
            for (int pk = 0; pk < 20; pk++)
            {
                for (int ck = 0; ck < 50; ck++)
                {
                    float[] v = randomVector();
                    int s = random.nextInt(50);
                    execute("INSERT INTO %s (pk, ck, v, s) VALUES (?, ?, ?, ?)", pk, ck, vector(v), s);
                    Key key = new Key(pk, ck);
                    rows.put(key, v);
                    filtered.put(key, s);
                }
            }
            var metrics = vectorMetrics();
            long searches = metrics.annGraphSearches.getCount();
            long reranked = metrics.bruteForceNodesReranked.getCount();
            for (int q = 0; q < 20; q++)
            {
                float[] query = randomVector();
                int pk = random.nextInt(20);
                Map<Key, float[]> partition = rows.entrySet().stream().filter(e -> e.getKey().pk == pk)
                                                  .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                var partitionResult = execute("SELECT pk, ck FROM %s WHERE pk = ? ORDER BY v ANN OF ? LIMIT 5",
                                              pk, vector(query));
                assertEquals(streamingIndex + " " + similarity + " partition query " + q,
                             expected(partition, similarity, query, 5), keys(partitionResult));

                int s = random.nextInt(50);
                Map<Key, float[]> selected = rows.entrySet().stream().filter(e -> filtered.get(e.getKey()) == s)
                                                 .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
                var filteredResult = execute("SELECT pk, ck FROM %s WHERE s = ? ORDER BY v ANN OF ? LIMIT 10",
                                             s, vector(query));
                assertEquals(streamingIndex + " " + similarity + " filtered query " + q,
                             expected(selected, similarity, query, 10), keys(filteredResult));
            }
            assertEquals(streamingIndex + " " + similarity, searches, metrics.annGraphSearches.getCount());
            assertTrue(streamingIndex + " " + similarity, metrics.bruteForceNodesReranked.getCount() > reranked);
        }

        // radius searches of one partition return exactly its rows inside the radius, by the distance SAI filters with
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, PRIMARY KEY(pk, ck)) " +
                    "WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
        List<float[]> points = new ArrayList<>();
        for (int i = 0; i < 1000; i++)
        {
            points.add(new float[]{ 39 + 2 * random.nextFloat(), -75 + 2 * random.nextFloat() });
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", i % 10, i, vector(points.get(i)));
        }
        var metrics = vectorMetrics();
        long searches = metrics.annGraphSearches.getCount();
        for (int q = 0; q < 50; q++)
        {
            float[] center = { 39 + 2 * random.nextFloat(), -75 + 2 * random.nextFloat() };
            int meters = 20_000 + random.nextInt(30_000);
            int pk = random.nextInt(10);
            Set<Integer> expected = new HashSet<>();
            for (int i = pk; i < points.size(); i += 10)
                if (SloppyMath.haversinMeters(points.get(i)[0], points.get(i)[1], center[0], center[1]) < meters)
                    expected.add(i);
            Set<Integer> found = new HashSet<>();
            String radius = "SELECT ck FROM %s WHERE pk = ? AND GEO_DISTANCE(v, ?) < " + meters;
            for (var row : execute(radius, pk, vector(center)))
                found.add(row.getInt("ck"));
            assertEquals(streamingIndex + " radius query " + q, expected, found);
        }
        assertEquals(streamingIndex, searches, metrics.annGraphSearches.getCount());
    }

    private ColumnQueryMetrics.VectorIndexMetrics vectorMetrics()
    {
        for (var index : getCurrentColumnFamilyStore().indexManager.listIndexes())
        {
            var context = ((StorageAttachedIndex) index).getIndexContext();
            if (context.isVector())
                return (ColumnQueryMetrics.VectorIndexMetrics) context.getColumnQueryMetrics();
        }
        throw new AssertionError("no vector index");
    }

    private static Set<Key> keys(UntypedResultSet result)
    {
        Set<Key> found = new HashSet<>();
        for (var row : result)
            found.add(new Key(row.getInt("pk"), row.getInt("ck")));
        return found;
    }

    /**
     * Writes charge the memtable for the heap the memtable index's structures actually grow by, measured independently
     * by walking them: an upsert that replaces a row's vector charges what it adds, an insert at least half of it (the
     * index doesn't count the keys a new row adds), and a delete nothing. Flushing releases all of it.
     */
    @Test
    public void testWritesChargeIndexHeap() throws Exception
    {
        // off-heap memtables keep cells off the heap, so what a write charges on heap is the index's
        var allocationType = DatabaseDescriptor.getMemtableAllocationType();
        Assume.assumeTrue(allocationType == Config.MemtableAllocationType.offheap_objects);
        // streaming indexes that train in the background grow between writes
        Assume.assumeTrue(vectorType.startsWith("fp32") || streamingIndex.equals("aint8_rerank_fp32-cold-trie"));
        // a cold AINT8 index gives back each vector's copy once it reads the stored cell, on every memtable type
        // sharded memtables don't exist in storage compatibility mode CC4, the default for these tests; test-latest
        // (mode NONE) runs them too
        List<String> types = new ArrayList<>(List.of("trie", "trie_stage1", "trie_stage2", "trie_stage3", "skiplist"));
        if (!StorageCompatibilityMode.current().isBefore(CassandraVersion.CASSANDRA_5_0.major))
            types.add("skiplist_sharded");
        for (String type : vectorType.startsWith("fp32") ? List.of(memtable) : types)
            assertWritesChargeIndexHeap(streamingIndex + "/" + type, type);
    }

    private void assertWritesChargeIndexHeap(String label, String memtableType) throws Exception
    {
        rows.clear();
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, " + DIMENSION + ">, s int, " +
                    "PRIMARY KEY(pk, ck)) WITH memtable = '" + memtableType + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "cosine"), false);
        write(0, 0, randomVector());
        var allocator = ((AbstractAllocatorMemtable) getCurrentColumnFamilyStore().getCurrentMemtable()).getAllocator();
        Object graph = field(memtableIndex(), "graph");
        long charged = allocator.onHeap().owns(), measured = measureIndexHeap(graph);

        for (int pk = 1; pk <= 300; pk++)
            write(pk, 0, randomVector());
        if (readsMemtableVectors())
            assertEquals(label + ": vectors keeping their own copy", 0, memtableIndex().vectorsHoldingCopies());
        long insertsCharged = allocator.onHeap().owns() - charged, insertsMeasured = measureIndexHeap(graph) - measured;
        assertTrue(label + ": inserts charged " + insertsCharged + " bytes for " + insertsMeasured + " of index",
                   insertsCharged >= insertsMeasured / 2 && insertsCharged <= insertsMeasured * 3 / 2);
        charged += insertsCharged;
        measured += insertsMeasured;

        for (int i = 0; i < 300; i++)
            write(1 + random.nextInt(300), 0, randomVector());
        long upsertsCharged = allocator.onHeap().owns() - charged, upsertsMeasured = measureIndexHeap(graph) - measured;
        assertEquals(label + ": upserts charged " + upsertsCharged + " bytes for " + upsertsMeasured + " of index",
                     upsertsMeasured, upsertsCharged, 0.2 * upsertsMeasured);
        charged += upsertsCharged;

        for (int pk = 1; pk <= 100; pk++)
        {
            execute("DELETE FROM %s WHERE pk = ? AND ck = 0", pk);
            rows.remove(new Key(pk, 0));
        }
        long deletesCharged = allocator.onHeap().owns() - charged;
        assertTrue(label + ": deletes charged " + deletesCharged + " bytes", Math.abs(deletesCharged) <= 32 * 1024);

        flush();
        Util.spinAssertEquals(label, 0L, () -> allocator.onHeap().getReclaiming(), 10, TimeUnit.SECONDS);
    }

    /**
     * A vector that a second write finds and attaches to its own cell before the write that added the vector charged for
     * it is charged and released as when the writes follow each other.
     */
    @Test
    public void testConcurrentWritesOfSameVectorChargeIndexHeap() throws Throwable
    {
        // a skip-list memtable has no shard lock, which would hold the second write back
        Assume.assumeTrue(streamingIndex.equals("aint8_rerank_fp32-skiplist"));
        long expected = chargeOfTwoWritesOfSameVector(false);
        long charged = chargeOfTwoWritesOfSameVector(true);
        assertEquals(expected, charged, SHARED_VECTOR_DIMENSION * Float.BYTES / 2.0);
    }

    /** The heap charged to the memtable for two rows with the same vector, whose writes overlap or not. */
    private long chargeOfTwoWritesOfSameVector(boolean overlapping) throws Throwable
    {
        String table = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + SHARED_VECTOR_DIMENSION + ">) " +
                                   "WITH memtable = '" + memtable + "'");
        createVectorIndex("%s", "v", Map.of("similarity_function", "euclidean"), false);
        float[] shared = new float[SHARED_VECTOR_DIMENSION];
        for (int d = 0; d < shared.length; d++)
            shared[d] = (float) random.nextGaussian();
        // creates the memtable index, whose first write charges more
        execute("INSERT INTO %s (pk, v) VALUES (0, ?)", vector(new float[SHARED_VECTOR_DIMENSION]));
        var allocator = ((AbstractAllocatorMemtable) getCurrentColumnFamilyStore().getCurrentMemtable()).getAllocator();
        long owned = allocator.onHeap().owns();
        String insert = "INSERT INTO " + KEYSPACE + '.' + table + " (pk, v) VALUES (?, ?)";
        // pauses the first write once the second can find its vector, before it is charged
        Injections.Barrier adding = Injections.newBarrier("pause_adding", 2, false)
                                              .add(InvokePointBuilder.newInvokePoint().onClass(MemtableVectorValues.class).onMethod("add").atEntry())
                                              .build();
        if (overlapping)
            Injections.inject(adding);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> first = executor.submit(() -> execute(insert, 1, vector(shared)));
            if (overlapping)
                waitForAssert(() -> assertEquals(1, adding.getCount()));
            else
                first.get(1, TimeUnit.MINUTES);
            execute(insert, 2, vector(shared));
            assertEquals(!overlapping, first.isDone());
            adding.countDown();
            first.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            adding.countDown();
            executor.shutdownNow();
        }
        assertCopies();
        return allocator.onHeap().owns() - owned;
    }

    /**
     * The heap of the structures a memtable index charges its memtable for, measured by walking them: its postings and
     * vectors, its graph and, for AINT8, its codes. Not the graph builder, whose thread pools would bring in the pools'
     * threads and their thread-local data, which come and go between measurements.
     */
    private static long measureIndexHeap(Object graph) throws ReflectiveOperationException
    {
        Object streaming = field(graph, "streamingIndex");
        Object nodes = streaming != null ? ((StreamingIndex<?>) streaming).graph()
                                    : ((GraphIndexBuilder) field(graph, "builder")).getGraph();
        Object codes = streaming instanceof StreamingAffineInt8Index ? ((StreamingAffineInt8Index) streaming).codes()
                                                                     : null;
        return ObjectSizes.measureDeep(new Object[]{ field(graph, "postingsMap"), field(graph, "postingsByOrdinal"),
                                                     field(graph, "vectorsByKey"), field(graph, "vectorValues"),
                                                     nodes, codes });
    }

    private static Object field(Object owner, String name) throws ReflectiveOperationException
    {
        java.lang.reflect.Field f = owner.getClass().getDeclaredField(name);
        f.setAccessible(true);
        return f.get(owner);
    }
}
